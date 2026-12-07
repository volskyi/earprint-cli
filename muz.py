#!/usr/bin/env python3
"""muz — ledger, duplicate finder and organizer for the ~/MUZ audio library.

Everything known about every audio file ever seen lives in ledger/library.db
(SQLite). Files that are later removed keep their record and fingerprint
(status='removed'), so a folder added months later can still be matched
against them. Every action that changes the disk is appended to
ledger/actions.jsonl and the `actions` table.

Commands (run with _muz/.venv/bin/python _muz/muz.py <cmd>):
    scan <dir>...            index files: size, mtime, sha1, tags, stream info
    fingerprint [--workers N] acoustic fingerprint (fpcalc) + lossless PCM md5
    analyze                  match recordings across formats, cluster, classify
    report                   write reports/ (dupes, folders, tags, summary)
    check <dir>              scan+fingerprint+analyze, then: what share of <dir>
                             is already in the library (incl. removed files)
    quarantine <plan.json>   move listed files to ~/MUZ/_quarantine/<batch>/
    undo <batch>             move a quarantine batch back
    status                   counts
"""
import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import unicodedata
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
MUZ = HERE.parent
DB_PATH = Path(os.environ.get("MUZ_DB", HERE / "ledger" / "library.db"))
LOG_PATH = Path(os.environ.get("MUZ_LOG", HERE / "ledger" / "actions.jsonl"))
REPORTS = Path(os.environ.get("MUZ_REPORTS", HERE / "reports"))
QUARANTINE = MUZ / "_quarantine"

AUDIO_EXT = {".mp3", ".flac", ".wav", ".aif", ".aiff", ".m4a", ".aac", ".ogg",
             ".opus", ".wma", ".ape", ".wv", ".alac", ".dsf"}
LOSSLESS_EXT = {".flac", ".wav", ".aif", ".aiff", ".ape", ".wv", ".alac", ".dsf"}
# Paths containing these parts are indexed but excluded from duplicate logic
# (multitrack stems are parts of songs, not songs).
EXCLUDE_FROM_DEDUP = ("/STEM/",)
SKIP_DIRS = {"_muz", "_quarantine", ".muz", ".git", ".venv", "$RECYCLE.BIN", "Inbox",
             "System Volume Information"}

# Reference copies of originals placed next to re-downloads for listening
# comparison (tools/pair_originals.py). Never indexed.
ORIG_MARK = " [ORIG]"

FP_MAX_SECONDS = 1200        # fingerprint at most 20 min (DJ mixes are longer)
BLOCK = 16                   # fingerprint items per block (~2 s)
BLOCK_BER_OK = 0.20          # block "matches" if <20% bits differ (random ~50%)
SAME_COVERAGE = 0.80         # both files' blocks must match at least this much
SAME_DUR_ABS = 3.0           # seconds
SAME_DUR_REL = 0.02
RELATED_COVERAGE = 0.30


# ---------------------------------------------------------------- db / log
SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
  id INTEGER PRIMARY KEY,
  path TEXT UNIQUE NOT NULL,
  status TEXT NOT NULL DEFAULT 'present',   -- present | missing | removed
  size INTEGER, mtime REAL, ext TEXT, sha1 TEXT,
  first_seen TEXT, last_seen TEXT,
  duration REAL, sample_rate INTEGER, bits INTEGER, channels INTEGER,
  bitrate INTEGER, lossless INTEGER,
  tag_artist TEXT, tag_title TEXT, tag_album TEXT, tag_albumartist TEXT,
  tag_track TEXT, tag_year TEXT, tag_genre TEXT,
  meta_error TEXT,
  fp BLOB, fp_error TEXT, pcm_md5 TEXT, decode_error TEXT,
  rid INTEGER,                              -- recording cluster id
  removed_reason TEXT, removed_batch TEXT, removed_to TEXT
);
CREATE INDEX IF NOT EXISTS i_sha1 ON files(sha1);
CREATE INDEX IF NOT EXISTS i_rid ON files(rid);
CREATE TABLE IF NOT EXISTS pairs (
  a INTEGER, b INTEGER, kind TEXT, sim REAL, cov_a REAL, cov_b REAL,
  offset INTEGER, PRIMARY KEY (a, b)
);
CREATE TABLE IF NOT EXISTS spectrum (
  file_id INTEGER PRIMARY KEY, ts TEXT, sr INTEGER, cutoff_hz INTEGER,
  drop_db REAL, ref_db REAL, floor_db REAL, verdict TEXT, error TEXT
);
CREATE TABLE IF NOT EXISTS actions (
  id INTEGER PRIMARY KEY, ts TEXT, action TEXT, batch TEXT,
  src TEXT, dst TEXT, detail TEXT
);
"""


def now():
    return dt.datetime.now().isoformat(timespec="seconds")


def db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=120)
    con.row_factory = sqlite3.Row
    con.executescript(SCHEMA)
    cols = {r[1] for r in con.execute("PRAGMA table_info(files)")}
    if "decode_error" not in cols:
        con.execute("ALTER TABLE files ADD COLUMN decode_error TEXT")
    if "spec_verdict" not in cols:
        con.execute("ALTER TABLE files ADD COLUMN spec_verdict TEXT")
    return con


def log_action(con, action, batch=None, src=None, dst=None, **detail):
    rec = {"ts": now(), "action": action, "batch": batch, "src": src,
           "dst": dst, "detail": detail or None}
    con.execute("INSERT INTO actions(ts,action,batch,src,dst,detail) VALUES(?,?,?,?,?,?)",
                (rec["ts"], action, batch, src, dst,
                 json.dumps(detail, ensure_ascii=False) if detail else None))
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def dedup_eligible(path):
    return not any(x in path for x in EXCLUDE_FROM_DEDUP)


# ---------------------------------------------------------------- scan
def sha1sum(path, chunk=8 << 20):
    h = hashlib.sha1()
    with open(path, "rb") as f:
        while b := f.read(chunk):
            h.update(b)
    return h.hexdigest()


def first(tags, *keys):
    for k in keys:
        v = tags.get(k) if tags else None
        if v:
            v = v[0] if isinstance(v, list) else v
            v = str(v).strip()
            if v:
                return v
    return None


def read_meta(path):
    import mutagen
    out = {}
    try:
        mf = mutagen.File(path, easy=True)
        if mf is None:
            return {"meta_error": "unrecognized"}
        info = mf.info
        # extension can lie (MP3 renamed to .flac): trust the decoder's type
        out["lossless"] = int(type(mf).__name__ in ("FLAC", "WAVE", "AIFF", "MonkeysAudio",
                                                    "WavPack", "DSF", "DSDIFF")
                              or (type(mf).__name__ == "MP4" and getattr(info, "codec", "") == "alac"))
        out["duration"] = getattr(info, "length", None)
        out["sample_rate"] = getattr(info, "sample_rate", None)
        out["bits"] = getattr(info, "bits_per_sample", None)
        out["channels"] = getattr(info, "channels", None)
        br = getattr(info, "bitrate", None)
        out["bitrate"] = int(br / 1000) if br else None
        t = mf.tags or {}
        out["tag_artist"] = first(t, "artist")
        out["tag_title"] = first(t, "title")
        out["tag_album"] = first(t, "album")
        out["tag_albumartist"] = first(t, "albumartist")
        out["tag_track"] = first(t, "tracknumber")
        out["tag_year"] = first(t, "date", "year")
        out["tag_genre"] = first(t, "genre")
    except Exception as e:  # noqa: BLE001
        out["meta_error"] = f"{type(e).__name__}: {e}"[:300]
    return out


def walk_audio(root):
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for fn in filenames:
            if fn.startswith("._") or ORIG_MARK in fn or " [ORIG " in fn:
                continue
            if os.path.splitext(fn)[1].lower() in AUDIO_EXT:
                yield os.path.join(dirpath, fn)


def scan_one(path):
    st = os.stat(path)
    rec = {"path": path, "size": st.st_size, "mtime": st.st_mtime,
           "ext": os.path.splitext(path)[1].lower()}
    rec["lossless"] = int(rec["ext"] in LOSSLESS_EXT)
    rec["sha1"] = sha1sum(path)
    rec.update(read_meta(path))          # may override lossless from the real codec
    return rec


def cmd_scan(args):
    con = db()
    ts = now()
    for root in args.dirs:
        root = os.path.realpath(root)
        known = {r["path"]: r for r in con.execute(
            "SELECT path,size,mtime,status FROM files WHERE path LIKE ?", (root + "/%",))}
        seen, todo = set(), []
        for p in walk_audio(root):
            seen.add(p)
            st = os.stat(p)
            k = known.get(p)
            if k and k["size"] == st.st_size and abs((k["mtime"] or 0) - st.st_mtime) < 1 \
                    and k["status"] == "present":
                continue
            todo.append(p)
        print(f"{root}: {len(seen)} audio files, {len(todo)} new/changed", file=sys.stderr)
        new = changed = 0
        with ThreadPoolExecutor(args.workers) as ex:
            futs = [ex.submit(scan_one, p) for p in todo]
            for i, fu in enumerate(as_completed(futs), 1):
                r = fu.result()
                cols = [c for c in r if c != "path"]
                if r["path"] in known:
                    changed += 1
                    sets = ", ".join(f"{c}=?" for c in cols)
                    con.execute(f"UPDATE files SET {sets}, status='present', fp=NULL, "
                                f"pcm_md5=NULL, fp_error=NULL, last_seen=? WHERE path=?",
                                [r[c] for c in cols] + [ts, r["path"]])
                else:
                    new += 1
                    allc = ["path"] + cols + ["first_seen", "last_seen"]
                    con.execute(f"INSERT INTO files({','.join(allc)}) VALUES({','.join('?'*len(allc))})",
                                [r[c] for c in ["path"] + cols] + [ts, ts])
                if i % 500 == 0:
                    con.commit()
                    print(f"  {i}/{len(todo)}", file=sys.stderr)
        con.execute("UPDATE files SET last_seen=? WHERE path LIKE ? AND status='present'",
                    (ts, root + "/%"))
        missing = [p for p, k in known.items() if p not in seen and k["status"] == "present"]
        for p in missing:
            con.execute("UPDATE files SET status='missing' WHERE path=?", (p,))
        log_action(con, "scan", src=root, files=len(seen), new=new, changed=changed,
                   missing=len(missing))
        con.commit()
        print(f"  new {new}, changed {changed}, missing {len(missing)}", file=sys.stderr)


# ---------------------------------------------------------------- fingerprint
def fp_one(path, lossless):
    out = {}
    try:
        r = subprocess.run(["fpcalc", "-raw", "-json", "-length", str(FP_MAX_SECONDS), path],
                           capture_output=True, text=True, timeout=600)
        fp = None
        if r.stdout.strip():
            try:
                fp = json.loads(r.stdout).get("fingerprint")
            except ValueError:
                fp = None
        if fp:
            out["fp"] = np.asarray(fp, dtype=np.uint32).tobytes()
            if r.returncode != 0 or "ERROR" in r.stderr:
                out["decode_error"] = r.stderr.strip()[:300]   # damaged frames
        else:
            out["fp_error"] = (r.stderr.strip() or f"rc={r.returncode}")[:300]
    except Exception as e:  # noqa: BLE001
        out["fp_error"] = f"{type(e).__name__}: {e}"[:300]
    if lossless:
        try:
            r = subprocess.run(["ffmpeg", "-v", "error", "-i", path, "-map", "0:a:0",
                                "-c:a", "pcm_s32le", "-f", "md5", "-"],
                               capture_output=True, text=True, timeout=900)
            m = re.search(r"MD5=([0-9a-f]{32})", r.stdout)
            if m:
                out["pcm_md5"] = m.group(1)
        except Exception:  # noqa: BLE001
            pass
    return path, out


def cmd_fingerprint(args):
    con = db()
    rows = con.execute("SELECT path, lossless FROM files WHERE status='present' AND fp IS NULL "
                       "AND fp_error IS NULL").fetchall()
    rows = [r for r in rows if dedup_eligible(r["path"])]
    print(f"{len(rows)} files to fingerprint", file=sys.stderr)
    with ThreadPoolExecutor(args.workers) as ex:
        futs = [ex.submit(fp_one, r["path"], r["lossless"]) for r in rows]
        for i, fu in enumerate(as_completed(futs), 1):
            path, out = fu.result()
            if out:
                sets = ", ".join(f"{c}=?" for c in out)
                con.execute(f"UPDATE files SET {sets} WHERE path=?", list(out.values()) + [path])
            if i % 200 == 0:
                con.commit()
                print(f"  {i}/{len(rows)}", file=sys.stderr)
    log_action(con, "fingerprint", files=len(rows))
    con.commit()


# ---------------------------------------------------------------- matching
def popcount32(x):
    return np.bitwise_count(x).astype(np.float32)


def compare_fp(a, b):
    """Align two raw chromaprint arrays and measure how much of each matches.
    Returns (sim, cov_a, cov_b, offset) — offset is b's shift relative to a."""
    if len(a) < BLOCK or len(b) < BLOCK:
        return 0.0, 0.0, 0.0, 0
    pos = {}
    for i, v in enumerate(a.tolist()):
        pos.setdefault(v, i)
    offs = Counter()
    for j, v in enumerate(b.tolist()):
        i = pos.get(v)
        if i is not None:
            offs[i - j] += 1
    if not offs:
        return 0.0, 0.0, 0.0, 0
    best_cov = None
    # try the strongest few offsets (edits shift sections around)
    cover_a = np.zeros(len(a) // BLOCK + 1, bool)
    cover_b = np.zeros(len(b) // BLOCK + 1, bool)
    sims = []
    for off, cnt in offs.most_common(4):
        if cnt < 3:
            break
        ia0, ib0 = max(0, off), max(0, -off)
        n = min(len(a) - ia0, len(b) - ib0)
        if n < BLOCK:
            continue
        ber = popcount32(a[ia0:ia0 + n] ^ b[ib0:ib0 + n]) / 32.0
        nb = n // BLOCK
        blk = ber[:nb * BLOCK].reshape(nb, BLOCK).mean(axis=1)
        ok = blk < BLOCK_BER_OK
        for k in np.nonzero(ok)[0]:
            cover_a[(ia0 + k * BLOCK) // BLOCK] = True
            cover_b[(ib0 + k * BLOCK) // BLOCK] = True
        sims.append((ok.mean(), 1 - float(blk[ok].mean()) if ok.any() else 0.0, off))
        if best_cov is None:
            best_cov = off
    if not sims:
        return 0.0, 0.0, 0.0, 0
    na, nb_ = max(1, len(a) // BLOCK), max(1, len(b) // BLOCK)
    cov_a = min(1.0, cover_a.sum() / na)
    cov_b = min(1.0, cover_b.sum() / nb_)
    sim = max(s[1] for s in sims)
    return sim, float(cov_a), float(cov_b), sims[0][2]


def classify(cov_a, cov_b, dur_a, dur_b):
    if not dur_a or not dur_b:
        dur_ok = True
    else:
        dur_ok = abs(dur_a - dur_b) <= max(SAME_DUR_ABS, SAME_DUR_REL * max(dur_a, dur_b))
    if cov_a >= SAME_COVERAGE and cov_b >= SAME_COVERAGE and dur_ok:
        return "same"
    if max(cov_a, cov_b) >= SAME_COVERAGE and min(cov_a, cov_b) < SAME_COVERAGE:
        return "contained"       # e.g. radio edit inside extended mix / track inside DJ mix
    if max(cov_a, cov_b) >= RELATED_COVERAGE:
        return "related"         # shares substantial material: version / edit / remix w/ stems
    return None


def norm_name(s):
    s = unicodedata.normalize("NFKC", s or "").lower()
    s = re.sub(r"\.(mp3|flac|wav|aiff?|m4a|ogg|wma|ape|wv)$", "", s)
    s = re.sub(r"^\s*\d{1,3}[\s.\-_)]+", "", s)
    s = re.sub(r"[_]+", " ", s)
    s = re.sub(r"[^\w]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


VERSION_WORDS = re.compile(r"\b(remix|rmx|mix|edit|version|cover|live|acoustic|instrumental|"
                           r"dub|vip|bootleg|rework|extended|radio|original|club|reprise|demo|"
                           r"ремикс|кавер|live)\b", re.I)


def cmd_analyze(args):
    con = db()
    rows = con.execute("SELECT id, path, fp, duration, sha1, pcm_md5 FROM files "
                       "WHERE status IN ('present','removed')").fetchall()
    rows = [r for r in rows if dedup_eligible(r["path"])]
    fps = {r["id"]: np.frombuffer(r["fp"], dtype=np.uint32) for r in rows if r["fp"]}
    dur = {r["id"]: r["duration"] for r in rows}
    print(f"{len(fps)} fingerprints", file=sys.stderr)

    # candidate generation: index a deterministic 1/8 sample of fingerprint values
    ids, vals = [], []
    for fid, fp in fps.items():
        u = np.unique(fp)
        u = u[(u & 7) == 0]
        ids.append(np.full(len(u), fid, dtype=np.int64))
        vals.append(u)
    ids, vals = np.concatenate(ids), np.concatenate(vals)
    order = np.argsort(vals, kind="stable")
    ids, vals = ids[order], vals[order]
    bounds = np.flatnonzero(np.diff(vals)) + 1
    starts = np.concatenate([[0], bounds])
    ends = np.concatenate([bounds, [len(vals)]])
    paircount = Counter()
    for s, e in zip(starts, ends):
        n = e - s
        if n < 2 or n > 60:          # unique or ubiquitous (silence) values
            continue
        g = sorted(set(ids[s:e].tolist()))
        for i in range(len(g)):
            for j in range(i + 1, len(g)):
                paircount[(g[i], g[j])] += 1
    cands = [p for p, c in paircount.items() if c >= 4]
    print(f"{len(cands)} candidate pairs", file=sys.stderr)

    con.execute("DELETE FROM pairs")
    kinds = Counter()
    for k, (a, b) in enumerate(cands, 1):
        sim, ca, cb, off = compare_fp(fps[a], fps[b])
        kind = classify(ca, cb, dur[a], dur[b])
        if kind:
            kinds[kind] += 1
            con.execute("INSERT OR REPLACE INTO pairs VALUES(?,?,?,?,?,?,?)",
                        (a, b, kind, sim, ca, cb, off))
        if k % 5000 == 0:
            print(f"  verified {k}/{len(cands)}", file=sys.stderr)

    # exact matches (byte-identical file, identical decoded PCM) are 'same' too
    for col in ("sha1", "pcm_md5"):
        g = defaultdict(list)
        for r in rows:
            if r[col]:
                g[r[col]].append(r["id"])
        for members in g.values():
            for x in members[1:]:
                a, b = sorted((members[0], x))
                con.execute("INSERT OR REPLACE INTO pairs VALUES(?,?,?,?,?,?,?)",
                            (a, b, "same", 1.0, 1.0, 1.0, 0))

    # recording clusters: union-find over 'same'
    parent = {r["id"]: r["id"] for r in rows}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for a, b in con.execute("SELECT a,b FROM pairs WHERE kind='same'"):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
    con.execute("UPDATE files SET rid=NULL")
    con.executemany("UPDATE files SET rid=? WHERE id=?", [(find(i), i) for i in parent])
    log_action(con, "analyze", fingerprints=len(fps), candidates=len(cands), **kinds)
    con.commit()
    print(dict(kinds), file=sys.stderr)


# ---------------------------------------------------------------- quality
SPEC_EQUIV_KBPS = {"lossy<=128k": 128, "lossy~192k": 192, "lossy~256-320k": 320}


def quality(r):
    """Higher is better. Lossless beats any lossy; then resolution / bitrate.
    A lossless file made from a lossy source (spectrum check) counts as that
    lossy bitrate, minus one so a real MP3 of the same rate (smaller) wins."""
    sv = r["spec_verdict"] if "spec_verdict" in r.keys() else None
    if r["lossless"] and sv in SPEC_EQUIV_KBPS:
        return SPEC_EQUIV_KBPS[sv] - 1
    if r["lossless"]:
        return 10000 + (r["bits"] or 16) * 10 + (r["sample_rate"] or 44100) / 10000
    return r["bitrate"] or 0


def qlabel(r):
    sv = r["spec_verdict"] if "spec_verdict" in r.keys() else None
    if r["lossless"] and sv in SPEC_EQUIV_KBPS:
        return f"{r['ext'][1:].upper()} from lossy (~{SPEC_EQUIV_KBPS[sv]}k)"
    if r["lossless"]:
        return f"{r['ext'][1:].upper()} {r['bits'] or '?'}/{(r['sample_rate'] or 0)/1000:g}k"
    return f"{r['ext'][1:].upper()} {r['bitrate'] or '?'}k"


QUARANTINE_MARKERS = ("/_quarantine/", "/_removed_duplicates_")


def in_quarantine(p):
    return any(m in p for m in QUARANTINE_MARKERS)


def rel(p):
    if not p.startswith(str(MUZ) + "/"):
        return p
    try:
        return os.path.relpath(p, MUZ)
    except ValueError:
        return p


# ---------------------------------------------------------------- tag check
MOJIBAKE = re.compile(r"[À-ÿ]{3,}")


def fix_mojibake(s):
    try:
        t = s.encode("latin-1").decode("cp1251")
        if re.search(r"[а-яА-ЯіїєІЇЄ]{3,}", t):
            return t
    except Exception:  # noqa: BLE001
        pass
    return None


def parse_filename(path):
    stem = os.path.splitext(os.path.basename(path))[0]
    stem = re.sub(r"^\s*\d{1,3}[\s.\-_)]+", "", stem).replace("_", " ").strip()
    m = re.split(r"\s+[-–—]\s+", stem, maxsplit=1)
    if len(m) == 2:
        return m[0].strip(), m[1].strip()
    return None, stem


def strip_accents(s):
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def loose(s):
    s = norm_name(strip_accents(s or ""))
    s = re.sub(r"\b(feat|ft|featuring|and|the|vs)\b", " ", s)
    return re.sub(r"\s+", "", s)


def tag_issues(r):
    issues = []
    fa, ft = parse_filename(r["path"])
    ta, tt = r["tag_artist"], r["tag_title"]
    for name, v in (("artist", ta), ("title", tt), ("album", r["tag_album"])):
        if v and MOJIBAKE.search(v):
            fx = fix_mojibake(v)
            if fx:
                issues.append(("mojibake", f"{name}: «{v}» → «{fx}»"))
    if not ta and not tt:
        issues.append(("no_tags", f"filename: {fa or '?'} — {ft}"))
        return issues
    if issues:                     # mojibake already reported; comparisons would be noise
        return issues
    if tt and re.fullmatch(r"(track|трек|audio ?track|piste)\s*\d*", tt.strip(), re.I):
        issues.append(("generic_title", f"tag «{tt}» vs file «{ft}»"))
        return issues
    if tt and ft and loose(tt) not in loose(ft) and loose(ft) not in loose(tt):
        issues.append(("title_mismatch", f"tag «{tt}» vs file «{ft}»"))
    if fa and ta and loose(ta) not in loose(fa) and loose(fa) not in loose(ta):
        aa = r["tag_albumartist"]
        if not (aa and loose(aa) in loose(fa)):
            issues.append(("artist_mismatch", f"tag «{ta}» vs file «{fa}»"))
    return issues


# ---------------------------------------------------------------- report
def load_present(con):
    return {r["id"]: r for r in con.execute("SELECT * FROM files WHERE status='present'")}


def _ancestors(path):
    """Parent folders up to (not including) the library root: ~/MUZ for local files,
    /Volumes/<name>/<top> for external drives."""
    m = re.match(r"(/Volumes/[^/]+/[^/]+)/", path)
    root = m.group(1) if m else str(MUZ)
    d = os.path.dirname(path)
    while d.startswith(root + "/"):
        yield d
        d = os.path.dirname(d)


def looks_like_release(d, rs):
    """An album / compilation folder: files directly inside share one album tag and
    carry track numbers, or the folder has a .cue/.log."""
    try:
        if any(f.lower().endswith((".cue", ".log")) for f in os.listdir(d)):
            return True
    except OSError:
        pass
    direct = [r for r in rs if os.path.dirname(r["path"]) == d]
    if len(direct) < 3:
        return False
    albums = Counter((r["tag_album"] or "").strip().lower() for r in direct)
    alb, n = albums.most_common(1)[0]
    numbered = sum(1 for r in direct if r["tag_track"] or re.match(r"\s*\d{1,3}\D", os.path.basename(r["path"])))
    return bool(alb) and n / len(direct) >= 0.8 and numbered / len(direct) >= 0.8


def composition_ids(rows, comp_pairs):
    """Group files that carry the same composition: same recording (rid), one
    containing the other / heavily related by fingerprint, or same artist-title."""
    parent = {r["id"]: r["id"] for r in rows}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        if a in parent and b in parent:
            ra, rb = find(a), find(b)
            if ra != rb:
                parent[max(ra, rb)] = min(ra, rb)
    first = {}
    for r in rows:
        if r["rid"] in first:
            union(first[r["rid"]], r["id"])
        else:
            first[r["rid"]] = r["id"]
    for a, b in comp_pairs:
        union(a, b)
    names = {}
    for r in rows:
        k = norm_name(os.path.basename(r["path"]))
        k = re.sub(r"\b(digitally )?remaster(ed)?( version)?\b|\b(short|album|single) version\b", "", k).strip()
        if len(k) >= 10 and " " in k:
            if k in names:
                union(names[k], r["id"])
            else:
                names[k] = r["id"]
    return {r["id"]: find(r["id"]) for r in rows}


def folder_analysis(files, min_tracks=3, min_cover=0.9, comp_pairs=()):
    """Folder-level redundancy, by recording.

    mirrors   — pairs of folders with mostly the same recordings where one side is
                lossy and the other lossless (likely intentional: car vs home).
    removable — greedy list of the highest-level folders whose recordings all exist
                elsewhere at the same or better quality. Greedy: once a folder is
                proposed, its files no longer count as 'elsewhere', so two identical
                folders are never both proposed.
    """
    elig = [r for r in files.values() if dedup_eligible(r["path"]) and r["rid"] is not None
            and not in_quarantine(r["path"])]
    dir_files = defaultdict(list)
    for r in elig:
        for d in _ancestors(r["path"]):
            dir_files[d].append(r)
    by_rid = defaultdict(list)
    for r in elig:
        by_rid[r["rid"]].append(r)

    def fmt(rs):
        ll = sum(1 for r in rs if r["lossless"])
        return "lossless" if ll * 2 > len(rs) else "lossy"

    # --- mirrors: same COMPOSITIONS (not necessarily same recording: an MP3 from a
    # mixed compilation is shorter than the album FLAC) where one side is lossy and
    # the other lossless. Compared on whole subtrees, reported at the highest level.
    comp = composition_ids(elig, comp_pairs)
    dir_comps = defaultdict(set)
    dir_fmt = defaultdict(list)
    for r in elig:
        for d in _ancestors(r["path"]):
            dir_comps[d].add(comp[r["id"]])
            dir_fmt[d].append(r)
    comp_dirs = defaultdict(list)
    for d, cs in dir_comps.items():
        for c in cs:
            comp_dirs[c].append(d)
    shared = Counter()
    for c, ds in comp_dirs.items():
        if len(ds) > 400:
            continue
        ds = sorted(ds)
        for i in range(len(ds)):
            for j in range(i + 1, len(ds)):
                x, y = ds[i], ds[j]
                if y.startswith(x + "/") or x.startswith(y + "/"):
                    continue
                shared[(x, y)] += 1
    cands = []
    for (x, y), n in shared.items():
        nx, ny = len(dir_comps[x]), len(dir_comps[y])
        if min(nx, ny) < min_tracks or n < min_tracks or n / min(nx, ny) < 0.7:
            continue
        fx, fy = fmt(dir_fmt[x]), fmt(dir_fmt[y])
        if fx == fy:
            continue
        cands.append({"a": x, "fmt_a": fx, "b": y, "fmt_b": fy, "shared": n, "na": nx, "nb": ny})
    # tightest pairs first (most of BOTH sides shared); then skip anything nested in
    # or around an already-chosen mirror folder
    cands.sort(key=lambda m: (-m["shared"] / max(m["na"], m["nb"]), -m["shared"]))
    mirrors, mirror_dirs = [], set()
    for m in cands:
        def near(x):
            return any(x == d or x.startswith(d + "/") or d.startswith(x + "/") for d in mirror_dirs)
        if near(m["a"]) or near(m["b"]):
            continue
        mirrors.append(m)
        mirror_dirs.update((m["a"], m["b"]))

    # --- removable folders, greedy from the top of the tree down
    gone = set()                              # file ids already proposed for removal

    def coverage(d):
        rs = [r for r in dir_files[d] if r["id"] not in gone]
        inside = {r["id"] for r in dir_files[d]}
        rids = {r["rid"] for r in rs}
        if len(rids) < min_tracks:
            return None
        covered, dests, upgrades, unique = 0, Counter(), [], []
        for rid in rids:
            mine = max((r for r in rs if r["rid"] == rid), key=quality)
            others = [o for o in by_rid[rid] if o["id"] not in inside and o["id"] not in gone]
            if not others:
                unique.append(mine)
                continue
            best = max(others, key=quality)
            if quality(best) >= quality(mine):
                covered += 1
                dests[os.path.dirname(best["path"])] += 1
            else:
                upgrades.append((mine, best))
        return covered / len(rids), len(rids), covered, dests, upgrades, unique, rs

    dirs = sorted(dir_files, key=lambda d: (d.count("/"), -len(dir_files[d])))
    removable = []
    for d in dirs:
        if any(a in mirror_dirs for a in [d]) or any(d.startswith(x["dir"] + "/") for x in removable):
            continue
        c = coverage(d)
        if not c:
            continue
        frac, n, covered, dests, upgrades, unique, rs = c
        if frac >= min_cover:
            # only propose when the whole subtree has no mirror inside it
            if any(m.startswith(d + "/") for m in mirror_dirs):
                continue
            removable.append({"dir": d, "recordings": n, "covered": covered, "frac": frac,
                              "files": len(rs), "gb": sum(r["size"] for r in rs) / 1e9,
                              "fmt": fmt(rs),
                              "dests": dests.most_common(5),
                              "better_here": [(m["path"], b["path"]) for m, b in upgrades],
                              "unique_here": [u["path"] for u in unique],
                              "release": looks_like_release(d, rs)})
            gone.update(r["id"] for r in rs)
    return removable, mirrors


def cmd_report(args):
    con = db()
    files = load_present(con)
    REPORTS.mkdir(exist_ok=True)
    day = dt.date.today().isoformat()
    by_rid = defaultdict(list)
    for r in files.values():
        if r["rid"] is not None and dedup_eligible(r["path"]):
            by_rid[r["rid"]].append(r)
    groups = [g for g in by_rid.values() if len(g) > 1]

    # ---- duplicates
    lines = [f"# Duplicates — {day}", "",
             "Same recording = acoustic fingerprint matches over ≥80% of both files and "
             "durations agree. Format does not matter (FLAC/WAV/MP3 of one recording "
             "group together). KEEP = best quality copy.", ""]
    wasted = 0
    cross_fmt = 0
    plan = []
    for g in sorted(groups, key=lambda g: -sum(x["size"] for x in g)):
        # never keep a copy that sits in a quarantine folder
        g.sort(key=lambda x: (in_quarantine(x["path"]), bool(x["decode_error"]), -quality(x),
                              len(x["path"])))
        keep = g[0]
        exts = {x["ext"] for x in g}
        if len(exts) > 1:
            cross_fmt += 1
        lines.append(f"- KEEP `{rel(keep['path'])}` ({qlabel(keep)})")
        for x in g[1:]:
            wasted += x["size"]
            same_bytes = x["sha1"] == keep["sha1"]
            why = "byte-identical" if same_bytes else (
                "same audio, lower quality" if quality(x) < quality(keep) else "same audio")
            lines.append(f"  - dup `{rel(x['path'])}` ({qlabel(x)}, {why})")
            plan.append({"path": x["path"], "keep": keep["path"], "reason": why})
    lines.insert(4, f"**{len(groups)} groups, {len(plan)} redundant files, "
                    f"{wasted/1e9:.1f} GB; {cross_fmt} groups span several formats.**\n")
    (REPORTS / f"{day}_duplicates.md").write_text("\n".join(lines), encoding="utf-8")
    (REPORTS / f"{day}_duplicates_plan.json").write_text(
        json.dumps(plan, ensure_ascii=False, indent=1), encoding="utf-8")

    # ---- look-alikes that are NOT duplicates
    nk = defaultdict(list)
    for r in files.values():
        if dedup_eligible(r["path"]) and r["fp"]:
            nk[norm_name(os.path.basename(r["path"]))].append(r)
    rel_pairs = {(p["a"], p["b"]): p for p in con.execute("SELECT * FROM pairs")}
    la = ["# Same or similar name, different audio — NOT duplicates", "",
          "Files whose names normalise to the same text but whose fingerprints say they "
          "are different recordings (other version, remix, cover, live, edit), or "
          "related-but-not-same (edit inside extended mix).", ""]
    cnt = 0
    for key, g in sorted(nk.items()):
        rids = {x["rid"] for x in g}
        if len(g) < 2 or len(rids) < 2 or not key:
            continue
        cnt += 1
        la.append(f"- **{key}**")
        for x in g:
            la.append(f"  - rec#{x['rid']} `{rel(x['path'])}` ({qlabel(x)}, "
                      f"{(x['duration'] or 0):.0f}s)")
    la.insert(3, f"**{cnt} name groups.**\n")
    (REPORTS / f"{day}_lookalikes.md").write_text("\n".join(la), encoding="utf-8")

    # ---- folders
    comp_pairs = [(p["a"], p["b"]) for p in con.execute(
        "SELECT a, b FROM pairs WHERE kind='contained' OR (kind='related' AND max(cov_a, cov_b) >= 0.8)")]
    removable, mirrors = folder_analysis(files, comp_pairs=comp_pairs)
    fl = [f"# Folder overlap — {day}", "",
          "**Removable**: the highest-level folders whose recordings (by sound, any format) "
          "all exist elsewhere at the same or better quality, chosen greedily, so of two "
          "identical folders only one is proposed. *Where the copies are* lists the "
          "folders holding the kept copies. **Format mirrors**: same tracks, one side "
          "lossy, the other lossless; likely intentional (car vs home), never proposed.", ""]
    tot = sum(o["gb"] for o in removable)
    fl.append(f"## Removable folders ({len(removable)}, {tot:.1f} GB)\n")
    for o in sorted(removable, key=lambda o: -o["gb"]):
        fl.append(f"### `{rel(o['dir'])}`" + (" — 📀 release (album/compilation)" if o["release"] else ""))
        fl.append(f"{o['files']} files, {o['gb']:.2f} GB, {o['fmt']} — "
                  f"{o['covered']}/{o['recordings']} recordings ({o['frac']:.0%}) exist elsewhere:")
        for d, n in o["dests"]:
            fl.append(f"- {n} in `{rel(d)}`")
        if o["unique_here"]:
            fl.append(f"- ❗ {len(o['unique_here'])} recordings exist ONLY here — keep/move them:")
            for u in o["unique_here"][:15]:
                fl.append(f"  - `{rel(u)}`")
        if o["release"]:
            fl.append("- 📀 complete release: removing it breaks the album even though every "
                      "track exists elsewhere — your call")
        if o["better_here"]:
            fl.append(f"- ⚠ {len(o['better_here'])} recordings are BETTER here than elsewhere "
                      f"(move them in before removing):")
            for m, b in o["better_here"][:10]:
                fl.append(f"  - `{rel(m)}` > `{rel(b)}`")
        fl.append("")
    fl.append(f"## Format mirrors ({len(mirrors)})\n")
    for m in sorted(mirrors, key=lambda m: -m["shared"]):
        fl.append(f"- `{rel(m['a'])}` ({m['fmt_a']}, {m['na']}) ↔ `{rel(m['b'])}` "
                  f"({m['fmt_b']}, {m['nb']}) — {m['shared']} shared")
    (REPORTS / f"{day}_folders.md").write_text("\n".join(fl), encoding="utf-8")
    (REPORTS / f"{day}_folders.json").write_text(json.dumps(
        {"removable": removable, "mirrors": mirrors}, ensure_ascii=False, indent=1),
        encoding="utf-8")
    redundant = removable

    # ---- tags
    tl = [f"# Tags vs file names — {day}", ""]
    bykind = defaultdict(list)
    for r in files.values():
        if not dedup_eligible(r["path"]):
            continue
        for kind, msg in tag_issues(r):
            bykind[kind].append((r["path"], msg))
    for kind in ("mojibake", "no_tags", "generic_title", "artist_mismatch", "title_mismatch"):
        items = bykind.get(kind, [])
        tl.append(f"## {kind} ({len(items)})\n")
        for p, m in sorted(items)[:args.limit]:
            tl.append(f"- `{rel(p)}` — {m}")
        if len(items) > args.limit:
            tl.append(f"- … {len(items) - args.limit} more (see JSON)")
        tl.append("")
    (REPORTS / f"{day}_tags.md").write_text("\n".join(tl), encoding="utf-8")
    (REPORTS / f"{day}_tags.json").write_text(json.dumps(bykind, ensure_ascii=False, indent=1),
                                              encoding="utf-8")

    # ---- damaged / incomplete
    dmg = [r for r in files.values() if r["decode_error"] or r["fp_error"] or r["meta_error"]]
    parts = sorted(str(p) for p in MUZ.rglob("*.part") if "_quarantine" not in p.parts)
    dl = [f"# Damaged or unreadable files — {day}", "",
          "Decode errors mean corrupted frames (audible glitch or truncated end). Prefer "
          "another copy if one exists (see rec# group) or re-download.", ""]
    for r in sorted(dmg, key=lambda r: r["path"]):
        others = len(by_rid.get(r["rid"], [])) - 1 if r["rid"] is not None else 0
        err = (r["decode_error"] or r["fp_error"] or r["meta_error"] or "").splitlines()[0][:100]
        dl.append(f"- `{rel(r['path'])}` — {err}" + (f" · {others} other copies" if others > 0 else " · ONLY copy"))
    dl += ["", f"## Incomplete downloads (.part) — {len(parts)}", ""] + [f"- `{rel(p)}`" for p in parts]
    (REPORTS / f"{day}_damaged.md").write_text("\n".join(dl), encoding="utf-8")

    # ---- summary
    fmt = Counter(r["ext"] for r in files.values())
    sz = sum(r["size"] for r in files.values())
    nofp = sum(1 for r in files.values() if dedup_eligible(r["path"]) and not r["fp"])
    s = [f"# Library summary — {day}", "",
         f"- present audio files: {len(files)} ({sz/1e9:.1f} GB)",
         f"- formats: " + ", ".join(f"{k} {v}" for k, v in fmt.most_common()),
         f"- unique recordings (dedup-eligible): {len(by_rid)}",
         f"- duplicate groups: {len(groups)}, redundant files {len(plan)}, {wasted/1e9:.1f} GB",
         f"- redundant folders: {len(redundant)}, format mirrors: {len(mirrors)}",
         f"- same-name-different-audio groups: {cnt}",
         f"- tag issues: " + ", ".join(f"{k} {len(v)}" for k, v in bykind.items()),
         f"- damaged/unreadable audio: {len(dmg)}, incomplete .part downloads: {len(parts)}",
         f"- not fingerprinted (errors / too short): {nofp}"]
    (REPORTS / f"{day}_summary.md").write_text("\n".join(s), encoding="utf-8")
    log_action(con, "report", day=day)
    con.commit()
    print("\n".join(s))


# ---------------------------------------------------------------- check
def cmd_check(args):
    root = os.path.realpath(args.dir)
    ns = argparse.Namespace(dirs=[root], workers=args.workers)
    cmd_scan(ns)
    cmd_fingerprint(ns)
    cmd_analyze(ns)
    con = db()
    allf = {r["id"]: r for r in con.execute("SELECT * FROM files WHERE status IN "
                                            "('present','removed')")}
    by_rid = defaultdict(list)
    for r in allf.values():
        by_rid[r["rid"]].append(r)
    mine = [r for r in allf.values() if r["path"].startswith(root + "/") and r["status"] == "present"]
    known_better, known_worse, new, unk = [], [], [], []
    for r in mine:
        others = [o for o in by_rid[r["rid"]] if not o["path"].startswith(root + "/")]
        if r["rid"] is None or not r["fp"] and not others:
            unk.append(r)
        elif not others:
            new.append(r)
        elif max(quality(o) for o in others) >= quality(r):
            known_better.append((r, others))
        else:
            known_worse.append((r, others))
    n = max(1, len(mine))
    out = [f"# Check `{root}`", "",
           f"- files: {len(mine)}",
           f"- already in library at same/better quality: {len(known_better)} "
           f"({len(known_better)/n:.0%}) — safe to drop",
           f"- in library but THIS copy is better (upgrade): {len(known_worse)}",
           f"- new to the library: {len(new)} ({len(new)/n:.0%})",
           f"- could not fingerprint: {len(unk)}", ""]
    for title, lst in (("Upgrade candidates", known_worse), ):
        out.append(f"## {title}")
        for r, others in lst:
            best = max(others, key=quality)
            out.append(f"- `{rel(r['path'])}` ({qlabel(r)}) > `{rel(best['path'])}` "
                       f"({qlabel(best)}, {best['status']})")
    out.append("## New")
    out += [f"- `{rel(r['path'])}`" for r in new]
    REPORTS.mkdir(exist_ok=True)
    rp = REPORTS / f"{dt.date.today().isoformat()}_check_{Path(root).name[:40]}.md"
    rp.write_text("\n".join(out), encoding="utf-8")
    log_action(con, "check", src=root, files=len(mine), known=len(known_better),
               upgrade=len(known_worse), new=len(new))
    con.commit()
    print("\n".join(out[:8]))
    print(f"report: {rp}")


# ---------------------------------------------------------------- quarantine / undo
def quarantine_dir(src):
    """Quarantine stays on the same volume as the file, so a move is a rename."""
    m = re.match(r"(/Volumes/[^/]+)/", src)
    return Path(m.group(1)) / "_quarantine" if m else QUARANTINE


def quarantine_rel(src):
    m = re.match(r"/Volumes/[^/]+/(.*)", src)
    return m.group(1) if m else os.path.relpath(src, MUZ)


def cmd_quarantine(args):
    """Apply a plan. Items: {"path", "keep", "reason"} -> quarantine;
    {"path", "move_to", "reason"} -> move inside the library. Moves run first so
    that keepers referenced by later quarantine items already exist."""
    con = db()
    plan = json.load(open(args.plan, encoding="utf-8"))
    batch = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    moved = quarantined = 0
    for item in sorted(plan, key=lambda i: "move_to" not in i):
        src = item["path"]
        if not os.path.exists(src):
            print(f"SKIP (missing): {src}", file=sys.stderr)
            continue
        if "move_to" in item:
            dst = Path(item["move_to"])
            if dst.exists():
                print(f"SKIP (target exists): {dst}", file=sys.stderr)
                continue
            dst.parent.mkdir(parents=True, exist_ok=True)
            os.rename(src, dst)
            con.execute("UPDATE files SET path=? WHERE path=?", (str(dst), src))
            log_action(con, "move", batch=batch, src=src, dst=str(dst), reason=item.get("reason"))
            moved += 1
            continue
        keep = item.get("keep")
        if keep and not os.path.exists(keep):
            print(f"SKIP (keeper missing): {src}", file=sys.stderr)
            continue
        dst = quarantine_dir(src) / batch / quarantine_rel(src)
        dst.parent.mkdir(parents=True, exist_ok=True)
        os.rename(src, dst)
        con.execute("UPDATE files SET status='removed', removed_reason=?, removed_batch=?, "
                    "removed_to=? WHERE path=?", (item.get("reason"), batch, str(dst), src))
        log_action(con, "quarantine", batch=batch, src=src, dst=str(dst),
                   reason=item.get("reason"), keep=keep)
        quarantined += 1
    con.commit()
    print(f"batch {batch}: quarantined {quarantined}, moved {moved}")


def cmd_undo(args):
    """Undo a batch, or with --prefix only the actions whose source lies under that
    folder (plus quarantines whose keeper was one of those moved files)."""
    con = db()
    if args.batch.startswith("tags-"):
        rows = con.execute("SELECT src, detail FROM actions WHERE action='retag' AND batch=? "
                           "ORDER BY id DESC", (args.batch,)).fetchall()
        files = {r["path"]: r for r in con.execute("SELECT * FROM files WHERE status='present'")}
        items = []
        for r in rows:
            d = json.loads(r["detail"])
            if r["src"] in files:
                items.append((files[r["src"]], {k: v or "" for k, v in d["old"].items()},
                              "undo " + args.batch))
        ok, fail = apply_tag_changes(con, "undo-" + args.batch, items, action="retag_undo")
        print(f"restored tags on {ok}, failed {fail}")
        return
    rows = con.execute("SELECT action, src, dst, detail FROM actions WHERE action IN "
                       "('quarantine','move') AND batch=? ORDER BY id DESC",
                       (args.batch,)).fetchall()
    if args.prefix:
        pre = os.path.realpath(args.prefix).rstrip("/") + "/"
        moved_to = {r["dst"] for r in rows if r["action"] == "move" and r["src"].startswith(pre)}
        rows = [r for r in rows if r["src"].startswith(pre) or
                (r["detail"] and json.loads(r["detail"]).get("keep") in moved_to)]
    back = 0
    for r in rows:
        if os.path.exists(r["dst"]) and not os.path.exists(r["src"]):
            os.makedirs(os.path.dirname(r["src"]), exist_ok=True)
            os.rename(r["dst"], r["src"])
            if r["action"] == "move":
                con.execute("UPDATE files SET path=? WHERE path=?", (r["src"], r["dst"]))
            else:
                con.execute("UPDATE files SET status='present', removed_reason=NULL, "
                            "removed_batch=NULL, removed_to=NULL WHERE path=?", (r["src"],))
            log_action(con, "undo", batch=args.batch, src=r["dst"], dst=r["src"])
            back += 1
    con.commit()
    print(f"restored {back}/{len(rows)}")


# ---------------------------------------------------------------- AcoustID lookup
def acoustid_key():
    envf = HERE / ".env"
    if envf.exists():
        for line in envf.read_text().splitlines():
            if line.startswith("ACOUSTID_KEY="):
                return line.split("=", 1)[1].strip()
    return os.environ.get("ACOUSTID_KEY")


def acoustid_one(path, key):
    import urllib.parse
    import urllib.request
    r = subprocess.run(["fpcalc", "-json", path], capture_output=True, text=True, timeout=300)
    try:
        j = json.loads(r.stdout)
    except ValueError:
        return {"error": (r.stderr or "fpcalc failed")[:200]}
    q = urllib.parse.urlencode({"client": key, "meta": "recordings releasegroups compress",
                                "duration": int(j["duration"]), "fingerprint": j["fingerprint"]})
    with urllib.request.urlopen("https://api.acoustid.org/v2/lookup?" + q, timeout=30) as resp:
        data = json.loads(resp.read())
    if data.get("status") != "ok":
        return {"error": json.dumps(data)[:200]}
    best = None
    for res in data.get("results", []):
        for rec in res.get("recordings", []) or []:
            if not rec.get("title"):
                continue
            artist = " & ".join(a["name"] for a in rec.get("artists", []) or [])
            rgs = rec.get("releasegroups") or []
            # prefer an album over a compilation for the album tag
            rg = next((g for g in rgs if g.get("type") == "Album" and not g.get("secondarytypes")),
                      rgs[0] if rgs else {})
            cand = {"score": res["score"], "mbid": rec["id"], "artist": artist,
                    "title": rec["title"], "album": rg.get("title"), "rg_type": rg.get("type")}
            if best is None or cand["score"] > best["score"]:
                best = cand
    return best or {"error": "no match"}


def cmd_lookup(args):
    import time
    key = acoustid_key()
    if not key:
        sys.exit("no ACOUSTID_KEY in _muz/.env")
    con = db()
    con.execute("""CREATE TABLE IF NOT EXISTS acoustid (file_id INTEGER PRIMARY KEY, ts TEXT,
                   score REAL, mbid TEXT, artist TEXT, title TEXT, album TEXT, rg_type TEXT,
                   error TEXT)""")
    files = load_present(con)
    done = {r[0] for r in con.execute("SELECT file_id FROM acoustid")}
    todo = []
    for r in files.values():
        if r["id"] in done or not dedup_eligible(r["path"]) or in_quarantine(r["path"]) \
                or "/минуса/" in r["path"] or "/фонограмма/" in r["path"]:   # backing tracks
            continue
        kinds = {k for k, _ in tag_issues(r)}
        if args.all or kinds & {"no_tags", "generic_title"}:
            todo.append(r)
    print(f"{len(todo)} files to look up", file=sys.stderr)
    for i, r in enumerate(todo, 1):
        t0 = time.time()
        try:
            res = acoustid_one(r["path"], key)
        except Exception as e:  # noqa: BLE001
            res = {"error": f"{type(e).__name__}: {e}"[:200]}
        con.execute("INSERT OR REPLACE INTO acoustid VALUES(?,?,?,?,?,?,?,?,?)",
                    (r["id"], now(), res.get("score"), res.get("mbid"), res.get("artist"),
                     res.get("title"), res.get("album"), res.get("rg_type"), res.get("error")))
        if i % 50 == 0:
            con.commit()
            print(f"  {i}/{len(todo)}", file=sys.stderr)
        time.sleep(max(0, 0.4 - (time.time() - t0)))      # API limit: 3 requests/s
    log_action(con, "lookup", files=len(todo))
    con.commit()


# ---------------------------------------------------------------- tag writing
TAG_FIELDS = {"artist": "tag_artist", "title": "tag_title", "album": "tag_album",
              "albumartist": "tag_albumartist", "genre": "tag_genre"}


def write_tags(path, changes):
    """changes: {easy_field: new_value}. Returns {field: old_value}."""
    import mutagen
    with open(path, "rb") as fh:
        head = fh.read(65536)
    i = head.find(b"RIFF")
    if path.lower().endswith(".mp3") and i >= 0 and b"WAVE" in head[i:i + 16]:
        # MP3 inside a WAV container: an ID3 block in front breaks strict
        # readers (ffmpeg, macOS). Fix the container first (tools/fix_containers.py).
        raise ValueError("MP3-in-WAV container; run tools/fix_containers.py first")
    mf = mutagen.File(path, easy=True)
    if mf is None:
        raise ValueError("unsupported file")
    if mf.tags is None and path.lower().endswith(".mp3"):
        from mutagen.easyid3 import EasyID3
        from mutagen.id3 import ID3
        ID3().save(path)                      # create an empty ID3v2 block first
        mf = mutagen.File(path, easy=True)
    if mf.tags is None:
        mf.add_tags()
    old = {}
    for k, v in changes.items():
        cur = mf.tags.get(k)
        old[k] = cur[0] if cur else None
        mf.tags[k] = [v]
    mf.save()
    return old


def apply_tag_changes(con, batch, items, action="retag"):
    """items: [(file_row, {field: new}, reason)]. Updates file, ledger row, log."""
    ok = fail = 0
    for r, changes, reason in items:
        try:
            old = write_tags(r["path"], changes)
        except Exception as e:  # noqa: BLE001
            fail += 1
            log_action(con, "retag_failed", batch=batch, src=r["path"], error=str(e)[:200])
            continue
        st = os.stat(r["path"])
        sets = {TAG_FIELDS[k]: v for k, v in changes.items()}
        sets.update(size=st.st_size, mtime=st.st_mtime, sha1=sha1sum(r["path"]))
        con.execute(f"UPDATE files SET {', '.join(c + '=?' for c in sets)} WHERE id=?",
                    list(sets.values()) + [r["id"]])
        log_action(con, action, batch=batch, src=r["path"], old=old, new=changes, reason=reason)
        ok += 1
        if ok % 200 == 0:
            con.commit()
            print(f"  {ok}", file=sys.stderr)
    con.commit()
    return ok, fail


def cmd_tagfix(args):
    import csv
    con = db()
    files = load_present(con)
    batch = "tags-" + dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    items = []
    if args.mojibake:
        for r in files.values():
            if in_quarantine(r["path"]):
                continue
            ch = {}
            for k, col in TAG_FIELDS.items():
                v = r[col]
                if v and MOJIBAKE.search(v):
                    fx = fix_mojibake(v)
                    if fx:
                        ch[k] = fx
            if ch:
                items.append((r, ch, "mojibake cp1251"))
    if args.acoustid:
        statuses = set(args.statuses.split(","))
        by_path = {r["path"]: r for r in files.values()}
        for row in csv.DictReader(open(args.acoustid, encoding="utf-8-sig")):
            if row["status"] not in statuses:
                continue
            p = row["path"] if row["path"].startswith("/") else str(MUZ / row["path"])
            r = by_path.get(p)
            if not r or in_quarantine(p):
                continue
            ch = {"artist": row["proposed artist"], "title": row["proposed title"]}
            if row["proposed album"] and not r["tag_album"]:
                ch["album"] = row["proposed album"]
            items.append((r, ch, f"acoustid {row['status']} score {row['score']}"))
    print(f"{len(items)} files to retag (batch {batch})", file=sys.stderr)
    ok, fail = apply_tag_changes(con, batch, items)
    print(f"batch {batch}: retagged {ok}, failed {fail}")


# ---------------------------------------------------------------- spectrum
SPEC_NFFT = 8192
# verdicts that mean "this lossless file was made from a lossy source"
SPEC_LOSSY = ("lossy<=128k", "lossy~192k", "lossy~256-320k")


def spectrum_one(path, dur, sr):
    """Find the high-frequency cutoff of a file and classify it.

    Lossy encoders low-pass the signal with a brick wall (~16 kHz at 128k,
    ~19 kHz at 192k, ~20 kHz at 320k). A FLAC/WAV made from such a file keeps
    the wall; a genuine CD rip has content (or at least noise) up to ~22 kHz.
    A hi-res file whose wall sits at ~22 kHz was upsampled from 44.1/48 kHz.
    """
    import numpy as np
    sr = sr or 44100
    dur = dur or 60
    acc, n = None, 0
    for frac in (0.25, 0.5, 0.75):
        t = max(0.0, dur * frac - 4)
        p = subprocess.run(["ffmpeg", "-v", "error", "-ss", f"{t:.1f}", "-t", "8", "-i", path,
                            "-map", "0:a:0", "-ac", "1", "-f", "f32le", "-"],
                           capture_output=True, timeout=300)
        x = np.frombuffer(p.stdout, dtype=np.float32)
        if len(x) < SPEC_NFFT * 4:
            continue
        frames = len(x) // SPEC_NFFT
        x = x[:frames * SPEC_NFFT].reshape(frames, SPEC_NFFT) * np.hanning(SPEC_NFFT)
        ps = (np.abs(np.fft.rfft(x, axis=1)) ** 2).sum(0)
        acc = ps if acc is None else acc + ps
        n += frames
    if acc is None:
        return {"sr": sr, "error": "too short or undecodable"}
    db_ = 10 * np.log10(acc / n + 1e-20)
    hz = np.fft.rfftfreq(SPEC_NFFT, 1 / sr)
    k = max(1, int(150 / hz[1]))
    sm = np.convolve(db_, np.ones(k) / k, mode="same")
    ny = hz[-1]
    ref = float(np.median(sm[(hz > 2000) & (hz < 8000)]))
    floor = float(np.median(sm[(hz > ny - 600) & (hz < ny - 100)]))
    out = {"sr": sr, "ref_db": round(ref, 1), "floor_db": round(floor, 1)}
    if ref < -120:
        return {**out, "cutoff_hz": 0, "drop_db": 0.0, "verdict": "silent"}
    if floor > ref - 60:                      # real content right up to Nyquist
        return {**out, "cutoff_hz": int(ny), "drop_db": 0.0, "verdict": "full"}
    lim = (hz > 1000) & (hz < ny - 100)
    above = np.where(lim & (sm > floor + 12))[0]
    cut = float(hz[above[-1]]) if len(above) else 0.0

    def lvl(f):
        return float(sm[np.argmin(np.abs(hz - f))])
    drop = lvl(cut - 700) - lvl(min(cut + 700, ny - 150))
    wall = drop >= 25
    if not wall:
        v = "rolloff"                         # gradual: old master, analogue source
    elif cut < 16800:
        v = "lossy<=128k"
    elif cut < 19500:
        v = "lossy~192k"
    elif cut < 20800:
        v = "lossy~256-320k"
    elif sr > 48000 and cut < 24500:
        v = "upsampled"
    else:
        v = "ok"
    return {**out, "cutoff_hz": int(cut), "drop_db": round(drop, 1), "verdict": v}


def cmd_spectrum(args):
    con = db()
    done = set() if args.all else {r[0] for r in con.execute("SELECT file_id FROM spectrum")}
    rows = [r for r in con.execute(
        "SELECT id, path, duration, sample_rate FROM files WHERE status='present' AND lossless=1")
        if r["id"] not in done and not in_quarantine(r["path"])
        and (r["duration"] or 0) >= 20]
    print(f"{len(rows)} lossless files to analyse", flush=True)

    def job(r):
        try:
            return r, spectrum_one(r["path"], r["duration"], r["sample_rate"])
        except Exception as e:
            return r, {"sr": r["sample_rate"], "error": f"{type(e).__name__}: {e}"[:300]}
    with ThreadPoolExecutor(args.workers) as ex:
        for i, f in enumerate(as_completed([ex.submit(job, r) for r in rows]), 1):
            r, res = f.result()
            con.execute("INSERT OR REPLACE INTO spectrum(file_id,ts,sr,cutoff_hz,drop_db,ref_db,"
                        "floor_db,verdict,error) VALUES(?,?,?,?,?,?,?,?,?)",
                        (r["id"], now(), res.get("sr"), res.get("cutoff_hz"), res.get("drop_db"),
                         res.get("ref_db"), res.get("floor_db"), res.get("verdict"),
                         res.get("error")))
            if i % 200 == 0:
                con.commit()
                print(f"  {i}/{len(rows)}", flush=True)
    con.execute("UPDATE files SET spec_verdict=(SELECT verdict FROM spectrum WHERE file_id=files.id)")
    con.commit()
    spectrum_report(con)


def spectrum_report(con):
    rows = con.execute("""SELECT f.path, f.ext, f.bits, f.sample_rate, f.tag_artist, f.tag_title,
        f.rid, s.cutoff_hz, s.drop_db, s.verdict FROM spectrum s JOIN files f ON f.id=s.file_id
        WHERE f.status='present' AND f.path NOT LIKE '%/STEM/%'
        ORDER BY s.verdict, f.path""").fetchall()
    cnt = defaultdict(int)
    for r in rows:
        cnt[r["verdict"] or "error"] += 1
    day = dt.date.today().isoformat()
    REPORTS.mkdir(parents=True, exist_ok=True)
    md = [f"# Spectrum check of lossless files — {day}", "",
          "A lossy encoder cuts the highs with a brick wall; a FLAC/WAV made from an MP3 "
          "keeps that wall. `lossy*` = made from a lossy source (worth no more than that "
          "MP3); `upsampled` = hi-res made from 44.1/48 kHz; `rolloff` = gradual high-end "
          "loss (old master / analogue), not proof of a lossy source. STEM/ is left out "
          "(single instruments have no highs). Keeper choice treats `lossy*` files as that "
          "MP3 bitrate.", ""]
    md += [f"- **{k}**: {v}" for k, v in sorted(cnt.items(), key=lambda x: -x[1])]
    md.append("")
    with open(REPORTS / f"{day}_spectrum.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["verdict", "cutoff_hz", "drop_db", "format", "artist", "title", "path"])
        for r in rows:
            if r["verdict"] in SPEC_LOSSY + ("upsampled", "rolloff"):
                w.writerow([r["verdict"], r["cutoff_hz"], r["drop_db"],
                            f"{r['ext'][1:].upper()} {r['bits']}/{(r['sample_rate'] or 0)/1000:g}k",
                            r["tag_artist"], r["tag_title"], r["path"]])
    for v in SPEC_LOSSY + ("upsampled",):
        lst = [r for r in rows if r["verdict"] == v]
        if lst:
            md += [f"## {v} ({len(lst)})", ""]
            md += [f"- {r['cutoff_hz']/1000:.1f} kHz — `{rel(r['path'])}`" for r in lst[:400]]
            md.append("")
    (REPORTS / f"{day}_spectrum.md").write_text("\n".join(md), encoding="utf-8")
    print(dict(cnt))
    print(f"report: {REPORTS / (day + '_spectrum.md')}")


def cmd_status(args):
    con = db()
    for r in con.execute("SELECT status, count(*) n, sum(size)/1e9 gb, "
                         "sum(fp IS NOT NULL) fp FROM files GROUP BY status"):
        print(dict(r))
    print("pairs:", dict(con.execute("SELECT kind, count(*) FROM pairs GROUP BY kind").fetchall()))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("scan"); p.add_argument("dirs", nargs="+"); p.add_argument("--workers", type=int, default=8)
    p = sp.add_parser("fingerprint"); p.add_argument("--workers", type=int, default=8)
    sp.add_parser("analyze")
    p = sp.add_parser("report"); p.add_argument("--limit", type=int, default=300)
    p = sp.add_parser("check"); p.add_argument("dir"); p.add_argument("--workers", type=int, default=8)
    p = sp.add_parser("quarantine"); p.add_argument("plan")
    p = sp.add_parser("undo"); p.add_argument("batch"); p.add_argument("--prefix")
    sp.add_parser("status")
    p = sp.add_parser("lookup"); p.add_argument("--all", action="store_true")
    p = sp.add_parser("tagfix"); p.add_argument("--mojibake", action="store_true")
    p.add_argument("--acoustid"); p.add_argument("--statuses", default="match,title_only")
    p = sp.add_parser("spectrum"); p.add_argument("--all", action="store_true")
    p.add_argument("--workers", type=int, default=6)
    a = ap.parse_args()
    {"scan": cmd_scan, "fingerprint": cmd_fingerprint, "analyze": cmd_analyze,
     "report": cmd_report, "check": cmd_check, "quarantine": cmd_quarantine,
     "undo": cmd_undo, "status": cmd_status, "lookup": cmd_lookup,
     "tagfix": cmd_tagfix, "spectrum": cmd_spectrum}[a.cmd](a)


if __name__ == "__main__":
    main()
