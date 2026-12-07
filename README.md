# earprint

A ledger and duplicate finder for a local audio library. It matches files by
**sound** (Chromaprint fingerprints plus duration), not by name, and it never
deletes anything.

- Finds the same recording saved as FLAC, WAV and MP3, whatever the tags or file names say.
- Does not treat remixes, covers, live takes or radio edits as duplicates
  (`same` / `contained` / `related` are separate labels).
- Reports tags that disagree with file names, including mojibake (cp1251 read as latin-1).
- `check <folder>` answers "what is new in this archive?": already present, better-quality copies, genuinely new tracks.
- Every change goes to an append-only log. Files are moved to a quarantine folder and `undo <batch>` restores them.

## Requirements

    brew install chromaprint ffmpeg        # fpcalc, ffmpeg
    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

## Usage

Put the script at `<library>/_muz/muz.py`. The library root is the folder that contains `_muz/`;
the ledger, reports and `_quarantine/` are created relative to it.

    python muz.py scan <library>           # incremental index (one or more directories)
    python muz.py fingerprint              # acoustic fingerprints for new files
    python muz.py analyze                  # match recordings, cluster
    python muz.py report                   # dated Markdown/JSON reports
    python muz.py check <folder>           # one-shot check of a new folder
    python muz.py quarantine plan.json     # move listed files out, logged and undoable
    python muz.py undo <batch>
    python muz.py status

`MUZ_DB`, `MUZ_LOG` and `MUZ_REPORTS` override where the ledger and reports live.
Run `python muz.py --help` for the full command list.

## Status

Personal tool, written for one library and shared as a reference. Expect rough edges.
