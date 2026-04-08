# Upload Manager

Local web UI for queuing and running SFTP uploads to multiple hosts.

## Setup

1. Copy `upload-manager.servers.example.json` to `upload-manager.servers.local.json` in this folder.
2. Edit the local file with your hosts, paths, and credentials (password or SSH key path).
3. Run `python upload-manager.py` or double-click `Upload Manager.bat` (uses `pythonw` on Windows).
4. Open `http://localhost:8070` (or the port you pass as the first argument).

The local JSON file is gitignored and must never be committed.

## Sync with HerbieCreativeSite

If you also keep a copy at the root of the HerbieCreativeSite workspace, treat one location as canonical and copy `upload-manager.py` / `Upload Manager.bat` / the example JSON here before committing so this repo stays current.
