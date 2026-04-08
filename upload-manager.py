"""
Upload Manager - Local web UI for managing SFTP upload queues.

Server definitions (hosts, users, passwords, keys) live in
upload-manager.servers.local.json next to this script. Copy
upload-manager.servers.example.json to that name and edit; the local
file is gitignored and must not be committed.

Usage:
    python upload-manager.py          Start on localhost:8070
    python upload-manager.py 9090     Start on custom port

Open http://localhost:8070 in your browser.
"""
import atexit
import http.server
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime
from urllib.parse import urlparse
import fnmatch

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")),
                         "upload-manager")
os.makedirs(STATE_DIR, exist_ok=True)
PID_FILE = os.path.join(STATE_DIR, "upload-manager.pid")

_server_ref = None
_closing_timer = None
_closing_lock = threading.Lock()

_SET_KEYS = ("ignore_dirs", "ignore_files", "ignore_ext", "own_prefixes")


def _load_servers():
    """Load server definitions from gitignored JSON (no credentials in repo)."""
    cfg_path = os.path.join(BASE_DIR, "upload-manager.servers.local.json")
    example = os.path.join(BASE_DIR, "upload-manager.servers.example.json")
    if not os.path.isfile(cfg_path):
        print(
            "Upload Manager: missing upload-manager.servers.local.json\n"
            f"  Copy:\n    {example}\n  to:\n    {cfg_path}\n"
            "  and edit with your hosts and credentials.\n",
            file=sys.stderr,
        )
        sys.exit(1)
    try:
        with open(cfg_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        print(f"Upload Manager: could not read config: {e}", file=sys.stderr)
        sys.exit(1)
    if not isinstance(raw, dict) or not raw:
        print("Upload Manager: config must be a non-empty JSON object.", file=sys.stderr)
        sys.exit(1)
    out = {}
    for key, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        cfg = dict(entry)
        for sk in _SET_KEYS:
            val = cfg.get(sk)
            if isinstance(val, list):
                cfg[sk] = set(val)
            elif val is None:
                cfg[sk] = set()
        ws = cfg.get("workspace")
        if ws and not os.path.isabs(ws):
            cfg["workspace"] = os.path.normpath(os.path.join(BASE_DIR, ws))
        kp = cfg.get("key_path")
        if kp:
            cfg["key_path"] = os.path.expanduser(kp)
        qbn = cfg.pop("queue_basename", None)
        if qbn:
            cfg["queue_file"] = os.path.join(STATE_DIR, qbn)
        elif "queue_file" in cfg and not os.path.isabs(cfg["queue_file"]):
            cfg["queue_file"] = os.path.join(STATE_DIR, cfg["queue_file"])
        lbn = cfg.pop("log_basename", None)
        if lbn:
            cfg["log_file"] = os.path.join(STATE_DIR, lbn)
        elif cfg.get("log_file") and not os.path.isabs(cfg["log_file"]):
            cfg["log_file"] = os.path.join(STATE_DIR, cfg["log_file"])
        out[key] = cfg
    return out


SERVERS = _load_servers()

upload_state = {
    key: {"status": "idle", "message": "", "last_result": None, "last_time": None}
    for key in SERVERS
}
state_lock = threading.Lock()


# ── Queue operations ──

def read_queue(server_key):
    qf = SERVERS[server_key]["queue_file"]
    if not os.path.isfile(qf):
        return []
    try:
        with open(qf, "r", encoding="utf-8") as f:
            lines = f.readlines()
    except Exception:
        return []

    workspace = SERVERS[server_key]["workspace"]
    seen = {}
    for line in lines:
        line = line.strip()
        if "||" not in line:
            continue
        local, remote = line.split("||", 1)
        if remote in seen:
            continue
        seen[remote] = local

    files = []
    for remote, local in seen.items():
        try:
            rel = os.path.relpath(local, workspace)
        except ValueError:
            rel = local
        exists = os.path.isfile(local)
        files.append({
            "local": local,
            "remote": remote,
            "relative": rel.replace(os.sep, "/"),
            "exists": exists,
            "size": os.path.getsize(local) if exists else 0,
        })
    return files


def clear_server_queue(server_key):
    qf = SERVERS[server_key]["queue_file"]
    if os.path.isfile(qf):
        with open(qf, "w", encoding="utf-8") as f:
            pass


def drain_queue(server_key):
    qf = SERVERS[server_key]["queue_file"]
    if not os.path.isfile(qf):
        return []
    try:
        with open(qf, "r", encoding="utf-8") as f:
            lines = f.readlines()
        with open(qf, "w", encoding="utf-8") as f:
            pass
    except Exception:
        return []

    seen = {}
    for line in lines:
        line = line.strip()
        if "||" not in line:
            continue
        local, remote = line.split("||", 1)
        if os.path.isfile(local):
            seen[remote] = local
    return list(seen.items())


def requeue(server_key, pairs):
    qf = SERVERS[server_key]["queue_file"]
    with open(qf, "a", encoding="utf-8") as f:
        for remote, local in pairs:
            f.write(f"{local}||{remote}\n")


def read_log_tail(server_key, n=20):
    lf = SERVERS[server_key]["log_file"]
    if not os.path.isfile(lf):
        return []
    try:
        with open(lf, "r", encoding="utf-8") as f:
            lines = f.readlines()
        return [l.strip() for l in lines[-n:]]
    except Exception:
        return []


# ── Scan ──

def _is_ignored(rel_path, cfg):
    rel_fwd = rel_path.replace(os.sep, "/")
    parts = rel_fwd.split("/")
    for part in parts:
        if part in cfg.get("ignore_dirs", set()):
            return True
    basename = os.path.basename(rel_path)
    if basename in cfg.get("ignore_files", set()):
        is_own = any(rel_fwd.startswith(p) for p in cfg.get("own_prefixes", set()))
        if not is_own:
            return True
    _, ext = os.path.splitext(basename)
    if ext.lower() in cfg.get("ignore_ext", set()):
        return True
    return False


def _load_uploadignore(directory):
    """Read .uploadignore from a directory, return list of patterns."""
    path = os.path.join(directory, ".uploadignore")
    if not os.path.isfile(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            return [l.strip() for l in f
                    if l.strip() and not l.strip().startswith("#")]
    except OSError:
        return []


def _is_upload_ignored(full_path, ignore_map):
    """Check if a file matches any applicable .uploadignore pattern.

    Patterns without '/' match by filename anywhere under the ignore dir.
    Patterns with '/' match against the relative path from the ignore dir.
    """
    for ignore_dir, patterns in ignore_map.items():
        try:
            rel = os.path.relpath(full_path, ignore_dir)
        except ValueError:
            continue
        if rel.startswith(".."):
            continue
        rel_fwd = rel.replace(os.sep, "/")
        basename = os.path.basename(full_path)
        for pat in patterns:
            if "/" in pat:
                if fnmatch.fnmatch(rel_fwd, pat):
                    return True
            else:
                if fnmatch.fnmatch(basename, pat):
                    return True
    return False


def get_last_upload_time(server_key):
    """Parse the log to find the timestamp of the last successful 'Batch complete' line."""
    lf = SERVERS[server_key]["log_file"]
    if not os.path.isfile(lf):
        return None
    try:
        with open(lf, "r", encoding="utf-8") as f:
            lines = f.readlines()
    except Exception:
        return None

    for line in reversed(lines):
        if "Batch complete" in line or "Uploaded " in line:
            try:
                ts_str = line[:23].strip()
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S,%f")
                return time.mktime(dt.timetuple())
            except (ValueError, IndexError):
                continue
    return None


def _manifest_path(server_key):
    return os.path.join(STATE_DIR, server_key + "-manifest.txt")


def _read_manifest(server_key):
    mf = _manifest_path(server_key)
    if not os.path.isfile(mf):
        return set()
    try:
        with open(mf, "r", encoding="utf-8") as f:
            return {line.strip() for line in f if line.strip()}
    except OSError:
        return set()


def _add_to_manifest(server_key, remote_paths):
    if not remote_paths:
        return
    mf = _manifest_path(server_key)
    with open(mf, "a", encoding="utf-8") as f:
        for rp in remote_paths:
            f.write(rp + "\n")


def scan_workspace(server_key):
    """Find new files and recently modified files, then add them to the queue."""
    cfg = SERVERS[server_key]
    workspace = cfg["workspace"]
    remote_base = cfg["remote_base"]
    queue_file = cfg["queue_file"]

    if not os.path.isdir(workspace):
        return {"found": 0, "queued": 0, "error": f"Workspace not found: {workspace}"}

    cutoff = get_last_upload_time(server_key)
    if cutoff is None:
        cutoff = time.time() - 86400 * 7

    manifest = _read_manifest(server_key)

    already_queued = set()
    if os.path.isfile(queue_file):
        try:
            with open(queue_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if "||" in line:
                        _, remote = line.split("||", 1)
                        already_queued.add(remote)
        except Exception:
            pass

    uploadignore = {}
    found = []
    for root, dirs, files in os.walk(workspace):
        pats = _load_uploadignore(root)
        if pats:
            uploadignore[os.path.normpath(root)] = pats

        rel_root = os.path.relpath(root, workspace)
        if rel_root == ".":
            rel_root = ""
        dirs[:] = [d for d in dirs if d not in cfg.get("ignore_dirs", set())]

        for fname in files:
            full_path = os.path.join(root, fname)
            rel_path = os.path.join(rel_root, fname) if rel_root else fname

            if _is_ignored(rel_path, cfg):
                continue

            if _is_upload_ignored(full_path, uploadignore):
                continue

            remote_path = remote_base + "/" + rel_path.replace(os.sep, "/")

            try:
                mtime = os.path.getmtime(full_path)
            except OSError:
                continue

            if mtime > cutoff or remote_path not in manifest:
                found.append((full_path, remote_path))

    new_count = 0
    if found:
        os.makedirs(os.path.dirname(queue_file), exist_ok=True)
        with open(queue_file, "a", encoding="utf-8") as f:
            for local, remote in found:
                if remote not in already_queued:
                    f.write(f"{local}||{remote}\n")
                    new_count += 1
                    already_queued.add(remote)

    return {"found": len(found), "queued": new_count}


# ── Upload ──

def _write_log(log_file, message):
    if not log_file:
        return
    try:
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S,%f")[:23]
        with open(log_file, "a", encoding="utf-8") as f:
            f.write(f"{ts} {message}\n")
    except OSError:
        pass


def _ensure_remote_dir(sftp, remote_dir, remote_base):
    dirs_to_create = []
    d = remote_dir
    while d and d != remote_base and d != "/":
        try:
            sftp.stat(d)
            break
        except FileNotFoundError:
            dirs_to_create.append(d)
            d = "/".join(d.split("/")[:-1])
    for dd in reversed(dirs_to_create):
        sftp.mkdir(dd)


def do_upload(server_key):
    cfg = SERVERS[server_key]

    with state_lock:
        if upload_state[server_key]["status"] == "uploading":
            return
        upload_state[server_key] = {
            "status": "uploading", "message": "Connecting...",
            "last_result": None, "last_time": None,
        }

    pairs = drain_queue(server_key)
    if not pairs:
        with state_lock:
            upload_state[server_key] = {
                "status": "idle", "message": "Nothing to upload",
                "last_result": "empty", "last_time": time.time(),
            }
        return

    transport = None
    sftp = None
    try:
        import paramiko

        with state_lock:
            upload_state[server_key]["message"] = (
                f"Connecting to {cfg['host']}:{cfg['port']}..."
            )

        transport = paramiko.Transport((cfg["host"], cfg["port"]))

        if cfg["auth"] == "key" and cfg.get("key_path"):
            passphrase = cfg.get("key_passphrase") or os.environ.get(
                cfg.get("key_passphrase_env", ""), None
            )
            try:
                key = paramiko.RSAKey.from_private_key_file(
                    cfg["key_path"], password=passphrase or None
                )
                transport.connect(username=cfg["user"], pkey=key)
            except paramiko.ssh_exception.SSHException:
                if cfg.get("password"):
                    transport.close()
                    transport = paramiko.Transport((cfg["host"], cfg["port"]))
                    transport.connect(username=cfg["user"], password=cfg["password"])
                else:
                    raise
        else:
            transport.connect(username=cfg["user"], password=cfg["password"])

        sftp = paramiko.SFTPClient.from_transport(transport)

        uploaded = 0
        skipped = []
        uploaded_remotes = []
        log_file = cfg.get("log_file")
        for i, (remote, local) in enumerate(pairs):
            if not os.path.isfile(local):
                skipped.append(os.path.basename(local))
                continue

            with state_lock:
                upload_state[server_key]["message"] = (
                    f"Uploading {i + 1}/{len(pairs)}: {os.path.basename(local)}"
                )

            remote_dir = "/".join(remote.split("/")[:-1])
            _ensure_remote_dir(sftp, remote_dir, cfg["remote_base"])
            sftp.put(local, remote)
            uploaded += 1
            uploaded_remotes.append(remote)
            _write_log(log_file,
                       f"Uploaded {remote} ({os.path.getsize(local)} bytes)")

        _add_to_manifest(server_key, uploaded_remotes)

        msg = f"Uploaded {uploaded}/{len(pairs)} files"
        if skipped:
            msg += f" ({len(skipped)} missing)"
        _write_log(log_file,
                   f"Batch complete: {uploaded}/{len(pairs)} files uploaded")

        with state_lock:
            upload_state[server_key] = {
                "status": "idle", "message": msg,
                "last_result": "success" if not skipped else "partial",
                "last_time": time.time(),
            }

    except Exception as e:
        requeue(server_key, pairs)
        with state_lock:
            upload_state[server_key] = {
                "status": "idle", "message": f"Failed: {e}",
                "last_result": "error", "last_time": time.time(),
            }
    finally:
        if sftp:
            try:
                sftp.close()
            except Exception:
                pass
        if transport:
            try:
                transport.close()
            except Exception:
                pass


# ── Close-on-tab-close ──

def _schedule_closing(delay=5):
    """Start a delayed shutdown; cancelled if the page reloads within the delay."""
    global _closing_timer
    with _closing_lock:
        if _closing_timer is not None:
            _closing_timer.cancel()
        _closing_timer = threading.Timer(
            delay, lambda: _server_ref and _server_ref.shutdown())
        _closing_timer.daemon = True
        _closing_timer.start()


def _cancel_closing():
    global _closing_timer
    with _closing_lock:
        if _closing_timer is not None:
            _closing_timer.cancel()
            _closing_timer = None


# ── HTTP Handler ──

class Handler(http.server.BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        pass

    def _no_cache_headers(self):
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        self.send_header("Expires", "0")

    def _json(self, data, status=200):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self._no_cache_headers()
        self.end_headers()
        self.wfile.write(body)

    def _html(self, html):
        body = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._no_cache_headers()
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        elif path == "/":
            _cancel_closing()
            self._html(HTML_PAGE)
        elif path == "/api/status":
            result = {}
            for key, cfg in SERVERS.items():
                files = read_queue(key)
                with state_lock:
                    st = dict(upload_state[key])
                result[key] = {
                    "name": cfg["name"],
                    "subtitle": cfg["subtitle"],
                    "host": cfg["host"],
                    "port": cfg["port"],
                    "files": files,
                    "file_count": len(files),
                    "log": read_log_tail(key, 10),
                    **st,
                }
            self._json(result)
        else:
            self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/shutdown":
            self._json({"ok": True, "message": "Shutting down"})
            threading.Thread(target=lambda: _server_ref and _server_ref.shutdown(), daemon=True).start()
            return

        elif path == "/api/closing":
            _schedule_closing()
            self.send_response(204)
            self.end_headers()
            return

        elif path.startswith("/api/upload/"):
            key = path.rsplit("/", 1)[-1]
            if key == "all":
                for k in SERVERS:
                    threading.Thread(target=do_upload, args=(k,), daemon=True).start()
                self._json({"ok": True, "message": "Uploading all..."})
            elif key in SERVERS:
                threading.Thread(target=do_upload, args=(key,), daemon=True).start()
                self._json({"ok": True, "message": f"Uploading {SERVERS[key]['name']}..."})
            else:
                self._json({"ok": False, "message": "Unknown server"}, 404)

        elif path.startswith("/api/clear/"):
            key = path.rsplit("/", 1)[-1]
            if key == "all":
                for k in SERVERS:
                    clear_server_queue(k)
                self._json({"ok": True, "message": "All queues cleared"})
            elif key in SERVERS:
                clear_server_queue(key)
                self._json({"ok": True, "message": f"{SERVERS[key]['name']} cleared"})
            else:
                self._json({"ok": False, "message": "Unknown server"}, 404)

        elif path.startswith("/api/scan/"):
            key = path.rsplit("/", 1)[-1]
            if key == "all":
                total_found = 0
                total_queued = 0
                for k in SERVERS:
                    r = scan_workspace(k)
                    total_found += r["found"]
                    total_queued += r["queued"]
                self._json({
                    "ok": True,
                    "message": f"Found {total_found} modified, queued {total_queued} new",
                    "found": total_found, "queued": total_queued,
                })
            elif key in SERVERS:
                r = scan_workspace(key)
                self._json({
                    "ok": True,
                    "message": f"Found {r['found']} modified, queued {r['queued']} new",
                    **r,
                })
            else:
                self._json({"ok": False, "message": "Unknown server"}, 404)

        else:
            self.send_error(404)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()


# ── HTML Page ──

HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Upload Manager</title>
<style>
*, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

:root {
  --bg: #0c0c0c;
  --surface: #161616;
  --surface2: #1e1e1e;
  --border: #2a2a2a;
  --text: #e4e4e4;
  --text2: #888;
  --accent: #3b82f6;
  --green: #22c55e;
  --red: #ef4444;
  --yellow: #eab308;
  --orange: #f97316;
  --radius: 10px;
}

body {
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  background: var(--bg);
  color: var(--text);
  min-height: 100vh;
}

header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 20px 28px;
  border-bottom: 1px solid var(--border);
  background: var(--surface);
}

header h1 {
  font-size: 20px;
  font-weight: 600;
  letter-spacing: -0.3px;
}

header .subtitle {
  font-size: 13px;
  color: var(--text2);
  margin-top: 2px;
}

.header-actions {
  display: flex;
  gap: 10px;
  align-items: center;
}

.btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 8px 16px;
  border: 1px solid var(--border);
  border-radius: 6px;
  background: var(--surface2);
  color: var(--text);
  font-size: 13px;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
  white-space: nowrap;
}

.btn:hover { background: #252525; border-color: #444; }
.btn:active { transform: scale(0.97); }

.btn-primary {
  background: var(--accent);
  border-color: var(--accent);
  color: #fff;
}
.btn-primary:hover { background: #2563eb; }

.btn-danger {
  color: var(--red);
  border-color: #3a1a1a;
}
.btn-danger:hover { background: #1a1010; border-color: var(--red); }

.btn:disabled {
  opacity: 0.4;
  cursor: not-allowed;
  transform: none;
}

.grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(380px, 1fr));
  gap: 20px;
  padding: 24px 28px;
  max-width: 1400px;
}

.card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  overflow: hidden;
  display: flex;
  flex-direction: column;
}

.card-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 16px 18px;
  border-bottom: 1px solid var(--border);
}

.card-title {
  font-size: 15px;
  font-weight: 600;
}

.card-sub {
  font-size: 12px;
  color: var(--text2);
  margin-top: 2px;
}

.badge {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  min-width: 24px;
  height: 24px;
  padding: 0 7px;
  border-radius: 12px;
  font-size: 12px;
  font-weight: 600;
}

.badge-count {
  background: var(--accent);
  color: #fff;
}

.badge-empty {
  background: var(--surface2);
  color: var(--text2);
}

.card-status {
  padding: 10px 18px;
  font-size: 12px;
  border-bottom: 1px solid var(--border);
  display: flex;
  align-items: center;
  gap: 8px;
  min-height: 38px;
}

.status-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  flex-shrink: 0;
}

.status-idle .status-dot { background: var(--text2); }
.status-uploading .status-dot { background: var(--accent); animation: pulse 1s infinite; }
.status-success .status-dot { background: var(--green); }
.status-error .status-dot { background: var(--red); }
.status-partial .status-dot { background: var(--yellow); }
.status-empty .status-dot { background: var(--text2); }

@keyframes pulse {
  0%, 100% { opacity: 1; transform: scale(1); }
  50% { opacity: 0.4; transform: scale(0.8); }
}

.file-list {
  flex: 1;
  overflow-y: auto;
  max-height: 260px;
  min-height: 60px;
}

.file-list-empty {
  padding: 24px 18px;
  text-align: center;
  color: var(--text2);
  font-size: 13px;
}

.file-item {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 8px 18px;
  font-size: 12px;
  font-family: "Cascadia Code", "Fira Code", "Consolas", monospace;
  border-bottom: 1px solid #1a1a1a;
  transition: background 0.1s;
}

.file-item:hover { background: var(--surface2); }

.file-path {
  flex: 1;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: var(--text);
}

.file-size {
  color: var(--text2);
  font-size: 11px;
  flex-shrink: 0;
}

.file-missing {
  color: var(--red);
  font-size: 11px;
  flex-shrink: 0;
}

.card-actions {
  display: flex;
  gap: 8px;
  padding: 14px 18px;
  border-top: 1px solid var(--border);
}

.card-actions .btn { flex: 1; justify-content: center; }

.toast-container {
  position: fixed;
  bottom: 20px;
  right: 20px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  z-index: 1000;
}

.toast {
  padding: 10px 16px;
  border-radius: 8px;
  font-size: 13px;
  background: var(--surface);
  border: 1px solid var(--border);
  box-shadow: 0 4px 20px rgba(0,0,0,0.4);
  animation: slideIn 0.25s ease-out;
  max-width: 340px;
}

.toast-success { border-color: var(--green); color: var(--green); }
.toast-error { border-color: var(--red); color: var(--red); }
.toast-info { border-color: var(--accent); color: var(--accent); }

@keyframes slideIn {
  from { opacity: 0; transform: translateY(10px); }
  to { opacity: 1; transform: translateY(0); }
}

.log-toggle {
  padding: 6px 18px;
  font-size: 11px;
  color: var(--text2);
  cursor: pointer;
  user-select: none;
  border-top: 1px solid var(--border);
}
.log-toggle:hover { color: var(--text); }

.log-panel {
  max-height: 0;
  overflow: hidden;
  transition: max-height 0.25s ease;
  background: #0a0a0a;
}
.log-panel.open { max-height: 200px; overflow-y: auto; }

.log-line {
  padding: 2px 18px;
  font-size: 11px;
  font-family: "Cascadia Code", "Fira Code", "Consolas", monospace;
  color: var(--text2);
  white-space: nowrap;
}

.refresh-indicator {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--green);
  opacity: 0.5;
  transition: opacity 0.3s;
}
.refresh-indicator.active { opacity: 1; }
.refresh-indicator.dead { background: var(--red); opacity: 1; }

.disconnect-banner {
  display: none;
  background: rgba(239,68,68,0.12);
  border-bottom: 1px solid rgba(239,68,68,0.3);
  color: var(--red);
  font-size: 13px;
  padding: 10px 28px;
  align-items: center;
  gap: 10px;
}
.disconnect-banner.show { display: flex; }
.disconnect-banner .btn { font-size: 12px; padding: 5px 12px; }

.quick-links-toggle {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 7px 13px;
  border: 1px solid var(--border);
  border-radius: 6px;
  background: var(--surface2);
  color: var(--text2);
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
}
.quick-links-toggle:hover { color: var(--text); background: #252525; border-color: #444; }
.quick-links-toggle.active { color: var(--accent); border-color: rgba(59,130,246,0.4); background: rgba(59,130,246,0.08); }

.quick-links {
  background: var(--surface);
  border-bottom: 1px solid var(--border);
  max-height: 0;
  overflow: hidden;
  transition: max-height 0.35s ease;
}
.quick-links.open { max-height: 500px; }

.quick-links-inner {
  padding: 16px 28px 20px;
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 16px 32px;
}
@media (max-width: 960px) {
  .quick-links-inner { grid-template-columns: repeat(2, 1fr); }
}
@media (max-width: 600px) {
  .quick-links-inner { grid-template-columns: 1fr; }
}

.link-group { min-width: 0; }

.link-group-label {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 10px;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.7px;
  color: var(--text2);
  margin-bottom: 8px;
  padding-bottom: 6px;
  border-bottom: 1px solid var(--border);
}

.link-group-label .dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  flex-shrink: 0;
}

.link-group-items {
  display: flex;
  flex-wrap: wrap;
  gap: 5px;
}

.quick-link {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  padding: 4px 9px;
  border-radius: 5px;
  font-size: 12px;
  color: var(--text);
  text-decoration: none;
  background: var(--surface2);
  border: 1px solid transparent;
  transition: all 0.15s;
  white-space: nowrap;
  line-height: 1.4;
}
.quick-link:hover {
  background: #252525;
  border-color: var(--border);
  color: var(--accent);
}
.quick-link .ext {
  font-size: 9px;
  opacity: 0.3;
  margin-left: 1px;
}
.quick-link:hover .ext { opacity: 0.7; }
</style>
</head>
<body>

<header>
  <div>
    <h1>Upload Manager</h1>
    <div class="subtitle">SFTP queue dashboard</div>
  </div>
  <div class="header-actions">
    <a class="btn" href="http://localhost:8080" target="_blank" title="Campaign Hub" style="font-size:15px;padding:6px 10px">&#9636;</a>
    <button class="quick-links-toggle" id="navToggle" onclick="toggleQuickLinks()" title="Quick Links">&#9776; Links</button>
    <div class="refresh-indicator" id="refreshDot" title="Auto-refreshing every 5s"></div>
    <button class="btn" onclick="scanAll()" id="scanAllBtn">Scan All</button>
    <button class="btn btn-primary" onclick="uploadAll()" id="uploadAllBtn">Upload All</button>
  </div>
</header>

<nav class="quick-links" id="quickLinks">
  <div class="quick-links-inner">

    <div class="link-group">
      <div class="link-group-label"><span class="dot" style="background:#22c55e"></span>Production &mdash; jeannieevans.com</div>
      <div class="link-group-items">
        <a href="https://www.jeannieevans.com" target="_blank" class="quick-link">Site <span class="ext">&#8599;</span></a>
        <a href="#" onclick="wpOpen('https://www.jeannieevans.com/wp-admin/');return false" class="quick-link" style="color:var(--green);border-color:rgba(34,197,94,0.25)">Log in <span class="ext">&#8599;</span></a>
        <a href="https://www.jeannieevans.com/wp-admin/" target="_blank" class="quick-link">WP Admin <span class="ext">&#8599;</span></a>
        <a href="https://www.jeannieevans.com/wp-admin/admin.php?page=jecm-content-manager" target="_blank" class="quick-link">Content Mgr <span class="ext">&#8599;</span></a>
        <a href="https://www.jeannieevans.com/wp-admin/admin.php?page=rank-math" target="_blank" class="quick-link">Rank Math <span class="ext">&#8599;</span></a>
        <a href="https://www.jeannieevans.com/wp-admin/options-general.php?page=wprocket#dashboard" target="_blank" class="quick-link">WP Rocket <span class="ext">&#8599;</span></a>
      </div>
    </div>

    <div class="link-group">
      <div class="link-group-label"><span class="dot" style="background:#f97316"></span>Staging &mdash; jeanniedraft</div>
      <div class="link-group-items">
        <a href="https://jeanniedraft.wpenginepowered.com" target="_blank" class="quick-link">Site <span class="ext">&#8599;</span></a>
        <a href="#" onclick="wpOpen('https://jeanniedraft.wpenginepowered.com/wp-admin/');return false" class="quick-link" style="color:var(--orange);border-color:rgba(249,115,22,0.25)">Log in <span class="ext">&#8599;</span></a>
        <a href="https://jeanniedraft.wpenginepowered.com/wp-admin/" target="_blank" class="quick-link">WP Admin <span class="ext">&#8599;</span></a>
        <a href="https://jeanniedraft.wpenginepowered.com/wp-admin/admin.php?page=jecm-content-manager" target="_blank" class="quick-link">Content Mgr <span class="ext">&#8599;</span></a>
        <a href="https://jeanniedraft.wpenginepowered.com/wp-admin/admin.php?page=rank-math" target="_blank" class="quick-link">Rank Math <span class="ext">&#8599;</span></a>
        <a href="https://jeanniedraft.wpenginepowered.com/wp-admin/options-general.php?page=wprocket#dashboard" target="_blank" class="quick-link">WP Rocket <span class="ext">&#8599;</span></a>
      </div>
    </div>

    <div class="link-group">
      <div class="link-group-label"><span class="dot" style="background:#3b82f6"></span>Herbie Dashboard</div>
      <div class="link-group-items">
        <a href="https://herbiecreative.com/jeannieevans/" target="_blank" class="quick-link">Dashboard <span class="ext">&#8599;</span></a>
        <a href="https://herbiecreative.com/jeannieevans/seo-report.php" target="_blank" class="quick-link">SEO Report <span class="ext">&#8599;</span></a>
      </div>
    </div>

    <div class="link-group">
      <div class="link-group-label"><span class="dot" style="background:#a855f7"></span>Hosting &amp; Google</div>
      <div class="link-group-items">
        <a href="https://my.wpengine.com" target="_blank" class="quick-link">WP Engine <span class="ext">&#8599;</span></a>
        <a href="https://my.wpengine.com/installs/jeannieevans" target="_blank" class="quick-link">WPE Prod <span class="ext">&#8599;</span></a>
        <a href="https://my.wpengine.com/installs/jeanniedraft" target="_blank" class="quick-link">WPE Staging <span class="ext">&#8599;</span></a>
        <a href="https://my.bluehost.com" target="_blank" class="quick-link">Bluehost <span class="ext">&#8599;</span></a>
        <a href="https://search.google.com/u/3/search-console?resource_id=https%3A%2F%2Fwww.jeannieevans.com%2F" target="_blank" class="quick-link">Search Console <span class="ext">&#8599;</span></a>
        <a href="https://analytics.google.com/analytics/web/?authuser=3#/a385480968p525812226/reports/intelligenthome" target="_blank" class="quick-link">Analytics <span class="ext">&#8599;</span></a>
        <a href="https://console.cloud.google.com" target="_blank" class="quick-link">Cloud Console <span class="ext">&#8599;</span></a>
      </div>
    </div>

    <div class="link-group">
      <div class="link-group-label"><span class="dot" style="background:#eab308"></span>Google Docs</div>
      <div class="link-group-items">
        <a href="https://docs.google.com/document/d/1QBbl-6dGVPk-tRIk67uLDEkX22DhywCvgrmVWXCGKGM/edit" target="_blank" class="quick-link">Posts Doc <span class="ext">&#8599;</span></a>
        <a href="https://docs.google.com/document/d/1X9_aJOIOzn-PMyQEwqvjW_eBEz_0ZJk3JntRYaUILls/edit" target="_blank" class="quick-link">SEO Questions <span class="ext">&#8599;</span></a>
        <a href="https://docs.google.com/document/d/1hsT96FLG7T8pwAafzHG59l2ypnuwuDfZ1tiJYmOdXxE/edit" target="_blank" class="quick-link">Website SEO <span class="ext">&#8599;</span></a>
        <a href="https://drive.google.com/drive/folders/1aVQBB4gnSO7gJqD0OhsnFCLXZVmTWQMU" target="_blank" class="quick-link">Post Hub <span class="ext">&#8599;</span></a>
        <a href="https://drive.google.com/drive/folders/1LzFE1Mhp40DTlFixKQAbOiLhdpPdzI0g" target="_blank" class="quick-link">Event Info <span class="ext">&#8599;</span></a>
      </div>
    </div>

    <div class="link-group">
      <div class="link-group-label"><span class="dot" style="background:#ec4899"></span>Social</div>
      <div class="link-group-items">
        <a href="https://x.com/jeannie4il" target="_blank" class="quick-link">X <span class="ext">&#8599;</span></a>
        <a href="https://www.facebook.com/profile.php?id=61583491726785" target="_blank" class="quick-link">Facebook <span class="ext">&#8599;</span></a>
        <a href="https://www.instagram.com/jeannie4il/" target="_blank" class="quick-link">Instagram <span class="ext">&#8599;</span></a>
        <a href="https://www.tiktok.com/@togetherforillinois" target="_blank" class="quick-link">TikTok <span class="ext">&#8599;</span></a>
        <a href="https://www.youtube.com/@Jeannie4IL" target="_blank" class="quick-link">YouTube <span class="ext">&#8599;</span></a>
      </div>
    </div>

  </div>
</nav>

<div class="disconnect-banner" id="disconnectBanner">
  <span>Server disconnected — the upload manager process has stopped.</span>
  <button class="btn" onclick="location.reload()">Reload</button>
</div>
<div class="grid" id="grid"></div>
<div class="toast-container" id="toasts"></div>

<script>
const SERVER_ORDER = ["bluehost", "bluehost_private", "walestown", "wpengine", "wpengine_prod"];
let lastData = {};
const openLogs = new Set();

function fmt(bytes) {
  if (bytes < 1024) return bytes + " B";
  if (bytes < 1048576) return (bytes / 1024).toFixed(1) + " KB";
  return (bytes / 1048576).toFixed(1) + " MB";
}

function timeAgo(ts) {
  if (!ts) return "";
  const s = Math.floor((Date.now() / 1000) - ts);
  if (s < 5) return "just now";
  if (s < 60) return s + "s ago";
  if (s < 3600) return Math.floor(s / 60) + "m ago";
  return Math.floor(s / 3600) + "h ago";
}

function statusClass(srv) {
  if (srv.status === "uploading") return "status-uploading";
  if (srv.last_result === "success") return "status-success";
  if (srv.last_result === "error") return "status-error";
  if (srv.last_result === "partial") return "status-partial";
  if (srv.last_result === "empty") return "status-empty";
  return "status-idle";
}

function statusText(srv) {
  if (srv.status === "uploading") return srv.message || "Uploading...";
  if (srv.message) {
    const ago = timeAgo(srv.last_time);
    return srv.message + (ago ? " \u2014 " + ago : "");
  }
  return "Idle";
}

function renderCard(key, srv) {
  const isUploading = srv.status === "uploading";
  const count = srv.file_count;
  const badgeClass = count > 0 ? "badge-count" : "badge-empty";

  let fileHtml = "";
  if (count === 0) {
    fileHtml = '<div class="file-list-empty">Queue is empty</div>';
  } else {
    fileHtml = srv.files.map(f => {
      const sizeOrMissing = f.exists
        ? '<span class="file-size">' + fmt(f.size) + '</span>'
        : '<span class="file-missing">MISSING</span>';
      return '<div class="file-item">'
        + '<span class="file-path" title="' + f.remote + '">' + f.relative + '</span>'
        + sizeOrMissing
        + '</div>';
    }).join("");
  }

  let logHtml = "";
  if (srv.log && srv.log.length > 0) {
    const logOpen = openLogs.has(key);
    logHtml = '<div class="log-toggle" onclick="toggleLog(this,\'' + key + '\')">' + (logOpen ? "Hide log" : "Show log") + '</div>'
      + '<div class="log-panel' + (logOpen ? " open" : "") + '">'
      + srv.log.map(l => '<div class="log-line">' + escHtml(l) + '</div>').join("")
      + '</div>';
  }

  return '<div class="card" id="card-' + key + '">'
    + '<div class="card-header">'
    + '  <div><div class="card-title">' + srv.name + '</div>'
    + '    <div class="card-sub">' + srv.subtitle + ' &middot; ' + srv.host + ':' + srv.port + '</div></div>'
    + '  <span class="badge ' + badgeClass + '">' + count + '</span>'
    + '</div>'
    + '<div class="card-status ' + statusClass(srv) + '">'
    + '  <span class="status-dot"></span>'
    + '  <span>' + escHtml(statusText(srv)) + '</span>'
    + '</div>'
    + '<div class="file-list">' + fileHtml + '</div>'
    + logHtml
    + '<div class="card-actions">'
    + '  <button class="btn" onclick="scan(\'' + key + '\')" '
    +     (isUploading ? "disabled" : "") + '>Scan</button>'
    + '  <button class="btn btn-primary" onclick="upload(\'' + key + '\')" '
    +     (isUploading || count === 0 ? "disabled" : "") + '>'
    +     (isUploading ? "Uploading..." : "Upload") + '</button>'
    + '  <button class="btn btn-danger" onclick="clearQ(\'' + key + '\')" '
    +     (isUploading || count === 0 ? "disabled" : "") + '>Clear</button>'
    + '</div>'
    + '</div>';
}

function escHtml(s) {
  const d = document.createElement("div");
  d.textContent = s;
  return d.innerHTML;
}

function toggleLog(el, key) {
  const panel = el.nextElementSibling;
  const open = panel.classList.toggle("open");
  el.textContent = open ? "Hide log" : "Show log";
  if (open) openLogs.add(key); else openLogs.delete(key);
}

function render(data) {
  const grid = document.getElementById("grid");
  grid.innerHTML = SERVER_ORDER.map(k => data[k] ? renderCard(k, data[k]) : "").join("");

  const anyUploading = SERVER_ORDER.some(k => data[k] && data[k].status === "uploading");
  const totalCount = SERVER_ORDER.reduce((n, k) => n + (data[k] ? data[k].file_count : 0), 0);
  const btn = document.getElementById("uploadAllBtn");
  btn.disabled = anyUploading || totalCount === 0;
  btn.textContent = anyUploading ? "Uploading..." : "Upload All";

  document.title = totalCount > 0
    ? "(" + totalCount + ") Upload Manager"
    : "Upload Manager";
}

let serverDead = false;
let consecutiveFails = 0;

function showDisconnected(dead) {
  serverDead = dead;
  document.getElementById("disconnectBanner").classList.toggle("show", dead);
  document.getElementById("refreshDot").classList.toggle("dead", dead);
}

async function refresh() {
  const dot = document.getElementById("refreshDot");
  try {
    const r = await fetch("/api/status");
    lastData = await r.json();
    render(lastData);
    consecutiveFails = 0;
    if (serverDead) showDisconnected(false);
    dot.classList.add("active");
    setTimeout(() => dot.classList.remove("active"), 600);
  } catch (e) {
    consecutiveFails++;
    if (consecutiveFails >= 2) showDisconnected(true);
  }
}

async function upload(key) {
  try {
    const r = await fetch("/api/upload/" + key, { method: "POST" });
    const d = await r.json();
    toast(d.message, "info");
    setTimeout(refresh, 500);
    pollUntilIdle(key);
  } catch (e) {
    toast("Request failed: " + e.message, "error");
  }
}

async function uploadAll() {
  try {
    const r = await fetch("/api/upload/all", { method: "POST" });
    const d = await r.json();
    toast(d.message, "info");
    setTimeout(refresh, 500);
    SERVER_ORDER.forEach(k => pollUntilIdle(k));
  } catch (e) {
    toast("Request failed: " + e.message, "error");
  }
}

async function clearQ(key) {
  try {
    const r = await fetch("/api/clear/" + key, { method: "POST" });
    const d = await r.json();
    toast(d.message, "success");
    refresh();
  } catch (e) {
    toast("Request failed: " + e.message, "error");
  }
}

function pollUntilIdle(key) {
  const iv = setInterval(async () => {
    await refresh();
    if (lastData[key] && lastData[key].status !== "uploading") {
      clearInterval(iv);
      const r = lastData[key].last_result;
      if (r === "success") toast(lastData[key].name + ": " + lastData[key].message, "success");
      else if (r === "error") toast(lastData[key].name + ": " + lastData[key].message, "error");
      else if (r === "partial") toast(lastData[key].name + ": " + lastData[key].message, "info");
    }
  }, 1000);
}

async function scan(key) {
  if (serverDead) { toast("Server disconnected — restart Upload Manager", "error"); return; }
  try {
    const r = await fetch("/api/scan/" + key, { method: "POST" });
    const d = await r.json();
    toast(d.message, d.queued > 0 ? "success" : "info");
    refresh();
  } catch (e) {
    showDisconnected(true);
    toast("Server disconnected — restart Upload Manager", "error");
  }
}

async function scanAll() {
  if (serverDead) { toast("Server disconnected — restart Upload Manager", "error"); return; }
  try {
    const r = await fetch("/api/scan/all", { method: "POST" });
    const d = await r.json();
    toast(d.message, d.queued > 0 ? "success" : "info");
    refresh();
  } catch (e) {
    showDisconnected(true);
    toast("Server disconnected — restart Upload Manager", "error");
  }
}

function toast(msg, type) {
  const c = document.getElementById("toasts");
  const el = document.createElement("div");
  el.className = "toast toast-" + (type || "info");
  el.textContent = msg;
  c.appendChild(el);
  setTimeout(() => { el.style.opacity = "0"; setTimeout(() => el.remove(), 300); }, 4000);
}

function wpOpen(url) {
  var a = document.createElement('a');
  a.href = url;
  var loginUrl = a.protocol + '//' + a.host + '/wp-login.php';
  var w = window.open('', '_blank');
  w.document.write(
    '<html><head><title>Logging in\u2026</title></head><body style="background:#1e1e1e;color:#aaa;font-family:system-ui;display:flex;align-items:center;justify-content:center;height:100vh;margin:0">' +
    '<div>Logging in\u2026</div>' +
    '<form id="f" method="POST" action="' + loginUrl + '">' +
    '<input type="hidden" name="log" value="admin">' +
    '<input type="hidden" name="pwd" value="Jeannie4IL2026!">' +
    '<input type="hidden" name="redirect_to" value="' + url + '">' +
    '<input type="hidden" name="wp-submit" value="Log In">' +
    '<input type="hidden" name="rememberme" value="forever">' +
    '</form><script>document.getElementById("f").submit()<\/script></body></html>'
  );
  w.document.close();
}

function toggleQuickLinks() {
  const panel = document.getElementById('quickLinks');
  const btn = document.getElementById('navToggle');
  const isOpen = panel.classList.toggle('open');
  btn.classList.toggle('active', isOpen);
  localStorage.setItem('quickLinksOpen', isOpen ? '1' : '0');
}

(function initQuickLinks() {
  const saved = localStorage.getItem('quickLinksOpen');
  if (saved === null || saved === '1') {
    document.getElementById('quickLinks').classList.add('open');
    document.getElementById('navToggle').classList.add('active');
  }
})();

refresh();
setInterval(refresh, 5000);

window.addEventListener("pagehide", () => navigator.sendBeacon("/api/closing"));
</script>
</body>
</html>
"""


# ── Process management ──

def _kill_old_instance():
    """Kill a previous Upload Manager process using the PID file."""
    if not os.path.isfile(PID_FILE):
        return
    try:
        with open(PID_FILE, "r") as f:
            old_pid = int(f.read().strip())
        subprocess.run(
            ["taskkill", "/PID", str(old_pid), "/F"],
            capture_output=True, timeout=5,
        )
        time.sleep(0.5)
    except (ValueError, OSError, subprocess.TimeoutExpired):
        pass
    try:
        os.remove(PID_FILE)
    except OSError:
        pass


def _write_pid():
    with open(PID_FILE, "w") as f:
        f.write(str(os.getpid()))


def _cleanup_pid():
    try:
        os.remove(PID_FILE)
    except OSError:
        pass


# ── Main ──

def main():
    global _server_ref
    no_browser = "--no-browser" in sys.argv
    args = [a for a in sys.argv[1:] if a != "--no-browser"]

    _kill_old_instance()
    _write_pid()
    atexit.register(_cleanup_pid)

    port = int(args[0]) if args else 8070
    http.server.HTTPServer.allow_reuse_address = True
    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
    _server_ref = server
    print(f"Upload Manager running at http://localhost:{port}")
    if not no_browser:
        try:
            import webbrowser
            webbrowser.open(f"http://localhost:{port}")
        except Exception:
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        _cleanup_pid()
        print("Upload Manager stopped.")


if __name__ == "__main__":
    main()
