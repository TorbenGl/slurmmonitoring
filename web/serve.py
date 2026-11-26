#!/usr/bin/env python3
# /// script
# requires-python = ">=3.8"
# dependencies = []
# ///
"""Serve the GPU dashboard (web/index.html) and a read-only SQL endpoint for the gpumon SQLite file.

    uv run web/serve.py                       # db: ./data/gpumon.sqlite, http://127.0.0.1:8050
    uv run web/serve.py --db ~/gpumon.sqlite --port 9000 --open

Every request opens the database read-only, so a fresh rsync is picked up immediately (just press "Reload").
"""
import argparse, json, os, sqlite3, sys, time, webbrowser
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
MAX_ROWS = 200000
TIMEOUT_S = 20


def authorizer(action, *_):
    # read-only connection already blocks writes; additionally forbid attaching other files
    return sqlite3.SQLITE_DENY if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH) else sqlite3.SQLITE_OK


def run_query(db, sql, params):
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=10)
    try:
        con.set_authorizer(authorizer)
        t_end = time.time() + TIMEOUT_S
        con.set_progress_handler(lambda: 1 if time.time() > t_end else 0, 100000)
        cur = con.execute(sql, params)
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = cur.fetchmany(MAX_ROWS + 1)
        return {"columns": cols, "rows": rows[:MAX_ROWS], "truncated": len(rows) > MAX_ROWS}
    finally:
        con.close()


class Handler(SimpleHTTPRequestHandler):
    db = None

    def __init__(self, *a, **kw):
        super().__init__(*a, directory=HERE, **kw)

    def log_message(self, fmt, *args):
        if "/api/" not in str(args[0] if args else ""):
            sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def send_json(self, obj, code=200):
        body = json.dumps(obj, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/favicon"):
            self.send_response(204); self.end_headers(); return
        if self.path.startswith("/api/ping"):
            if not os.path.exists(self.db):
                return self.send_json({"error": "database not found: %s (run ./sync.sh first)" % self.db}, 404)
            st = os.stat(self.db)
            return self.send_json({"db": self.db, "mtime": int(st.st_mtime), "size": st.st_size})
        return super().do_GET()

    def do_POST(self):
        if not self.path.startswith("/api/sql"):
            return self.send_json({"error": "not found"}, 404)
        try:
            req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            return self.send_json(run_query(self.db, req.get("sql", ""), req.get("params") or []))
        except Exception as e:                                        # report SQL errors to the page
            return self.send_json({"error": str(e)}, 400)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--db", default=os.environ.get("GPUMON_DB", os.path.join(os.path.dirname(HERE), "data", "gpumon.sqlite")))
    ap.add_argument("--host", default="127.0.0.1", help="bind address (keep 127.0.0.1 unless you want it on the network)")
    ap.add_argument("--port", type=int, default=8050)
    ap.add_argument("--open", action="store_true", help="open the browser")
    a = ap.parse_args()
    Handler.db = os.path.abspath(os.path.expanduser(a.db))
    if not os.path.exists(Handler.db):
        print("warning: %s does not exist yet - run ./sync.sh" % Handler.db)
    srv = ThreadingHTTPServer((a.host, a.port), Handler)
    url = "http://%s:%d/" % ("localhost" if a.host in ("127.0.0.1", "0.0.0.0") else a.host, a.port)
    print("GPU dashboard: %s   (db: %s)   Ctrl+C to stop" % (url, Handler.db), flush=True)
    if a.open:
        webbrowser.open(url)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
