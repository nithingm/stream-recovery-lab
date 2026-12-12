"""Expose only aggregate lab metrics to the internal Prometheus network."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import psycopg

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            return self.send_error(404)
        try:
            with psycopg.connect("postgresql://demo:demo@db/lab", connect_timeout=2) as db:
                rows = db.execute("""
                    select entries, total_cents,
                      (select count(*) from delivery where not applied),
                      (select count(*) from delivery where state_seen),
                      (select coalesce(extract(epoch from clock_timestamp()-max(posted_at)),0) from ledger)
                    from settlement""").fetchone()
        except psycopg.Error:
            return self.send_error(503)
        keys = ["payments", "cents", "suppressed", "state_hits", "idle_seconds"]
        text = "".join(f"lab_{k} {v}\n" for k,v in zip(keys, rows))
        self.send_response(200)
        self.send_header("Content-Type","text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(text.encode())

ThreadingHTTPServer(("0.0.0.0", 9101), Handler).serve_forever()
