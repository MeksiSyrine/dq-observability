# scripts/webhook_listener.py — dev tool, not product code
import http.server, json, sys

class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        self.send_response(200); self.end_headers(); self.wfile.write(b'ok')
        try:
            print('---', self.path, '---')
            print(json.loads(body).get('text', '')[:400])
        except Exception:
            print(body[:400])
        sys.stdout.flush()
    def log_message(self, *a): pass

http.server.HTTPServer(('0.0.0.0', 9000), H).serve_forever()