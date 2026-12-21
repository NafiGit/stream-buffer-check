#!/usr/bin/env python3
"""stream-buffer-check: does your SSE endpoint really stream, or does a proxy hold it back?

  stream_buffer_check.py serve --port 8765
  stream_buffer_check.py check URL [--min-ms 300] [-H "Authorization: Bearer x"]

check exit codes: 0 STREAMING, 2 BUFFERED, 3 INCONCLUSIVE, 1 error.
Standard library only.
"""
import argparse
import http.client
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

TOKENS = [f"tok{i:02d} " for i in range(1, 41)]  # DEMO DATA: placeholder tokens
DELAY = 0.05  # seconds between tokens
HEARTBEAT_EVERY = 10  # tokens between ": heartbeat" comments

# ---------------------------------------------------------------- verdict logic


def classify(arrivals, total_ms, min_ms=300.0):
    """arrivals: ms offsets (from request start) of each body chunk. Returns verdict string.

    STREAMING   >=3 chunks, first one arrives early, and arrivals are spread over the response.
    BUFFERED    everything shows up late, in one chunk (or the first chunk lands at the very end).
    INCONCLUSIVE too short to tell, or a pattern in between (e.g. a proxy flushing in blocks).
    """
    if not arrivals or total_ms < min_ms:
        return "INCONCLUSIVE"
    first, spread = arrivals[0], arrivals[-1] - arrivals[0]
    if len(arrivals) >= 3 and first <= 0.5 * total_ms and spread >= 0.5 * total_ms:
        return "STREAMING"
    if len(arrivals) == 1 or first >= 0.8 * total_ms:
        return "BUFFERED"
    return "INCONCLUSIVE"


def measure(url, headers=None, timeout=30.0):
    """GET url, return (arrival_ms_list, total_ms). Raises on network/HTTP errors."""
    u = urlsplit(url)
    if u.scheme not in ("http", "https") or not u.hostname:
        raise ValueError(f"unsupported URL: {url}")
    cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
    conn = cls(u.hostname, u.port, timeout=timeout)
    hdrs = {"Accept": "text/event-stream", "Cache-Control": "no-cache", "Accept-Encoding": "identity"}
    hdrs.update(headers or {})
    path = (u.path or "/") + (f"?{u.query}" if u.query else "")
    t0 = time.perf_counter()
    try:
        conn.request("GET", path, headers=hdrs)
        resp = conn.getresponse()
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} {resp.reason}")
        arrivals = []
        while True:
            data = resp.read1(65536)  # returns as soon as any bytes are available
            if not data:
                break
            arrivals.append((time.perf_counter() - t0) * 1000)
        return arrivals, (time.perf_counter() - t0) * 1000
    finally:
        conn.close()


def cmd_check(args):
    hdrs = dict(h.split(":", 1) for h in args.header if ":" in h)
    hdrs = {k.strip(): v.strip() for k, v in hdrs.items()}
    try:
        arrivals, total = measure(args.url, hdrs, args.timeout)
    except Exception as e:  # noqa: BLE001 - CLI boundary
        print(f"error: {e}", file=sys.stderr)
        return 1
    verdict = classify(arrivals, total, args.min_ms)
    first = f"{arrivals[0]:.0f}" if arrivals else "n/a"
    print(f"first chunk: {first} ms\ntotal:       {total:.0f} ms\nchunks:      {len(arrivals)}\nverdict:     {verdict}")
    return {"STREAMING": 0, "BUFFERED": 2}.get(verdict, 3)


# ---------------------------------------------------------------- demo server

PAGE = """<!doctype html><meta charset=utf-8><title>stream-buffer-check demo</title>
<style>
body{background:#0e1116;color:#d7dde6;font:16px/1.5 system-ui,sans-serif;max-width:720px;margin:48px auto;padding:0 20px}
h1{font-size:22px;margin:0 0 4px}p.s{color:#8b95a5;margin:0 0 20px}
button{background:#1b2230;color:#d7dde6;border:1px solid #2c3647;border-radius:6px;padding:9px 16px;font:inherit;cursor:pointer;margin-right:8px}
button:hover{border-color:#5b8def}
#out{margin-top:20px;min-height:120px;background:#141922;border:1px solid #232c3b;border-radius:8px;padding:14px;
font:14px/1.6 ui-monospace,monospace;white-space:pre-wrap;word-break:break-word}
#m{margin-top:12px;color:#8b95a5;font:14px ui-monospace,monospace}#m b{color:#7ee0a4}
.note{margin-top:28px;color:#8b95a5;font-size:13px}
</style>
<h1>stream-buffer-check</h1>
<p class=s>Demo: both endpoints send the same 40 placeholder tokens, one per 50 ms.</p>
<button onclick="run('/buffered')">Buffered</button><button onclick="run('/stream')">Streaming</button>
<div id=out>Pick an endpoint.</div><div id=m></div>
<p class=note><code>/buffered</code> is a simulation: the server holds every token and sends them at the end, like a
buffering proxy would. <code>/stream</code> flushes each token as it is produced.</p>
<script>
let gen=0;
async function run(url){
  const id=++gen,out=document.getElementById('out'),m=document.getElementById('m');
  out.textContent='';m.textContent='waiting...';
  const t0=performance.now();let first=null,buf='';
  const r=await fetch(url,{cache:'no-store'}),rd=r.body.getReader(),dec=new TextDecoder();
  while(true){
    const {done,value}=await rd.read();if(done||id!==gen)break;
    buf+=dec.decode(value,{stream:true});
    let i;while((i=buf.indexOf('\\n\\n'))>=0){
      const ev=buf.slice(0,i);buf=buf.slice(i+2);
      if(!ev.startsWith('data: ')||ev==='data: [DONE]')continue;
      if(first===null)first=performance.now()-t0;
      out.textContent+=ev.slice(6);
      m.innerHTML='first token <b>'+first.toFixed(0)+' ms</b>';
    }
  }
  if(id===gen)m.innerHTML='first token <b>'+(first===null?'n/a':first.toFixed(0))+' ms</b> &middot; total <b>'+(performance.now()-t0).toFixed(0)+' ms</b>';
}
const auto=new URLSearchParams(location.search).get('auto');
if(auto==='/stream'||auto==='/buffered')run(auto);
</script>"""


class Handler(BaseHTTPRequestHandler):
    # HTTP/1.0 default: no Content-Length needed, connection closes at end of stream.
    def log_message(self, *a):
        pass

    def _head(self, ctype, **extra):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-cache")
        for k, v in extra.items():
            self.send_header(k.replace("_", "-"), v)
        self.end_headers()

    def do_GET(self):
        path = self.path.split("?")[0]
        try:
            if path == "/":
                body = PAGE.encode()
                self._head("text/html; charset=utf-8", Content_Length=str(len(body)))
                self.wfile.write(body)
            elif path == "/stream":
                self._head("text/event-stream", X_Accel_Buffering="no")
                self.wfile.write(b": heartbeat\n\n")
                for i, t in enumerate(TOKENS, 1):
                    time.sleep(DELAY)
                    self.wfile.write(f"data: {t}\n\n".encode())
                    if i % HEARTBEAT_EVERY == 0:
                        self.wfile.write(b": heartbeat\n\n")
                self.wfile.write(b"data: [DONE]\n\n")
            elif path == "/buffered":
                self._head("text/event-stream", X_Demo="simulated-proxy-buffering")
                held = [": DEMO - simulated proxy buffering, everything sent at the end\n\n"]
                for t in TOKENS:
                    time.sleep(DELAY)  # tokens are produced on schedule but not sent
                    held.append(f"data: {t}\n\n")
                held.append("data: [DONE]\n\n")
                self.wfile.write("".join(held).encode())  # one write
            else:
                self.send_error(404)
        except (BrokenPipeError, ConnectionResetError):
            pass


def make_server(port=0, host="127.0.0.1"):
    return ThreadingHTTPServer((host, port), Handler)


def cmd_serve(args):
    srv = make_server(args.port, args.host)
    print(f"demo server on http://{args.host}:{srv.server_port}/  (/stream, /buffered)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(prog="stream_buffer_check", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("serve", help="run the demo server")
    s.add_argument("--port", type=int, default=8765)
    s.add_argument("--host", default="127.0.0.1")
    s.set_defaults(fn=cmd_serve)
    c = sub.add_parser("check", help="test a URL for buffering")
    c.add_argument("url")
    c.add_argument("--min-ms", type=float, default=300, help="responses shorter than this are INCONCLUSIVE")
    c.add_argument("--timeout", type=float, default=30)
    c.add_argument("-H", "--header", action="append", default=[], help='extra header, "Name: value"')
    c.set_defaults(fn=cmd_check)
    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
