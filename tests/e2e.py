"""Live HTTP tests. No third-party Python packages or external services."""
import contextlib
import http.client
import json
import os
import socket
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

events = []

class Dummy(BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        name = self.server.name
        events.append((name, self.path, self.headers, body))
        if self.path == "/slow" and name == "B":
            time.sleep(1)
        self.send_response(302 if self.path == "/redirect" else 200)
        self.send_header("Location", "/elsewhere")
        self.send_header("Connection", "X-Remove")
        self.send_header("X-Remove", "bad")
        self.send_header("Set-Cookie", "a=1")
        self.send_header("Set-Cookie", "b=2")
        self.end_headers()
        try:
            self.wfile.write(name.encode() + body)
        except BrokenPipeError:
            pass

    do_POST = do_GET

    def log_message(self, *args):
        pass


def dummy(name):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Dummy)
    server.name = name
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}"


a, b, collector = map(dummy, ("A", "B", "collector"))


def eventually(check):
    for _ in range(200):
        if check():
            return
        time.sleep(.01)
    raise AssertionError(str(events))


@contextlib.contextmanager
def proxy(policy=None, routes=None, **extra):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = dict(PATH=os.environ["PATH"], SERVICE_A=a, SERVICE_B=b,
               LISTEN=f"127.0.0.1:{port}", DEFAULT_POLICY=json.dumps(policy or {}),
               ROUTES=json.dumps(routes or []))
    env.update(extra)
    proc = subprocess.Popen([os.path.join(os.getenv("CARGO_TARGET_DIR","target"), "debug", "switchyard-proxy")], env=env)
    def ready():
        assert proc.poll() is None
        with socket.socket() as s:
            return s.connect_ex(("127.0.0.1", port)) == 0
    def request(path="/", method="GET", body=b""):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        conn.request(method, path, body, {"Connection":"X-Hop", "X-Hop":"bad",
                                         "Authorization":"secret", "X-Switchyard-Shadow":"fake"})
        res = conn.getresponse()
        data = res.read()
        conn.close()
        return res.status, data, res.headers
    try:
        eventually(ready)
        events.clear()
        yield request
    finally:
        proc.terminate()
        proc.wait(timeout=5)


with proxy() as call:
    code, body, h = call("/items?a=%2F&a=2", "POST", b"\x00data")
    assert (code, body) == (200, b"A\x00data")
    assert len(h.get_all("Set-Cookie")) == 2 and "X-Remove" not in h
    name, path, headers, data = events[0]
    assert path == "/items?a=%2F&a=2" and headers["Authorization"] == "secret"
    assert "X-Hop" not in headers and "X-Switchyard-Shadow" not in headers
    assert call("/redirect")[0] == 302
print("PASS forwarding, bytes, query, repeated headers, redirect, hop headers")

with proxy({"b_percent":100, "shadow":True}, [
    {"path":"/a", "prefix":True,"policy":{}},
    {"path":"/sample","policy":{"b_percent":50}}
]) as call:
    assert call("/b")[1] == b"B"
    eventually(lambda: len(events) == 2)
    assert any(e[0]=="A" and e[2]["X-Switchyard-Shadow"]=="1" for e in events)
    assert call("/a/1")[1] == b"A"
    assert call("/write","POST")[1] == b"B"
    assert {call("/sample")[1] for _ in range(60)} == {b"A", b"B"}
    assert len(events) == 64
print("PASS B to A shadow, path override, write guard, path canary")

with proxy({"shadow":True}, SHADOW_WRITES="true", MAX_SHADOWS="1") as call:
    start = time.monotonic()
    assert call("/slow","POST",b"x")[1] == b"Ax"
    assert time.monotonic() - start < .7
    eventually(lambda: len(events)==2)
    assert call("/fast")[1] == b"A"
    time.sleep(.1)
    assert len(events)==3 and all(e[3]==b"x" for e in events[:2])
print("PASS write opt-in, slow shadow isolation and capacity")

with proxy({"b_percent":50}) as call:
    assert {call()[1] for _ in range(60)} == {b"A", b"B"}
with proxy({"b_percent":100}, TIMEOUT_MS="100", MAX_BODY_BYTES="2") as call:
    assert call("/slow")[0] == 504
    assert call("/", "POST", b"123")[0] == 413
with proxy(SERVICE_A="http://127.0.0.1:1") as call:
    assert call()[0] == 502
with proxy() as call:
    assert call()[1] == b"A" and len(events)==1
print("PASS global canary, timeout, size limit, upstream failure and restart reset")
