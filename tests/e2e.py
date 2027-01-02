"""Live HTTP tests. No third-party Python packages or external services."""
import contextlib
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import select
import socket
import tempfile
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

events = []
# (server, path) -> (status, extra headers, body) for comparison tests
replies = {}

class Dummy(BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        name = self.server.name
        events.append((name, self.path, self.headers, body))
        if (name, self.path.split("?")[0]) in replies:
            status, headers, data = replies[name, self.path.split("?")[0]]
            self.send_response(status)
            for header in {"Content-Length": str(len(data)), **headers}.items():
                self.send_header(*header)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
            return
        if name == "collector" and self.path == "/hold":
            assert release_export.wait(5)
        if name=="A" and self.path=="/checkout":
            conn=http.client.HTTPConnection(dependency,timeout=3)
            conn.request("POST","/tax",body,{"X-Request-ID":self.headers["X-Request-ID"]})
            response=conn.getresponse()
            body=response.read()
            conn.close()
        if name == "B" and self.path in ("/stall-headers", "/stall-body"):
            if self.path == "/stall-body":
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"x")
            self.connection.settimeout(4)
            if self.connection.recv(1) == b"":
                shadow_closed.set()
            return
        if self.path == "/slow" and name == "B":
            time.sleep(1)
        if self.path == "/chunked-stream":
            self.protocol_version = "HTTP/1.1"
        self.send_response(503 if self.path == "/fail" else 302 if self.path == "/redirect" else 200)
        self.send_header("Location", "/elsewhere")
        self.send_header("Connection", "X-Remove")
        self.send_header("X-Remove", "bad")
        self.send_header("Set-Cookie", "a=1")
        self.send_header("Set-Cookie", "b=2")
        if self.path in ("/chunked-stream", "/fixed", "/empty"):
            self.send_header("Content-Type", "application/octet-stream")
        if self.path == "/chunked-stream":
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.wfile.write(b"1\r\nA\r\n")
            assert cross_limit.wait(5)
            self.wfile.write(b"1\r\nB\r\n")
            assert finish_stream.wait(5)
            self.wfile.write(b"1\r\nC\r\n0\r\n\r\n")
            return
        if self.path == "/fixed-stream":
            self.send_header("Content-Length", "2")
        if self.path == "/truncated":
            self.send_header("Content-Length", "10")
        if self.path == "/fixed":
            self.send_header("Content-Length", str(len(name.encode()) + len(body)))
        if self.path == "/empty":
            self.send_header("Content-Length", "0")
        self.end_headers()
        if self.command == "HEAD" or self.path == "/empty":
            return
        if self.path in ("/stream", "/fixed-stream"):
            self.wfile.write(b"A")
            assert finish_stream.wait(5)
            self.wfile.write(b"B")
            return
        try:
            self.wfile.write(name.encode() + body)
        except BrokenPipeError:
            pass

    do_POST = do_GET
    do_HEAD = do_GET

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
def proxy(policy=None, routes=None, stdout=None, stderr=None, release_on_terminate=None, **extra):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = dict(PATH=os.environ["PATH"], SERVICE_A=a, SERVICE_B=b,
               LISTEN=f"127.0.0.1:{port}", DEFAULT_POLICY=json.dumps(policy or {}),
               ROUTES=json.dumps(routes or []))
    env.update(extra)
    proc = subprocess.Popen([os.path.join(os.getenv("CARGO_TARGET_DIR","target"), "debug", "switchyard-proxy")], env=env, stdout=stdout, stderr=stderr)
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
        request.address=f"127.0.0.1:{port}"
        request.terminate = proc.terminate
        yield request
    finally:
        proc.terminate()
        if release_on_terminate is not None:
            release_on_terminate.set()
        try:
            assert proc.wait(timeout=5) == 0
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise


with proxy() as call:
    code, body, h = call("/items?a=%2F&a=2", "POST", b"\x00data")
    assert (code, body) == (200, b"A\x00data")
    assert len(h.get_all("Set-Cookie")) == 2 and "X-Remove" not in h
    name, path, headers, data = events[0]
    assert path == "/items?a=%2F&a=2" and headers["Authorization"] == "secret"
    assert "X-Hop" not in headers and "X-Switchyard-Shadow" not in headers
    assert call("/redirect")[0] == 302
print("PASS forwarding, bytes, query, repeated headers, redirect, hop headers")

def probe(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    conn.request("GET", path)
    status = conn.getresponse().status
    conn.close()
    return status

with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    health_port = sock.getsockname()[1]
with proxy({"b_percent": 100}, HEALTH_LISTEN=f"127.0.0.1:{health_port}",
           SERVICE_A="http://127.0.0.1:1") as call:
    eventually(lambda: socket.socket().connect_ex(("127.0.0.1", health_port)) == 0)
    assert [probe(health_port, p) for p in ("/livez", "/readyz", "/other")] == [200, 200, 404]
    # Probes never reach an upstream, and the proxy port still forwards these paths.
    assert events == []
    assert call("/readyz")[:2] == (200, b"B")
    with ThreadPoolExecutor(1) as pool:
        slow = pool.submit(call, "/slow")
        eventually(lambda: any(p == "/slow" for _, p, *_ in events))
        call.terminate()
        eventually(lambda: probe(health_port, "/readyz") == 503)
        assert probe(health_port, "/livez") == 200
        assert slow.result()[:2] == (200, b"B")
print("PASS health endpoints, upstream outage and readiness during shutdown")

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

for path, status in [("/stall-headers", 504), ("/stall-body", 200)]:
    shadow_closed = threading.Event()
    with proxy({"shadow":True}, MAX_SHADOWS="1", SHADOW_TIMEOUT_MS="250",
               TIMEOUT_MS="5000", FLUENT_BIT_URL=collector+"/logs") as call:
        assert call(path)[:2] == (200, b"A")
        assert shadow_closed.wait(2)
        eventually(lambda: sum(p == "/logs" for _, p, _, _ in events) == 2)
        logs = [json.loads(data) for _, p, _, data in events if p == "/logs"]
        assert [log["status"] for log in logs if log["shadow"]] == [status]
        assert call("/probe")[:2] == (200, b"A")
        eventually(lambda: any(n == "B" and p == "/probe" for n, p, _, _ in events))

with proxy({"b_percent":100, "shadow":True}, SHADOW_TIMEOUT_MS="250", TIMEOUT_MS="5000") as call:
    assert call("/slow", body=b"payload")[:2] == (200, b"Bpayload")
print("PASS shadow deadline covers headers and body, preserves observations and primary deadline")

shadow_closed = threading.Event()
with proxy({"shadow": True}, EXPORT_DRAIN_MS="3000") as call:
    assert call("/stall-headers")[:2] == (200, b"A")
    eventually(lambda: any(n == "B" for n, *_ in events))
    start = time.monotonic()
assert time.monotonic() - start < 1.5
assert shadow_closed.wait(2)
print("PASS idle export drain does not wait for a detached shadow")

with proxy({"b_percent":50}) as call:
    assert {call()[1] for _ in range(60)} == {b"A", b"B"}
with proxy({"b_percent":100}, TIMEOUT_MS="100", MAX_BODY_BYTES="2") as call:
    assert call("/slow")[0] == 504
    assert call("/", "POST", b"123")[0] == 413
with proxy(MAX_BODY_BYTES="2", MAX_REQUESTS="1", UPLOAD_TIMEOUT_MS="1000") as call:
    conn = http.client.HTTPConnection(call.address, timeout=3)
    try:
        # Keep the upload open without sending the remaining bytes.
        conn.request("POST", "/", b"x", {"Content-Length": "3"})
        assert conn.getresponse().status == 413
        assert call("/", "POST", b"12")[:2] == (200, b"A12")
    finally:
        conn.close()
    assert call("/", "POST", iter([b"12", b"3"]))[0] == 413
    assert [event[3] for event in events] == [b"12"]
    assert call("/", "POST", iter([b"1", b"2"]))[:2] == (200, b"A12")
print("PASS early rejection, exact limit and chunked overflow")

with proxy(MAX_REQUESTS="1", UPLOAD_TIMEOUT_MS="200") as call:
    conn = http.client.HTTPConnection(call.address, timeout=3)
    try:
        conn.request("POST", "/", b"x", {"Content-Length": "2"})
        assert conn.getresponse().status == 408
        assert not events
        assert call()[0] == 200
    finally:
        conn.close()
with proxy(TIMEOUT_MS="200") as call:
    conn = http.client.HTTPConnection(call.address, timeout=3)
    try:
        conn.request("POST", "/", b"x", {"Content-Length": "2"})
        time.sleep(.4)
        conn.send(b"y")
        assert conn.getresponse().read() == b"Axy"
    finally:
        conn.close()
print("PASS upload deadline releases capacity and defaults to unlimited")

with proxy(SERVICE_A="http://127.0.0.1:1") as call:
    assert call()[0] == 502
with proxy() as call:
    assert call()[1] == b"A" and len(events)==1
print("PASS global canary, timeout, size limit, upstream failure and restart reset")

import base64

with proxy(routes=[{"path":"/fixture","policy":{"capture":True,"shadow":True}}],
           OTEL_EXPORTER_OTLP_ENDPOINT=collector, FLUENT_BIT_URL=collector+"/logs",
           CAPTURE_URL=collector+"/fixtures") as call:
    assert call("/fixture?q=one",body=b"\xff")[1]==b"A\xff"
    eventually(lambda: len(events)>=7)
    exports=[(p, json.loads(body)) for name,p,_,body in events if name=="collector"]
    logs=[e for p,e in exports if p=="/logs"]
    assert {e["upstream"] for e in logs}=={"A","B"}
    assert {e["shadow"] for e in logs}=={True,False}
    assert "secret" not in str(exports) and "q=one" not in str(logs)
    metrics=[e for p,e in exports if p=="/v1/metrics"]
    assert len(metrics)==2
    for m in metrics:
        metric=m["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]
        hist=metric["histogram"]
        assert hist["aggregationTemporality"]==1 and metric["unit"]=="ms"
        labels={a["key"] for a in hist["dataPoints"][0]["attributes"]}
        assert labels=={"route","hop","upstream","shadow","status"}
        if os.path.exists("grafana/migration.json"):
            with open("grafana/migration.json") as f:
                panels=json.load(f)["panels"]
            assert len(panels)==6
            prefix=metric["name"].replace(".","_")+"_milliseconds_"
            for panel in panels:
                expr=panel["targets"][0]["expr"]
                assert prefix+"count" in expr and "${hop:regex}" in expr and "${route:regex}" in expr
        assert hist["dataPoints"][0]["count"]=="1"
    fixture,=[e for p,e in exports if p=="/fixtures"]
    assert fixture["target"]=="/fixture?q=one"
    assert base64.b64decode(fixture["request_base64"])==b"\xff"
    assert base64.b64decode(fixture["response_base64"])==b"A\xff"
    assert call(fixture["target"],fixture["method"],base64.b64decode(fixture["request_base64"]))[1]==b"A\xff"
    eventually(lambda: len(events)==14)
with proxy(CAPTURE_URL=collector+"/fixtures") as call:
    assert call("/fixture")[1]==b"A"
    time.sleep(.1)
    assert len(events)==1
print("PASS OTLP JSON, Fluent Bit HTTP, scoped capture, fixture replay and capture reset")

with proxy({"capture":True}, CAPTURE_URL=collector+"/fixtures", MAX_BODY_BYTES="2") as call:
    assert call("/large", "POST", b"xx")[1] == b"Axx"
    assert call("/small")[1] == b"A"
    eventually(lambda: len(events)>=3)
    time.sleep(.1)
    records=[json.loads(e[3]) for e in events if e[0]=="collector"]
    assert [r["target"] for r in records]==["/small"]
with proxy({"capture":True}, CAPTURE_URL="http://127.0.0.1:1") as call:
    assert call()[1]==b"A"
print("PASS global capture, oversize skip and collector outage isolation")

failures = {"capture":True,"access":{"failures_only":True},"recording":{"failures_only":True}}
with proxy(failures, [{"path":"/mute","policy":{"capture":True,"access":{"percent":0},"recording":{"percent":0}}}],
           CAPTURE_URL=collector+"/records", FLUENT_BIT_URL=collector+"/logs",
           LOG_FIELDS='{"status":"code"}', CAPTURE_FIELDS='{"status":"rc","response_base64":"out"}',
           OTEL_EXPORTER_OTLP_ENDPOINT=collector) as call:
    assert call("/")[0]==200 and call("/mute")[0]==200 and call("/fail")[0]==503
    eventually(lambda: len(events)>=8)
    time.sleep(.1)
    assert [json.loads(e[3]) for e in events if e[1]=="/logs"]==[{"code":503}]
    assert [json.loads(e[3]) for e in events if e[1]=="/records"]==[{"rc":503,"out":"QQ=="}]
    assert len([e for e in events if e[1]=="/v1/metrics"])==3
with proxy(failures, SERVICE_A="http://127.0.0.1:1", CAPTURE_URL=collector+"/records") as call:
    assert call("/", "POST", b"\x00lost")[0] == 502
    eventually(lambda: len(events)==1)
    record = json.loads(events[0][3])
    assert record["status"] == 502 and record["response_base64"] == ""
    assert base64.b64decode(record["request_base64"]) == b"\x00lost"
print("PASS failure filters, mute, field aliases, unsampled metrics and connection failure")

with proxy({"capture":True}, SERVICE_A=b, TRUST_REQUEST_ID="true", PROXY_NAME="tax",
           CAPTURE_URL=collector+"/records") as inner:
    dependency=inner.address
    with proxy({"capture":True}, CAPTURE_URL=collector+"/records") as edge:
        assert edge("/checkout","POST",b"42")[1]==b"AB42"
        eventually(lambda: len(events)==4)
        pair={r["hop"]:r for n,p,h,d in events if n=="collector" for r in [json.loads(d)]}
        assert pair["tax"]["request_id"]==pair["edge"]["request_id"]
        assert len(pair["edge"]["request_id"])==32
        assert pair["tax"]["target"]=="/tax" and pair["edge"]["target"]=="/checkout"
        assert base64.b64decode(pair["tax"]["response_base64"])==b"B42"
        assert base64.b64decode(pair["edge"]["response_base64"])==b"AB42"
print("PASS edge -> A -> dependency proxy -> B paired replay fixtures")

def recordings():
    return [json.loads(e[3]) for e in events if e[0] == "collector"]


with proxy({"shadow":True}, SHADOW_WRITES="true", RELEASE_UPLOAD_BUFFERS="true") as call:
    payload = bytes(range(256))
    assert call("/upload", "POST", payload)[1] == b"A" + payload
    eventually(lambda: len(events) == 2)
    assert sorted(e[0] for e in events) == ["A", "B"]
    for _, _, headers, body in events:
        assert body == payload and headers["Content-Length"] == "256"
        assert "Transfer-Encoding" not in headers
print("PASS one-shot binary upload to primary and shadow")

for release in ("false", "true"):
    for fields, expected in [
        ({"status":"rc"}, {"rc":200}),
        ({"request_base64":"in"}, {"in":"AA=="}),
        ({"response_base64":"out"}, {"out":"QQA="}),
    ]:
        with proxy({"capture":True}, CAPTURE_URL=collector+"/records",
                   RELEASE_UPLOAD_BUFFERS=release, CAPTURE_FIELDS=json.dumps(fields), MAX_BODY_BYTES="2") as call:
            assert call("/large", "POST", b"xx")[1] == b"Axx"
            assert call("/exact", "POST", b"\x00")[1] == b"A\x00"
            eventually(lambda: recordings() == [expected])
        with proxy(failures, SERVICE_A="http://127.0.0.1:1", CAPTURE_URL=collector+"/records",
                   RELEASE_UPLOAD_BUFFERS=release, CAPTURE_FIELDS=json.dumps(fields)) as call:
            assert call("/", "POST", b"\x00")[0] == 502
            error = {"rc": 502, "in": "AA==", "out": ""}
            eventually(lambda: recordings() == [{key: error[key] for key in expected}])
print("PASS metadata and one-sided capture aliases at the response limit and on gateway errors")

large_body = bytes(range(256)) * 4096
release_export = threading.Event()
with tempfile.TemporaryFile() as errors, proxy(
    {"capture":True}, CAPTURE_URL=collector+"/hold", MAX_EXPORTS="1",
    OFFLOAD_LARGE_CAPTURES="true", TOKIO_WORKER_THREADS="1", stderr=errors, MAX_BODY_BYTES=str(len(large_body)+1),
) as call:
    try:
        assert call("/fixed", "POST", large_body)[:2] == (200, b"A"+large_body)
        eventually(lambda: any(e[0] == "collector" for e in events))
        # The first delivery still owns the only slot while awaiting headers.
        assert call("/busy")[:2] == (200, b"A")
        errors.seek(0)
        diagnostics = errors.read()
        assert diagnostics == b"export capacity exhausted\n", diagnostics
    finally:
        release_export.set()
    record, = recordings()
    assert record["target"] == "/fixed" and record["method"] == "POST"
    assert base64.b64decode(record["request_base64"]) == large_body
    assert base64.b64decode(record["response_base64"]) == b"A"+large_body
large_body = large_body * 2
with proxy({"capture":True}, SERVICE_A="http://127.0.0.1:1",
           OFFLOAD_LARGE_CAPTURES="true", CAPTURE_URL=collector+"/records", TOKIO_WORKER_THREADS="1", MAX_BODY_BYTES=str(len(large_body)),
           CAPTURE_FIELDS='{"status":"rc","request_base64":"in","response_base64":"out"}') as call:
    assert call("/failure", "POST", large_body)[0] == 502
    eventually(lambda: any(e[0] == "collector" for e in events))
    assert recordings() == [{"rc":502, "in":base64.b64encode(large_body).decode(), "out":""}]
print("PASS large full captures, saturated delivery and aliased gateway failure")

finish_stream = threading.Event()
with proxy({"capture":True}, CAPTURE_URL=collector+"/records",
           CAPTURE_FIELDS='{"target":"path"}', MAX_CAPTURES="1") as call:
    try:
        call("/truncated")
        raise AssertionError("expected an incomplete response")
    except (http.client.IncompleteRead, http.client.RemoteDisconnected):
        pass
    conn = http.client.HTTPConnection(call.address, timeout=3)
    conn.request("GET", "/stream")
    res = conn.getresponse()
    try:
        assert res.read(1) == b"A"
        assert call("/busy")[1] == b"A"
        assert not recordings()
    finally:
        finish_stream.set()
    assert res.read() == b"B"
    conn.close()
    eventually(lambda: recordings() == [{"path":"/stream"}])
print("PASS metadata capture waits for EOF, holds capacity and skips broken streams")

for path in ("/fixed-stream", "/chunked-stream"):
    finish_stream = threading.Event()
    cross_limit = threading.Event()
    with proxy({"capture":True}, CAPTURE_URL=collector+"/records", MAX_BODY_BYTES="1",
               CAPTURE_FIELDS='{"target":"path"}', MAX_CAPTURES="1") as call:
        conn = http.client.HTTPConnection(call.address, timeout=3)
        conn.request("GET", path)
        res = conn.getresponse()
        try:
            assert res.read(1) == b"A"
            if path == "/chunked-stream":
                assert call("/busy")[1] == b"A"
                cross_limit.set()
                assert res.read(1) == b"B"
            assert call("/eligible")[1] == b"A"
            eventually(lambda: recordings() == [{"path":"/eligible"}])
        finally:
            cross_limit.set()
            finish_stream.set()
        assert res.read() == (b"C" if path == "/chunked-stream" else b"B")
        conn.close()
        assert recordings() == [{"path":"/eligible"}]
print("PASS oversized streams free capture capacity before EOF")

with proxy({"capture":True}, CAPTURE_URL=collector+"/records", MAX_BODY_BYTES="3") as call:
    cross_limit = threading.Event()
    finish_stream = threading.Event()
    cross_limit.set()
    finish_stream.set()
    status, body, headers = call("/chunked-stream")
    assert (status, body) == (200, b"ABC")
    assert headers.get_all("Set-Cookie") == ["a=1", "b=2"]
    assert headers["Content-Type"] == "application/octet-stream"
    eventually(lambda: len(recordings()) == 1)
    record, = recordings()
    assert record["response_type"] == headers["Content-Type"]
    assert record["response_base64"] == "QUJD"
print("PASS chunked capture preserves headers and records at the exact limit")

with proxy({"capture":True}, CAPTURE_URL=collector+"/records") as call:
    assert call("/fixed", "POST", b"\x00")[1] == b"A\x00"
    assert call("/empty")[1] == b""
    assert call("/fixed", "HEAD")[1] == b""
    eventually(lambda: len(recordings()) >= 3)
    assert all(r["response_type"] == "application/octet-stream" for r in recordings())
    assert sorted((r["method"], r["target"], r["response_base64"]) for r in recordings()) == [
        ("GET", "/empty", ""), ("HEAD", "/fixed", ""), ("POST", "/fixed", "QQA=")
    ]
print("PASS fixed-length capture including zero bytes and HEAD")

with proxy({"capture": True}, CAPTURE_URL=collector + "/records", TRUST_REQUEST_ID="true") as call:
    conn = http.client.HTTPConnection(call.address, timeout=5)
    extra = "x" * 60000
    conn.request("POST", "/fixed", b"\x00", {
        "X-Request-ID": "replay-42", "Content-Type": "application/custom", "X-Big": extra,
    })
    assert conn.getresponse().read() == b"A\x00"
    conn.close()
    eventually(lambda: len(recordings()) == 1)
    assert next(e[2] for e in events if e[0] == "A")["X-Big"] == extra
    record, = recordings()
    assert record["request_id"] == "replay-42"
    assert record["request_type"] == "application/custom"
    assert record["request_base64"] == "AA==" and record["response_base64"] == "QQA="
print("PASS large request headers forwarded while replay preserves ID, content type and bytes")

def fill_pipe(wr):
    os.set_blocking(wr, False)
    size = 0
    try:
        while True:
            size += os.write(wr, b"x" * 4096)
    except BlockingIOError:
        os.set_blocking(wr, True)
    return size


rd, wr = os.pipe()
with os.fdopen(rd, "rb") as reader, os.fdopen(wr, "wb") as writer:
    size = fill_pipe(wr)
    with proxy(stdout=writer, TOKIO_WORKER_THREADS="1") as call, ThreadPoolExecutor(1) as pool:
        response = pool.submit(call)
        try:
            eventually(lambda: len(events) == 1)
            time.sleep(.1)
            assert not response.done()
        finally:
            assert reader.read(size) == b"x" * size
        assert response.result()[:2] == (200, b"A")
    writer.close()
    assert json.loads(reader.read())["status"] == 200
print("PASS default stdout backpressure and delivery")

# Keep the reader idle through shutdown, even after queue saturation.
rd, wr = os.pipe()
with os.fdopen(rd, "rb") as reader, os.fdopen(wr, "wb") as writer:
    size = fill_pipe(wr)
    with proxy(stdout=writer, TOKIO_WORKER_THREADS="1", ASYNC_STDOUT="true") as call:
        for _ in range(260):
            assert call()[:2] == (200, b"A")
    assert reader.read(size) == b"x" * size
    reader.close()
    with proxy(stdout=writer, TOKIO_WORKER_THREADS="1", ASYNC_STDOUT="true") as call:
        assert call()[:2] == (200, b"A")
        assert call("/fail")[:2] == (503, b"A")
print("PASS blocked and closed stdout, queue saturation and bounded shutdown")

rd, wr = os.pipe()
with os.fdopen(rd, "rb") as reader, os.fdopen(wr, "wb") as writer:
    with proxy(stdout=writer, ASYNC_STDOUT="true", LOG_FIELDS='{"status":"code"}') as call:
        assert call()[0] == 200
        assert call("/fail")[0] == 503
    writer.close()
    assert [json.loads(line) for line in reader] == [{"code":200}, {"code":503}]
print("PASS ordered stdout delivery on shutdown")


class AckCollector(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def do_POST(self):
        event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        acknowledgements.append((self.client_address, event["status"]))
        chunked = self.path == "/chunked"
        self.send_response(200)
        if chunked:
            self.send_header("Transfer-Encoding", "Chunked")
        else:
            self.send_header("Content-Length", "2")
        self.end_headers()
        if len(acknowledgements) == 2:
            # Leave this body unfinished while another delivery needs the slot.
            stalled.set()
            self.connection.settimeout(2)
            if self.rfile.read(1) == b"":
                closed.set()
            self.close_connection = True
            return
        time.sleep(.005)
        self.wfile.write(b"1\r\n{\r\n1\r\n}\r\n0\r\n\r\n" if chunked else b"{}")
        sent.set()


for framing in ("length", "chunked"):
    acknowledgements = []
    sent, stalled, closed = (threading.Event() for _ in range(3))
    with ThreadingHTTPServer(("127.0.0.1", 0), AckCollector) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/{framing}"
        with proxy(FLUENT_BIT_URL=url, MAX_EXPORTS="1") as call:
            assert call()[:2] == (200, b"A")
            assert sent.wait(2)
            time.sleep(.03)  # Let the client return the connection to its pool.
            assert call("/fail")[:2] == (503, b"A")
            assert stalled.wait(2)
            assert acknowledgements[0][0] == acknowledgements[1][0]
            time.sleep(.01)  # Allow the exporter to receive the headers.
            sent.clear()
            assert call()[:2] == (200, b"A")
            assert sent.wait(2) and closed.wait(2)
            assert [status for _, status in acknowledgements] == [200, 503, 200]
        server.shutdown()
print("PASS exporter reuses delayed acknowledgements and yields stalled reads")

# An unfinished reply must be abandoned even without a competing delivery.
class UnfinishedAck(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        item = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        received.append(item["status"])
        self.connection.settimeout(2)
        self.wfile.write(b"HTTP/1.1 200 OK\r\n" + replies[self.path])
        self.close_connection = True
        try:
            assert self.rfile.read(1) == b""
        except ConnectionResetError:
            pass
        abandoned.set()

    def log_message(self, *args):
        pass


chunk_header = b"Transfer-Encoding: chunked\r\n\r\n"
replies = {
    "/close": b"\r\n",
    "/large": b"Content-Length: 4097\r\n\r\n",
    "/stalled": chunk_header + b"1\r\nx\r\n",
    "/invalid": chunk_header + b"z\r\n",
    "/huge": chunk_header + b"10000000\r\n" + b"x" * 8192,
    "/limit": chunk_header + (b"800\r\n" + b"x" * 2048 + b"\r\n") * 2,
}
with ThreadingHTTPServer(("127.0.0.1", 0), UnfinishedAck) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for path in replies:
        abandoned = threading.Event()
        received = []
        url = f"http://127.0.0.1:{server.server_port}{path}"
        with tempfile.TemporaryFile() as err, proxy(FLUENT_BIT_URL=url, MAX_EXPORTS="1", stderr=err) as call:
            assert call()[:2] == (200, b"A")
            assert abandoned.wait(1), path
            assert received == [200]
            err.seek(0)
            assert err.read() == b""
    server.shutdown()
print("PASS exporter abandons unfinished collector replies")

# On one worker, the log takes the only slot before the metric tries to post.
exports = dict(TOKIO_WORKER_THREADS="1", MAX_EXPORTS="1",
               FLUENT_BIT_URL=collector+"/fail", OTEL_EXPORTER_OTLP_ENDPOINT=collector)
for mode in ({}, {"ASYNC_STDOUT":"true"}):
    rd, wr = os.pipe()
    with os.fdopen(rd, "rb", buffering=0) as reader, os.fdopen(wr, "wb") as writer:
        with proxy(stderr=writer, **exports, **mode) as call:
            assert call()[:2] == (200, b"A")
            for line in (b"export capacity exhausted\n", b"export failed\n"):
                assert select.select([reader], [], [], 3)[0]
                assert reader.readline() == line
        writer.close()
        assert reader.read() == b""
print("PASS synchronous and async exporter diagnostics")

rd, wr = os.pipe()
with os.fdopen(rd, "rb") as reader, os.fdopen(wr, "wb") as writer:
    size = fill_pipe(wr)
    with tempfile.TemporaryFile() as logs:
        with proxy(stdout=logs, stderr=writer, ASYNC_STDOUT="true", **exports) as call:
            for _ in range(260):
                assert call()[:2] == (200, b"A")
        logs.seek(0)
        assert [json.loads(line)["status"] for line in logs] == [200] * 260
    assert reader.read(size) == b"x" * size
    reader.close()
    with proxy(stderr=writer, ASYNC_STDOUT="true", **exports) as call:
        assert call()[:2] == (200, b"A")
        assert call("/fail")[:2] == (503, b"A")
print("PASS full and closed stderr, independent stdout and bounded shutdown")


class MetricHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        server = self.server
        with server.lock:
            server.received.append((self.path, body))
            hold = server.hold
            release = server.release
            delay = server.delay
            status = server.status
            server.active += 1
            server.peak = max(server.peak, server.active)
        try:
            if hold:
                assert release.wait(5)
            if delay:
                time.sleep(delay)
            if status is None:
                return  # Disconnect without sending headers.
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            with server.lock:
                server.active -= 1
                server.completed += 1
                server.lock.notify_all()

    def log_message(self, *args):
        pass


class MetricServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def reset(self, hold=False, delay=0.0, status=200):
        with self.lock:
            # Even a timed-out POST can still be finishing in the collector.
            assert self.lock.wait_for(lambda: self.active == 0, timeout=5)
            self.received.clear()
            self.active = 0
            self.peak = 0
            self.completed = 0
            self.hold = hold
            self.release = threading.Event()
            self.delay = delay
            self.status = status
            return self.release


metric_server = MetricServer(("127.0.0.1", 0), MetricHandler)
metric_server.lock = threading.Condition()
metric_server.active = 0
metric_server.received = []
threading.Thread(target=metric_server.serve_forever, daemon=True).start()
metric_url = f"http://127.0.0.1:{metric_server.server_port}"


def diagnostic_bytes(file):
    return os.pread(file.fileno(), 65536, 0)


def check_recovery(call, errors, prior):
    # The server finishing a response does not imply the proxy read it.
    # Retry only after an explicit rejection, never with a probe outstanding.
    eventually(lambda: metric_server.completed == prior)
    deadline = time.monotonic() + 2
    attempts = 0
    while time.monotonic() < deadline:
        attempts += 1
        before = diagnostic_bytes(errors)
        assert call("/recovered", "POST", b"y")[:2] == (200, b"Ay")
        eventually(lambda: metric_server.completed == prior + 1 or diagnostic_bytes(errors) != before)
        if metric_server.completed == prior + 1:
            return attempts
        assert diagnostic_bytes(errors) == before + b"export capacity exhausted\n"
        time.sleep(.01)
    raise AssertionError("export permit did not recover")


# Terminate while the collector still owes a response. A late failure must
# reach the async writer, and a stuck collector must respect the drain budget.
for mode in ("false", "true"):
    metric_server.reset(delay=.25, status=503)
    with tempfile.TemporaryFile() as errors:
        with proxy({"capture": True}, CAPTURE_URL=metric_url, EXPORT_DRAIN_MS="2000",
                   ASYNC_STDOUT=mode, stderr=errors) as call:
            assert call("/last")[:2] == (200, b"A")
        assert diagnostic_bytes(errors) == b"export failed\n"
        record = json.loads(metric_server.received[0][1])
        assert record["target"] == "/last" and record["response_base64"] == "QQ=="

release = metric_server.reset(hold=True)
try:
    with proxy(FLUENT_BIT_URL=metric_url, MAX_LOG_EXPORTS="1", EXPORT_DRAIN_MS="150") as call:
        assert call()[:2] == (200, b"A")
        eventually(lambda: metric_server.active == 1)
        start = time.monotonic()
    assert .12 <= time.monotonic() - start < 1.5
finally:
    release.set()
eventually(lambda: metric_server.completed == 1)
print("PASS shutdown waits for capture diagnostics and bounds stalled HTTP exports")

# Hold only Fluent Bit. Each accepted HTTP log must leave both other sinks
# and the independent stdout writer usable, even with both sublimits set.
release = metric_server.reset(hold=True)
with tempfile.TemporaryFile() as logs, tempfile.TemporaryFile() as errors:
    with proxy(
        {"capture": True}, FLUENT_BIT_URL=metric_url + "/logs",
        OTEL_EXPORTER_OTLP_ENDPOINT=collector, CAPTURE_URL=collector + "/records",
        MAX_LOG_EXPORTS="1", MAX_OTLP_EXPORTS="8",
        ASYNC_STDOUT="true", stdout=logs, stderr=errors,
    ) as call:
        try:
            for i in range(3):
                assert call(f"/log-{i}", "POST", b"x")[:2] == (200, b"Ax")
                eventually(lambda: len(metric_server.received) == 1)
                for path in ("/records", "/v1/metrics"):
                    eventually(lambda: sum(e[:2] == ("collector", path) for e in events) == i + 1)
            eventually(lambda: diagnostic_bytes(errors) == b"export capacity exhausted\n" * 2)
            assert metric_server.peak == 1
            assert json.loads(metric_server.received[0][1])["status"] == 200
        finally:
            release.set()
        probes = check_recovery(call, errors, 1)
    logs.seek(0)
    assert [json.loads(line)["status"] for line in logs] == [200] * (3 + probes)
print("PASS Fluent Bit sublimit preserves stdout, metrics and captures and releases on success")

# Hold an offloaded fixture while logs and metrics continue to flow.
release = metric_server.reset(hold=True)
with tempfile.TemporaryFile() as errors, proxy(
    {"capture": True}, CAPTURE_URL=metric_url, MAX_CAPTURE_EXPORTS="1",
    FLUENT_BIT_URL=collector + "/logs", OTEL_EXPORTER_OTLP_ENDPOINT=collector,
    OFFLOAD_LARGE_CAPTURES="true", MAX_BODY_BYTES=str(len(large_body) + 1), stderr=errors,
) as call:
    try:
        assert call("/large", "POST", large_body)[:2] == (200, b"A" + large_body)
        eventually(lambda: metric_server.active == 1)
        record = json.loads(metric_server.received[0][1])
        assert base64.b64decode(record["response_base64"]) == b"A" + large_body
        assert call("/busy")[:2] == (200, b"A")
        eventually(lambda: diagnostic_bytes(errors) == b"export capacity exhausted\n")
        for path in ("/logs", "/v1/metrics"):
            eventually(lambda: sum(e[:2] == ("collector", path) for e in events) == 2)
        assert len(metric_server.received) == 1
    finally:
        release.set()
    check_recovery(call, errors, 1)
    assert json.loads(metric_server.received[1][1])["target"] == "/recovered"
print("PASS stalled replay upload preserves logs and metrics and releases on success")

with socket.socket() as offline, tempfile.TemporaryFile() as errors:
    offline.bind(("127.0.0.1", 0))
    with proxy({"capture": True}, CAPTURE_URL=f"http://127.0.0.1:{offline.getsockname()[1]}",
               MAX_CAPTURE_EXPORTS="1", stderr=errors) as call:
        for i in range(2):
            assert call("/offline")[:2] == (200, b"A")
            eventually(lambda: diagnostic_bytes(errors) == b"export failed\n" * (i + 1))
print("PASS disconnected replay collector releases capture permits")

with socket.socket() as offline, tempfile.TemporaryFile() as errors:
    offline.bind(("127.0.0.1", 0))
    with proxy(FLUENT_BIT_URL=f"http://127.0.0.1:{offline.getsockname()[1]}",
               MAX_LOG_EXPORTS="1", stderr=errors) as call:
        for i in range(2):
            assert call("/offline")[:2] == (200, b"A")
            eventually(lambda: diagnostic_bytes(errors) == b"export failed\n" * (i + 1))
print("PASS disconnected Fluent Bit releases log permits")

with tempfile.TemporaryFile() as errors, proxy(
    FLUENT_BIT_URL=metric_url, MAX_LOG_EXPORTS="1", stderr=errors,
) as call:
    release = metric_server.reset(hold=True)
    try:
        assert call("/log-timeout")[:2] == (200, b"A")
        eventually(lambda: metric_server.active == 1)
        deadline = time.monotonic() + 5
        while diagnostic_bytes(errors) != b"export failed\n":
            assert time.monotonic() < deadline, diagnostic_bytes(errors)
            time.sleep(.02)
        assert call("/log-retry")[:2] == (200, b"A")
        eventually(lambda: len(metric_server.received) == 2)
    finally:
        release.set()
    eventually(lambda: metric_server.completed == 2)
print("PASS Fluent Bit sublimit releases on timeout")

release = metric_server.reset(hold=True)
with proxy(
    {"access": {"percent": 0}},
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    MAX_EXPORTS="2",
    stderr=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
) as call:
    try:
        for i in range(2):
            assert call(f"/default-ceiling-{i}")[:2] == (200, b"A")
        eventually(lambda: len(metric_server.received) == 2)
        with metric_server.lock:
            assert metric_server.peak == 2
    finally:
        release.set()
    eventually(lambda: metric_server.completed == 2)
print("PASS OTLP exports default to the global ceiling")

with tempfile.TemporaryFile() as errors:
    release = metric_server.reset(hold=True)
    try:
        with proxy(
            {"access": {"percent": 0}},
            OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
            MAX_EXPORTS="2",
            MAX_OTLP_EXPORTS="5",
            stderr=errors,
            stdout=subprocess.DEVNULL,
        ) as call:
            try:
                for i in range(3):
                    assert call(f"/global-ceiling-{i}")[:2] == (200, b"A")
                eventually(lambda: len(metric_server.received) == 2)
                eventually(lambda: diagnostic_bytes(errors) == b"export capacity exhausted\n")
                time.sleep(.1)
                with metric_server.lock:
                    assert len(metric_server.received) == 2
            finally:
                release.set()
        eventually(lambda: metric_server.completed == 2)
    finally:
        release.set()
print("PASS OTLP exports still respect the global ceiling")

release = metric_server.reset(hold=True)
with tempfile.TemporaryFile() as errors, proxy(
    {"capture": True},
    CAPTURE_URL=collector + "/records",
    FLUENT_BIT_URL=collector + "/logs",
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    # Allow all four requests' exports to overlap. The global ceiling
    # is tested separately above, only OTLP should reject here.
    MAX_OTLP_EXPORTS="2",
    stderr=errors,
) as call:
    try:
        for i in range(4):
            assert call(f"/limited-{i}", "POST", b"x")[:2] == (200, b"Ax")
        eventually(lambda: len(metric_server.received) == 2)
        eventually(lambda: len([e for e in events if e[0] == "collector" and e[1] == "/records"]) == 4)
        eventually(lambda: len([e for e in events if e[0] == "collector" and e[1] == "/logs"]) == 4)
        with metric_server.lock:
            assert len(metric_server.received) == 2
            assert metric_server.peak == 2
        eventually(lambda: diagnostic_bytes(errors) == b"export capacity exhausted\n" * 2)
        records = [json.loads(e[3]) for e in events if e[0] == "collector" and e[1] == "/records"]
        assert sorted(r["target"] for r in records) == [f"/limited-{i}" for i in range(4)]
        assert all(r["status"] == 200 and r["method"] == "POST" for r in records)
    finally:
        release.set()
    check_recovery(call, errors, 2)
print("PASS OTLP sublimit rejects metrics before payload, keeps logs and captures, releases on success")

with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    MAX_EXPORTS="2",
    MAX_OTLP_EXPORTS="1",
    stderr=errors,
    stdout=subprocess.DEVNULL,
) as call:
    metric_server.reset(status=503)
    for i in range(3):
        before = len(metric_server.received)
        assert call(f"/metric-fail-{i}")[:2] == (200, b"A")
        eventually(lambda: len(metric_server.received) == before + 1)
        eventually(lambda: diagnostic_bytes(errors).count(b"export failed\n") == i + 1)
        time.sleep(.05)
    assert diagnostic_bytes(errors) == b"export failed\n" * 3
print("PASS OTLP sublimit permits released after failed deliveries")

with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    MAX_EXPORTS="2",
    MAX_OTLP_EXPORTS="1",
    stderr=errors,
    stdout=subprocess.DEVNULL,
) as call:
    metric_server.reset(delay=3.5)
    assert call("/metric-timeout")[:2] == (200, b"A")
    eventually(lambda: len(metric_server.received) == 1)
    deadline = time.monotonic() + 5
    while diagnostic_bytes(errors) != b"export failed\n":
        assert time.monotonic() < deadline, diagnostic_bytes(errors)
        time.sleep(.02)
    metric_server.reset()
    assert call("/metric-after-timeout")[:2] == (200, b"A")
    eventually(lambda: len(metric_server.received) == 1)
print("PASS OTLP sublimit permit released after timeout")


def bounded_points(body, status="200"):
    payload = json.loads(body)
    assert list(payload) == ["resourceMetrics"]
    resources = payload["resourceMetrics"]
    assert len(resources) == 1
    assert resources[0]["resource"] == {
        "attributes": [{"key": "service.name", "value": {"stringValue": "switchyard-proxy"}}]
    }
    scopes = resources[0]["scopeMetrics"]
    assert len(scopes) == 1 and len(scopes[0]["metrics"]) == 1
    metric = scopes[0]["metrics"][0]
    assert metric["name"] == "switchyard.upstream.duration" and metric["unit"] == "ms"
    assert metric["histogram"]["aggregationTemporality"] == 1
    points = metric["histogram"]["dataPoints"]
    assert points
    now = time.time_ns()
    windows = set()
    for point in points:
        attrs = {a["key"]: a["value"]["stringValue"] for a in point["attributes"]}
        assert set(attrs) == {"hop", "route", "upstream", "shadow", "status"}
        assert attrs["hop"] == "edge" and attrs["upstream"] == "A" and attrs["shadow"] == "false"
        if status is not None:
            assert attrs["status"] == status
        count = int(point["count"])
        assert count >= 1 and point["count"] == str(count)
        assert point["bucketCounts"] == [str(count)]
        assert isinstance(point["sum"], (int, float)) and point["sum"] >= 0
        start = int(point["startTimeUnixNano"])
        end = int(point["timeUnixNano"])
        assert 0 < start <= end <= now
        windows.add((start, end))
    assert len(windows) == 1
    return points


def routes(points):
    return [{a["key"]: a["value"]["stringValue"] for a in p["attributes"]}["route"] for p in points]


# Full batches and idle partial flushes preserve labels and contiguous delta windows.
metric_server.reset()
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    routes=[{"path": f"/batch-full-{i}", "policy": {}} for i in range(4)]
    + [{"path": "/batch-idle", "policy": {}}],
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    OTLP_BATCH_POINTS="4", OTLP_BATCH_MS="1000",
    EXPORT_DRAIN_MS="1000", stderr=errors, stdout=subprocess.DEVNULL,
) as call:
    for i in range(4):
        assert call(f"/batch-full-{i}")[:2] == (200, b"A")
    eventually(lambda: len(metric_server.received) == 1)
    points = bounded_points(metric_server.received[0][1])
    assert len(points) == 4
    assert routes(points) == [f"/batch-full-{i}" for i in range(4)]
    assert diagnostic_bytes(errors) == b""
    time.sleep(.05)
    assert len(metric_server.received) == 1
    assert call("/batch-idle")[:2] == (200, b"A")
    eventually(lambda: len(metric_server.received) == 2)
    partial = bounded_points(metric_server.received[1][1])
    assert len(partial) == 1 and routes(partial) == ["/batch-idle"]
    assert diagnostic_bytes(errors) == b""
    first_window = (
        int(points[0]["startTimeUnixNano"]),
        int(points[0]["timeUnixNano"]),
    )
    second_window = (
        int(partial[0]["startTimeUnixNano"]),
        int(partial[0]["timeUnixNano"]),
    )
    assert first_window[0] < first_window[1]
    assert second_window[0] == first_window[1]
    assert second_window[1] > second_window[0]
eventually(lambda: metric_server.completed == 2)
assert len(metric_server.received) == 2
print("PASS opt-in OTLP batching preserves labels and contiguous windows, flushes idle partial")

# Repeated identical labels aggregate in a batch while distinct labels stay separate.
metric_server.reset()
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    routes=[{"path": "/batch-same", "policy": {}}, {"path": "/fail", "policy": {}}],
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    OTLP_BATCH_POINTS="4", OTLP_BATCH_MS="1000",
    stderr=errors, stdout=subprocess.DEVNULL,
) as call:
    for _ in range(3):
        assert call("/batch-same")[:2] == (200, b"A")
    assert call("/fail")[:2] == (503, b"A")
    eventually(lambda: len(metric_server.received) == 1)
    points = bounded_points(metric_server.received[0][1], status=None)
    assert len(points) == 2
    grouped = {}
    for point in points:
        attrs = {a["key"]: a["value"]["stringValue"] for a in point["attributes"]}
        grouped[attrs["route"]] = (attrs["status"], point["count"], point["bucketCounts"])
    assert grouped == {
        "/batch-same": ("200", "3", ["3"]),
        "/fail": ("503", "1", ["1"]),
    }
    assert diagnostic_bytes(errors) == b""
eventually(lambda: metric_server.completed == 1)
print("PASS OTLP batching aggregates identical labels and keeps distinct labels")

# A delayed collector still receives the partial batch on configured shutdown drain.
release = metric_server.reset(delay=.25)
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    routes=[{"path": f"/batch-drain-{i}", "policy": {}} for i in range(3)],
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    OTLP_BATCH_POINTS="8", OTLP_BATCH_MS="10000",
    EXPORT_DRAIN_MS="2000", stderr=errors, stdout=subprocess.DEVNULL,
) as call:
    for i in range(3):
        assert call(f"/batch-drain-{i}")[:2] == (200, b"A")
    time.sleep(.1)
    assert not metric_server.received
    assert diagnostic_bytes(errors) == b""
    start = time.monotonic()
assert time.monotonic() - start >= .2
eventually(lambda: metric_server.completed == 1)
drained = bounded_points(next(body for _, body in metric_server.received))
assert routes(drained) == [f"/batch-drain-{i}" for i in range(3)]
print("PASS OTLP batching flushes partial batches during configured delayed shutdown drain")

# The configured drain budget also bounds a stuck batched delivery.
release = metric_server.reset(hold=True)
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    routes=[{"path": f"/batch-hold-{i}", "policy": {}} for i in range(2)],
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    OTLP_BATCH_POINTS="8", OTLP_BATCH_MS="10000",
    EXPORT_DRAIN_MS="150", stderr=errors, stdout=subprocess.DEVNULL,
) as call:
    for i in range(2):
        assert call(f"/batch-hold-{i}")[:2] == (200, b"A")
    start = time.monotonic()
assert .12 <= time.monotonic() - start < 1.5
try:
    points = bounded_points(metric_server.received[0][1])
    assert routes(points) == ["/batch-hold-0", "/batch-hold-1"]
finally:
    release.set()
eventually(lambda: metric_server.completed == 1)
print("PASS OTLP batching shutdown drain waits for partial flush and respects its deadline")

# Leave three points queued behind a full batch. A fourth would trigger a size flush.
batch_routes = [{"path": f"/batch-queued-{i}", "policy": {}} for i in range(11)]
release = metric_server.reset(hold=True)
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    routes=batch_routes,
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    OTLP_BATCH_POINTS="4", OTLP_BATCH_MS="500",
    MAX_EXPORTS="1", stderr=errors, stdout=subprocess.DEVNULL,
) as call:
    try:
        for i in range(4):
            assert call(f"/batch-queued-{i}")[:2] == (200, b"A")
        eventually(lambda: len(metric_server.received) == 1)
        for i in range(4, 8):
            assert call(f"/batch-queued-{i}")[:2] == (200, b"A")
        time.sleep(.05)
        for i in range(8, 11):
            assert call(f"/batch-queued-{i}")[:2] == (200, b"A")
        time.sleep(.6)
        assert diagnostic_bytes(errors) == b""
        assert len(metric_server.received) == 1
        released_at = time.monotonic()
        release.set()
        eventually(lambda: len(metric_server.received) == 3)
        assert time.monotonic() - released_at < .3
        eventually(lambda: metric_server.completed == 3)
        bodies = [bounded_points(body) for _, body in metric_server.received]
        assert [routes(points) for points in bodies] == [
            [f"/batch-queued-{i}" for i in range(4)],
            [f"/batch-queued-{i}" for i in range(4, 8)],
            [f"/batch-queued-{i}" for i in range(8, 11)],
        ]
        windows = [
            (int(points[0]["startTimeUnixNano"]), int(points[0]["timeUnixNano"]))
            for points in bodies
        ]
        assert windows[0][0] < windows[0][1]
        assert windows[1][0] == windows[0][1]
        assert windows[2][0] == windows[1][1]
        assert windows[2][1] > windows[1][1]
    finally:
        release.set()
print("PASS OTLP batching flushes expired queued batches immediately on permit recovery")

# Queue and per-batch bounds hold under both the global and OTLP ceilings.
for limits in (
    {"MAX_EXPORTS": "1", "MAX_OTLP_EXPORTS": "8"},
    {"MAX_EXPORTS": "2", "MAX_OTLP_EXPORTS": "1"},
):
    release = metric_server.reset(hold=True)
    with tempfile.TemporaryFile() as errors, proxy(
        {"access": {"percent": 0}},
        routes=[{"path": f"/bounded-{i}", "policy": {}} for i in range(12)],
        OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
        OTLP_BATCH_POINTS="2", OTLP_BATCH_MS="50",
        EXPORT_DRAIN_MS="2000", stderr=errors,
        stdout=subprocess.DEVNULL, **limits,
    ) as call:
        try:
            for i in range(12):
                assert call(f"/bounded-{i}")[:2] == (200, b"A")
            eventually(lambda: len(metric_server.received) == 1)
            time.sleep(.05)
            diag = diagnostic_bytes(errors)
            rejected = diag.count(b"export capacity exhausted\n")
            assert diag == b"export capacity exhausted\n" * rejected
            accepted = 12 - rejected
            assert 2 <= accepted <= 6 and rejected >= 6
            with metric_server.lock:
                assert metric_server.peak == 1 and len(metric_server.received) == 1
        finally:
            release.set()
        eventually(lambda: sum(len(bounded_points(b)) for _, b in metric_server.received) == accepted)
        bodies = [bounded_points(body) for _, body in metric_server.received]
        assert all(1 <= len(points) <= 2 for points in bodies)
        assert [r for points in bodies for r in routes(points)] == [
            f"/bounded-{i}" for i in range(accepted)
        ]
print("PASS OTLP batching bounds queue memory respects global and OTLP limits and reports refusal")

# Failed batches are reported once without retry and release all permits.
release = metric_server.reset(status=503)
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    routes=[{"path": f"/batch-fail-{i}", "policy": {}} for i in range(3)]
    + [{"path": f"/batch-ok-{i}", "policy": {}} for i in range(3)],
    OTEL_EXPORTER_OTLP_ENDPOINT=metric_url,
    OTLP_BATCH_POINTS="3", OTLP_BATCH_MS="1000",
    MAX_EXPORTS="2", MAX_OTLP_EXPORTS="1", stderr=errors,
    stdout=subprocess.DEVNULL,
) as call:
    for i in range(3):
        assert call(f"/batch-fail-{i}")[:2] == (200, b"A")
    eventually(lambda: len(metric_server.received) == 1)
    failed = bounded_points(metric_server.received[0][1])
    assert routes(failed) == [f"/batch-fail-{i}" for i in range(3)]
    eventually(lambda: diagnostic_bytes(errors) == b"export failed\n")
    eventually(lambda: metric_server.completed == 1)
    time.sleep(.1)
    assert len(metric_server.received) == 1 and diagnostic_bytes(errors) == b"export failed\n"
    metric_server.reset(status=200)
    for i in range(3):
        assert call(f"/batch-ok-{i}")[:2] == (200, b"A")
    eventually(lambda: len(metric_server.received) == 1)
    ok = bounded_points(metric_server.received[0][1])
    assert routes(ok) == [f"/batch-ok-{i}" for i in range(3)]
    eventually(lambda: metric_server.completed == 1)
    assert diagnostic_bytes(errors) == b"export failed\n"
print("PASS failed OTLP batches report once without retry and release permits")

# A collector that accepts and disconnects releases the batch permit for the next batch.
listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", 0))
listener.listen(2)
accepted = 0


def disconnect_twice():
    global accepted
    for _ in range(2):
        conn, _ = listener.accept()
        accepted += 1
        conn.settimeout(1)
        try:
            conn.recv(4096)
        except OSError:
            pass
        conn.close()


disconnect_thread = threading.Thread(target=disconnect_twice, daemon=True)
disconnect_thread.start()
disconnect_url = f"http://127.0.0.1:{listener.getsockname()[1]}"
with tempfile.TemporaryFile() as errors, proxy(
    {"access": {"percent": 0}},
    OTEL_EXPORTER_OTLP_ENDPOINT=disconnect_url,
    OTLP_BATCH_POINTS="2", OTLP_BATCH_MS="1000",
    MAX_EXPORTS="1", MAX_OTLP_EXPORTS="1", stderr=errors,
    stdout=subprocess.DEVNULL,
) as call:
    for i in range(2):
        for j in range(2):
            assert call(f"/batch-disc-{i}-{j}")[:2] == (200, b"A")
        eventually(lambda: diagnostic_bytes(errors) == b"export failed\n" * (i + 1))
disconnect_thread.join(2)
listener.close()
assert accepted == 2
print("PASS disconnected OTLP batch collector releases permit without retry")

# The HTTP array contains the same filtered objects as stdout, including duplicates.
metric_server.reset()
with tempfile.TemporaryFile() as output:
    with proxy(
        routes=[{"path": "/mute", "policy": {"access": {"percent": 0}}},
                {"path": "/fail", "policy": {}}, {"path": "/ok", "policy": {}}],
        FLUENT_BIT_URL=metric_url + "/logs", LOG_BATCH_RECORDS="3", LOG_BATCH_MS="500",
        LOG_FIELDS='{"route":"path","status":"code"}', stdout=output,
    ) as call:
        for path in ("/ok", "/mute", "/fail", "/ok"):
            assert call(path)[:2] == (503 if path == "/fail" else 200, b"A")
        eventually(lambda: metric_server.completed == 1)
        assert call("/fail")[:2] == (503, b"A")
        eventually(lambda: metric_server.completed == 2)
    output.seek(0)
    lines = [json.loads(line) for line in output]
    assert lines == [{"path": p, "code": c} for p, c in
                     [("/ok", 200), ("/fail", 503), ("/ok", 200), ("/fail", 503)]]
    assert [(p, json.loads(body)) for p, body in metric_server.received] == [
        ("/logs", lines[:3]), ("/logs", lines[3:])]
print("PASS log arrays preserve filtered stdout records and flush idle partials")

# An inactive batcher must ignore its delay, even with a configured sink or size.
for endpoint, size, delay in [
    ("FLUENT_BIT_URL", "LOG_BATCH_RECORDS", "LOG_BATCH_MS"),
    ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTLP_BATCH_POINTS", "OTLP_BATCH_MS"),
]:
    for inactive in ({endpoint: collector}, {size: "2"}):
        with proxy(**inactive, **{delay: "invalid"}) as call:
            assert call()[:2] == (200, b"A")
    invalid = subprocess.run(
        [os.path.join(os.getenv("CARGO_TARGET_DIR", "target"), "debug", "switchyard-proxy")],
        env={"SERVICE_A": a, "SERVICE_B": b, "LISTEN": "127.0.0.1:0",
             endpoint: collector, size: "2", delay: "invalid"},
        capture_output=True, timeout=5,
    )
    assert invalid.returncode != 0 and f"{delay} must be a positive integer".encode() in invalid.stderr
print("PASS only active log and OTLP batchers validate flush delays")

# One held POST leaves room for at most one waiting batch and one queued.
# The worker may consume part of the queue during the burst.
paths = [f"/overflow-{i}" for i in range(10)]
release = metric_server.reset(hold=True)
with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
    with proxy(
        routes=[{"path": path, "policy": {}} for path in paths],
        FLUENT_BIT_URL=metric_url, LOG_BATCH_RECORDS="2", LOG_BATCH_MS="10000",
        MAX_LOG_EXPORTS="1", MAX_EXPORTS="2", EXPORT_DRAIN_MS="2000",
        stdout=output, stderr=errors,
    ) as call:
        try:
            for i, path in enumerate(paths):
                assert call(path)[:2] == (200, b"A")
                if i == 1:
                    eventually(lambda: metric_server.active == 1)
            assert len(metric_server.received) == 1
        finally:
            release.set()
    output.seek(0)
    lines = [json.loads(line) for line in output]
    assert [line["route"] for line in lines] == paths
    batches = [json.loads(body) for _, body in metric_server.received]
    assert metric_server.peak == 1 and all(1 <= len(batch) <= 2 for batch in batches)
    delivered = [event for batch in batches for event in batch]
    assert 4 <= len(delivered) <= 6
    delivered_paths = {event["route"] for event in delivered}
    assert delivered == [line for line in lines if line["route"] in delivered_paths]
    assert diagnostic_bytes(errors) == b"export capacity exhausted\n" * (len(lines) - len(delivered))
print("PASS delayed log batches bound the queue and account for every stdout record")

# A full batch occupies the only global slot when shutdown starts. The drain
# must wait for the partial batch's response too, including its diagnostic.
release = metric_server.reset(hold=True, delay=.1, status=503)
with tempfile.TemporaryFile() as errors:
    with proxy(
        FLUENT_BIT_URL=metric_url, LOG_BATCH_RECORDS="2", LOG_BATCH_MS="10000",
        MAX_EXPORTS="1", EXPORT_DRAIN_MS="2000", stderr=errors, release_on_terminate=release,
    ) as call:
        assert call()[:2] == (200, b"A")
        assert call()[:2] == (200, b"A")
        eventually(lambda: metric_server.active == 1)
        assert call("/fail")[:2] == (503, b"A")
        assert metric_server.active == 1
    assert diagnostic_bytes(errors) == b"export failed\n" * 2
    assert [[event["status"] for event in json.loads(body)]
            for _, body in metric_server.received] == [[200, 200], [503]]
print("PASS shutdown drains a partial log batch behind a busy global slot")

# Leave an OTLP partial blocked behind a held POST. Shutdown must still start
# the log partial within the same drain budget.
release = metric_server.reset(hold=True)
try:
    with proxy(
        FLUENT_BIT_URL=metric_url + "/logs", LOG_BATCH_RECORDS="8", LOG_BATCH_MS="10000",
        OTEL_EXPORTER_OTLP_ENDPOINT=metric_url, OTLP_BATCH_POINTS="2", OTLP_BATCH_MS="10000",
        MAX_OTLP_EXPORTS="1", MAX_LOG_EXPORTS="1", MAX_EXPORTS="2", EXPORT_DRAIN_MS="500",
    ) as call:
        for _ in range(2):
            assert call()[:2] == (200, b"A")
        eventually(lambda: metric_server.active == 1)
        assert call("/fail")[:2] == (503, b"A")
        assert len(metric_server.received) == 1
        started = time.monotonic()
    assert time.monotonic() - started < 2
    assert [p for p, _ in metric_server.received] == ["/v1/metrics", "/logs"]
    assert [e["status"] for e in json.loads(metric_server.received[1][1])] == [200, 200, 503]
finally:
    release.set()
print("PASS blocked OTLP flush leaves room for partial log shutdown within one deadline")

for status in (503, None):
    metric_server.reset(status=status)
    with tempfile.TemporaryFile() as errors, proxy(
        FLUENT_BIT_URL=metric_url, LOG_BATCH_RECORDS="2", LOG_BATCH_MS="10000",
        MAX_EXPORTS="1", MAX_LOG_EXPORTS="1", stderr=errors,
    ) as call:
        for _ in range(2):
            assert call()[:2] == (200, b"A")
        eventually(lambda: diagnostic_bytes(errors) == b"export failed\n")
        assert len(metric_server.received) == 1
        metric_server.reset()
        for _ in range(2):
            assert call("/fail")[:2] == (503, b"A")
        eventually(lambda: metric_server.completed == 1)
        assert [e["status"] for e in json.loads(metric_server.received[0][1])] == [503, 503]
        assert diagnostic_bytes(errors) == b"export failed\n"
print("PASS failed and disconnected log batches report once and release both permits")

metric_server.shutdown()
metric_server.server_close()


class ReuseHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        with self.server.lock:
            self.server.open_connections += 1
            self.server.accepted += 1

    def finish(self):
        try:
            super().finish()
        finally:
            with self.server.lock:
                self.server.open_connections -= 1

    def do_GET(self):
        server = self.server
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with server.lock:
            server.requests += 1
            server.active += 1
            server.peak = max(server.peak, server.active)
            barrier = server.barrier
        try:
            if barrier is not None:
                barrier.wait(timeout=5)
            data = self.path.encode() + b":" + body
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except threading.BrokenBarrierError:
            self.send_response(500)
            self.send_header("Content-Length", "0")
            self.end_headers()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            with server.lock:
                server.active -= 1

    def log_message(self, *args):
        pass


class ReuseServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.lock = threading.Lock()
        self.open_connections = 0
        self.accepted = 0
        self.requests = 0
        self.active = 0
        self.peak = 0
        self.barrier = None


reuse_server = ReuseServer(("127.0.0.1", 0), ReuseHandler)
threading.Thread(target=reuse_server.serve_forever, daemon=True).start()
reuse_url = f"http://127.0.0.1:{reuse_server.server_port}"


def reuse_wait(check):
    for _ in range(300):
        with reuse_server.lock:
            if check():
                return
        time.sleep(.01)
    with reuse_server.lock:
        raise AssertionError((reuse_server.open_connections, reuse_server.active))


def reuse_burst(call, n, prefix):
    with reuse_server.lock:
        accepted_before = reuse_server.accepted
        reuse_server.barrier = threading.Barrier(n)
        reuse_server.requests = 0
        reuse_server.active = 0
        reuse_server.peak = 0
    with ThreadPoolExecutor(max_workers=n) as pool:
        responses = list(pool.map(lambda i: call(f"/{prefix}-{i}"), range(n)))
    for i, (status, body, headers) in enumerate(responses):
        assert status == 200
        assert body == f"/{prefix}-{i}:".encode()
    reuse_wait(lambda: reuse_server.active == 0)
    with reuse_server.lock:
        reuse_server.barrier = None
        assert reuse_server.requests == n
        assert reuse_server.peak == n
        delta = reuse_server.accepted - accepted_before
    return delta


with proxy(SERVICE_A=reuse_url, SERVICE_B=reuse_url) as call:
    assert call("/warm")[:2] == (200, b"/warm:")
    reuse_wait(lambda: reuse_server.open_connections == 1)
    time.sleep(.1)
    reuse_burst(call, 8, "unset-b1")
    reuse_wait(lambda: reuse_server.open_connections == 8)
    time.sleep(.1)
    assert reuse_burst(call, 8, "unset-b2") == 0
    reuse_wait(lambda: reuse_server.open_connections == 8)
print("PASS unset upstream pool retains burst connections and reuses all of them")

with proxy(
    SERVICE_A=reuse_url,
    SERVICE_B=reuse_url,
    UPSTREAM_MAX_IDLE_PER_HOST="2",
) as call:
    assert call("/warm")[:2] == (200, b"/warm:")
    reuse_wait(lambda: reuse_server.open_connections == 1)
    time.sleep(.1)
    reuse_burst(call, 8, "cap-b1")
    reuse_wait(lambda: reuse_server.open_connections == 2)
    time.sleep(.1)
    assert reuse_burst(call, 8, "cap-b2") == 6
    reuse_wait(lambda: reuse_server.open_connections == 2)
print("PASS upstream idle cap bounds idle sockets without limiting concurrent requests")
reuse_server.shutdown()
reuse_server.server_close()


def comparison_exports():
    """Mismatch logs and comparison counts as {(route, primary, result, reason): n}."""
    logs, counts = [], {}
    for name, path, _, data in list(events):
        if name != "collector":
            continue
        data = json.loads(data)
        if path == "/logs":
            logs += [e for e in (data if isinstance(data, list) else [data]) if "primary_status" in e or "why" in e]
            continue
        for metric in data["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]:
            if metric["name"] != "switchyard.comparisons":
                continue
            assert metric["sum"]["aggregationTemporality"] == 1 and metric["sum"]["isMonotonic"]
            for point in metric["sum"]["dataPoints"]:
                assert int(point["startTimeUnixNano"]) < int(point["timeUnixNano"])
                attrs = {a["key"]: a["value"]["stringValue"] for a in point["attributes"]}
                assert attrs.pop("hop") == "edge"
                key = tuple(attrs[k] for k in ("route", "primary", "result", "reason"))
                counts[key] = counts.get(key, 0) + int(point["asInt"])
    return logs, counts


def compared(**expected):
    """Wait for the exact counts on the default route, keyed result_reason."""
    want = {("default", "A", *key.split("_", 1)): n for key, n in expected.items()}
    eventually(lambda: comparison_exports()[1] == want)
    return comparison_exports()[0]


def both(path, a_reply, b_reply):
    for name, (status, data, *headers) in (("A", a_reply), ("B", b_reply)):
        replies[name, path] = (status, headers[0] if headers else {}, data)


import gzip

both("/same", (200, b'{"id":1,"at":5,"n":2}'), (200, b'{ "n":2.0, "at":9, "id":1 }'))
both("/body", (200, b'{"price":10,"at":1}'), (200, b'{"price":12,"at":2}'))
both("/status", (200, b"x"), (500, b"x"))
both("/gzip", (200, gzip.compress(b'{"a":1}', 1), {"Content-Encoding": "gzip"}), (200, b'{"a":1}'))
both("/brotli", (200, b"one", {"Content-Encoding": "br"}), (200, b"two", {"Content-Encoding": "br"}))
comparing = {"shadow": True, "access": {"percent": 0}, "compare": {"ignore": ["/at"]}}
sinks = dict(FLUENT_BIT_URL=collector+"/logs", OTEL_EXPORTER_OTLP_ENDPOINT=collector)
for batching in ({}, dict(OTLP_BATCH_POINTS="8", LOG_BATCH_RECORDS="8")):
    with proxy(comparing, **sinks, **batching) as call:
        # The client always receives the primary response, even when B differs.
        for path in ("/same", "/gzip", "/brotli", "/body?token=private", "/status"):
            status, _, data = replies["A", path.split("?")[0]]
            assert call(path)[:2] == (status, data)
        assert call("/body", "HEAD")[:2] == (200, b"")
        # Unmirrored writes are not comparisons.
        assert call("/body", "POST")[0] == 200
        logs = compared(match_none=3, mismatch_body=1, mismatch_status=1, skipped_unsupported_encoding=1)
        eventually(lambda: len(comparison_exports()[0]) == 2)
        logs = {log["path"]: log for log in comparison_exports()[0]}
        ids = {log.pop("request_id") for log in logs.values()}
        assert ids <= {h["X-Request-ID"] for n, _, h, _ in events if n == "B"} and len(ids) == 2
        common = {"event": "response_mismatch", "hop": "edge", "route": "default", "method": "GET",
                  "primary": "A", "shadow": "B", "primary_status": 200, "paths_truncated": False}
        assert logs == {
            "/body": {**common, "path": "/body", "shadow_status": 200, "body_match": False, "paths": ["/price"]},
            "/status": {**common, "path": "/status", "shadow_status": 500, "body_match": True, "paths": []},
        }
        assert "private" not in str(logs)
print("PASS response comparison, ignored paths, mismatch logs, counts and primary always answers")

with proxy({**comparing, "b_percent": 100}, **sinks,
           MISMATCH_FIELDS='{"event":"why","paths":"where","primary_base64":"mine","shadow_base64":"theirs"}') as call:
    assert call("/body")[1] == replies["B", "/body"][2]
    eventually(lambda: comparison_exports()[0])
    assert comparison_exports()[0] == [{
        "why": "response_mismatch", "where": ["/price"],
        "mine": base64.b64encode(replies["B", "/body"][2]).decode(),
        "theirs": base64.b64encode(replies["A", "/body"][2]).decode()}]
    eventually(lambda: comparison_exports()[1] == {("default", "B", "mismatch", "body"): 1})
print("PASS mismatch field mapping, opt-in bodies and B as primary")

both("/large", (200, b"x" * 9), (200, b"x" * 9))
both("/large-status", (200, b"x" * 9), (404, b"y"))
with proxy(comparing, **sinks, MAX_BODY_BYTES="8") as call:
    assert call("/large")[1] == b"x" * 9 and call("/large-status")[1] == b"x" * 9
    compared(skipped_body_too_large=1, mismatch_status=1)
    eventually(lambda: [e["body_match"] for e in comparison_exports()[0]] == [None])
with proxy(comparing, **sinks, SERVICE_B="http://127.0.0.1:1") as call:
    assert call()[:2] == (200, b"A")
    compared(skipped_shadow_failed=1)
with proxy(comparing, **sinks, SERVICE_A="http://127.0.0.1:1") as call:
    assert call()[0] == 502
    compared(skipped_primary_failed=1)
with proxy(comparing, **sinks) as call:
    try:
        call("/truncated")
    except http.client.IncompleteRead:
        pass
    # A body cut short of its declared length is never compared.
    compared(skipped_primary_incomplete=1)
# /slow delays only B, so the client must not wait for the comparison.
for limit, reason in (("MAX_SHADOWS", "shadow_capacity"), ("MAX_COMPARISONS", "comparison_capacity")):
    with proxy(comparing, **sinks, **{limit: "1"}) as call:
        start = time.monotonic()
        assert call("/slow")[1] == b"A"
        assert time.monotonic() - start < .7
        assert call("/same")[0] == 200
        compared(**{"mismatch_body": 1, "skipped_" + reason: 1})
        mirrored = sum(n == "B" and p == "/same" for n, p, *_ in events)
        assert mirrored == (limit == "MAX_COMPARISONS")
        # Both permits are free again.
        assert call("/same")[0] == 200
        compared(**{"mismatch_body": 1, "skipped_" + reason: 1, "match_none": 1})
print("PASS comparison limits, upstream failures, client latency and permit release")

with proxy({**comparing, "capture": True}, **sinks, CAPTURE_URL=collector+"/fixtures") as call:
    assert call("/body")[1] == replies["A", "/body"][2]
    eventually(lambda: any(p == "/fixtures" for _, p, *_ in events))
    fixture = next(json.loads(d) for _, p, _, d in events if p == "/fixtures")
    assert base64.b64decode(fixture["response_base64"]) == replies["A", "/body"][2]
    events[:] = [e for e in events if e[1] != "/fixtures"]
    eventually(lambda: [e["request_id"] for e in comparison_exports()[0]] == [fixture["request_id"]])
print("PASS comparison alongside capture, joined by request ID")
