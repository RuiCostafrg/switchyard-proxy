"""Record an old service through two proxies, then replay it against rewrites."""
import base64
import contextlib
import gzip
import http.client
import json
import os
import signal
import stat
import subprocess
import tempfile
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BIN = os.path.join(os.getenv("CARGO_TARGET_DIR", "target"), "debug")
TMP = tempfile.mkdtemp()
RECORDINGS = os.path.join(TMP, "recordings.jsonl")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle_any(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        status, headers, data = self.server.answer(self, body)
        self.send_response(status)
        for name, value in {"Content-Type": "application/json", **headers}.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = handle_any

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    def handle_error(self, request, address):
        pass


@contextlib.contextmanager
def serve(answer):
    server = Server(("127.0.0.1", 0), Handler)
    server.answer = answer
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


def ask(url, method="GET", body=b"", headers={}):
    host, _, path = url.removeprefix("http://").partition("/")
    conn = http.client.HTTPConnection(host, timeout=5)
    conn.request(method, "/" + path, body, headers)
    res = conn.getresponse()
    data = res.read()
    conn.close()
    return res.status, data, res.headers


def free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def process(name, *args, **env):
    proc = subprocess.Popen([os.path.join(BIN, name), *args], stderr=subprocess.PIPE, text=True,
                            stdout=subprocess.DEVNULL, env={"PATH": os.environ["PATH"], **env})
    try:
        yield proc
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.stderr_text = proc.communicate(timeout=5)[1]
        assert proc.returncode == 0, proc.stderr_text


def wait_for(check):
    for _ in range(500):
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(.01)
    raise AssertionError("timed out")


def tax(request, body):
    order = json.loads(body)
    reply = json.dumps({"tax": order["amount"] * 0.2, "email": order["email"]}).encode()
    return 200, {"Content-Encoding": "gzip"}, gzip.compress(reply)


def checkout(tax_url, fault=None, propagate=True):
    """The same API twice. Without a fault it is a correct rewrite."""
    def answer(request, body):
        if request.path == "/old":
            return 302, {"Location": "/new" if fault != "redirect" else "/wrong"}, b""
        if request.path.startswith("/health"):
            return 200, {}, b'{"ok":true}'
        order = json.loads(body)
        sent = {"amount": order["amount"], "email": order["email"]}
        if fault == "call body":
            sent["amount"] += 1
        headers = {"Content-Type": "application/json"}
        if propagate:
            headers["X-Request-ID"] = request.headers["X-Request-ID"]
        # A rewrite may order parameters differently.
        query = "country=PT&kind=vat" if fault is None and not propagate else "kind=vat&country=PT"
        total = order["amount"]
        for _ in range({"no call": 0, "two calls": 2}.get(fault, 1)):
            status, data, got = ask(f"{tax_url}/tax?{query}", "POST", json.dumps(sent).encode(), headers)
            if status == 200:
                data = gzip.decompress(data) if got["Content-Encoding"] == "gzip" else data
                reply = json.loads(data)
                total = order["amount"] + reply["tax"]
        if fault == "no call":
            total = order["amount"] * 1.2
        if fault == "price":
            total += 0.01
        result = {"total": total, "email": order["email"], "at": time.time_ns()}
        return 500 if fault == "status" else 200, {}, json.dumps(result).encode()
    return answer


def order(amount):
    return json.dumps({"amount": amount, "email": "ana@example.com"}).encode()


# Record through an edge proxy and a dependency proxy.
# An existing file may be readable by others. The recorder must close that.
open(RECORDINGS, "w").close()
os.chmod(RECORDINGS, 0o644)
recorder, edge, inner = free_port(), free_port(), free_port()
with process("switchyard-replay", "record", "--out", RECORDINGS, "--redact", "email",
             "--listen", f"127.0.0.1:{recorder}") as recording:
    capture = dict(CAPTURE_URL=f"http://127.0.0.1:{recorder}/", DEFAULT_POLICY='{"capture":true}',
                   CAPTURE_HEADERS='["location"]')
    with serve(tax) as tax_url, serve(checkout(f"http://127.0.0.1:{inner}")) as old, \
         process("switchyard-proxy", LISTEN=f"127.0.0.1:{inner}", PROXY_NAME="tax", TRUST_REQUEST_ID="true",
                 SERVICE_A=tax_url, SERVICE_B=tax_url, **capture), \
         process("switchyard-proxy", LISTEN=f"127.0.0.1:{edge}", SERVICE_A=old, SERVICE_B=old, **capture):
        base = f"http://127.0.0.1:{edge}"
        wait_for(lambda: ask(base + "/health?email=ana%40example.com")[0] == 200)
        for amount in (10, 20):
            status, data, _ = ask(base + "/checkout", "POST", order(amount),
                                  {"Content-Type": "application/json", "Authorization": "Bearer live-secret"})
            assert status == 200 and json.loads(data)["total"] == amount * 1.2
        assert ask(base + "/old")[0] == 302
        wait_for(lambda: open(RECORDINGS).read().count("\n") == 6)
        # A body that cannot be cleaned, and a line that cannot be replayed, are refused.
        unclean = json.loads(open(RECORDINGS).readline())
        unclean["response_base64"] = base64.b64encode(b"<p>ana@example.com</p>").decode()
        unclean["response_encoding"] = None
        assert ask(f"http://127.0.0.1:{recorder}/", "POST", json.dumps(unclean).encode())[0] == 422
        assert ask(f"http://127.0.0.1:{recorder}/", "POST", b"{}")[0] == 422
assert "stored 6 recordings" in recording.stderr_text
assert "cannot redact the response body" in recording.stderr_text
raw = open(RECORDINGS).read()
assert stat.S_IMODE(os.stat(RECORDINGS).st_mode) == 0o600
lines = [json.loads(line) for line in raw.splitlines()]
everything = raw + "".join(base64.b64decode(l[k]).decode("latin1") for l in lines
                           for k in ("request_base64", "response_base64"))
assert "ana" not in everything and "live-secret" not in everything and "redacted-" in everything
assert all(abs(l["recorded_at_us"] / 1e6 - time.time()) < 60 for l in lines)
print("PASS recording through two proxies, private file, redaction and refusal")

RULES = os.path.join(TMP, "rules.json")
with open(RULES, "w") as f:
    json.dump([{"hop": "edge", "path": "/checkout", "ignore": ["/at"], "reason": "Generated time"}], f)


def replay(fault=None, *extra, propagate=True, rules=True, writes=True, recordings=RECORDINGS):
    """The recorded tax service is the only one running."""
    fake = f"127.0.0.1:{free_port()}"
    report = os.path.join(TMP, "report.json")
    with serve(checkout(f"http://{fake}", fault, propagate)) as new:
        args = ["run", "--recordings", recordings, "--target", new, "--upstream", f"tax={fake}",
                "--report", report, "--settle-ms", "50", *extra]
        args += ["--rules", RULES] if rules else []
        args += ["--allow-writes"] if writes else []
        done = subprocess.run([os.path.join(BIN, "switchyard-replay"), *args], text=True,
                              capture_output=True, timeout=20)
    assert done.returncode in (0, 1), done.stderr
    assert stat.S_IMODE(os.stat(report).st_mode) == 0o600
    with open(report) as f:
        result = json.load(f)
    assert done.returncode == (result["failed"] > 0), done.stdout
    return result, done.stdout


for propagate in (True, False):
    result, text = replay(propagate=propagate)
    assert (result["passed"], result["failed"]) == (4, 0), text
print("PASS a correct rewrite, with and without request ID propagation")

for fault, expected in {
    "price": [("body", ["/total"])],
    "status": [("status", None)],
    "no call": [("missing_call", None)],
    "two calls": [("unexpected_call", None)],
    "call body": [("changed_body", ["/amount"])],
}.items():
    result, text = replay(fault)
    assert (result["passed"], result["failed"]) == (2, 2), (fault, text)
    for failure in result["failures"]:
        assert [(p["kind"], p.get("paths")) for p in failure["problems"]] == expected, (fault, failure)
    # Both failures share a cause, so they are shown once.
    assert text.count("FAIL") == 1 and "FAIL 2 x POST" in text, text
result, text = replay("redirect")
assert [p["detail"] for f in result["failures"] for p in f["problems"]] == ["location"], text
print("PASS each broken rewrite fails for its own reason")

result, text = replay(rules=False)
assert result["failed"] == 2 and " at /at" in text
result, text = replay(writes=False)
assert result["passed"] == 2 and sum(result["skipped"].values()) == 2, text
result, _ = replay("price", "--include-bodies")
failure = result["failures"][0]
old, new = (json.loads(base64.b64decode(failure[k + "_base64"])) for k in ("recorded", "actual"))
assert round(new["total"] - old["total"], 2) == 0.01
print("PASS accepted differences, write protection and opt-in bodies")

seen = []
with serve(lambda r, b: (seen.append(r.headers.get_all("Authorization")), (200, {}, b'{"ok":true}'))[1]) as url:
    health = os.path.join(TMP, "health.jsonl")
    with open(health, "w") as f:
        f.write(next(l for l in raw.splitlines() if "/health" in l))
    run = [os.path.join(BIN, "switchyard-replay"), "run", "--recordings"]
    done = subprocess.run([*run, health, "--target", url, "--settle-ms", "0",
                           "--header", "Authorization: Bearer test"], capture_output=True, text=True, timeout=20)
    assert done.returncode == 0 and seen == [["Bearer test"]], done
    for args, error in [
        ([health], "--target is required"),
        ([health, "--target", url + "/path"], "must be an origin"),
        ([RECORDINGS, "--target", url], "--upstream tax=ADDRESS"),
        ([RULES, "--target", url], "rules.json:1"),
        ([health, "--target", url, "--rules", RULES, "--entry", "other"], "unknown hop"),
        ([health, "--target", url, "--nope"], "unknown option --nope"),
    ]:
        done = subprocess.run([*run, *args], capture_output=True, text=True, timeout=20)
        assert done.returncode == 2 and error in done.stderr, (args, done)
print("PASS test credentials and setup errors")

# A service that goes away must fail the run, not pass it.
def vanish(request, body):
    request.connection.close()
    raise ConnectionError
with serve(vanish) as url:
    done = subprocess.run([*run, health, "--target", url], capture_output=True, text=True, timeout=20)
    assert done.returncode == 1 and "no response" in done.stdout, done
print("PASS lost responses fail the run")
