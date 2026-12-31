#!/usr/bin/env python3
"""Lost answers again, in a plimsoll session instead of a one-time run (OpenTelemetry semantic-conventions-genai issue 311).

    python3 sessions.py --plimsolld PATH --out DIR

A session is one sandbox kept for many calls. In each case worker A opens one and saves its place in a store, a call's
answer never arrives, and worker B (a new client, sharing only the store) takes the session over and is told what became
of that call. Free and local: docker, plimsoll-client and harness.py beside this file. It starts and stops its own daemon.

What really happened is read apart from plimsoll's answer: the code appends "begin" and "end" to a file, and docker exec
reads that file. EXPECTED is checked at the end; the exit code is 0 only when every case matches it.
"""

import argparse
import http.client
import http.server
import json
import pathlib
import secrets
import subprocess
import threading
import time

from harness import Daemon
from plimsoll_client import Client, MemoryCheckpointStore, PlimsollError

PORT, NAME = 18749, "sessions-test"
CODE = """const fs=require('fs');fs.appendFileSync('/work/ran.txt','begin\\n');
const t=Date.now();while(Date.now()-t<%d);
fs.appendFileSync('/work/ran.txt','end\\n');console.log('charged once');process.exit(%d)"""

# case: (what worker A hears, what worker B learns, exit code, output, what the file says)
EXPECTED = {
    "the answer arrives (control)": ("answer", "nothing lost", 0, "charged once\n", "begin end"),
    "the run finishes, its answer is lost": (
        "TransportError, may have run",
        "answered",
        0,
        "charged once\n",
        "begin end",
    ),
    "the run fails with 7, its answer is lost": (
        "TransportError, may have run",
        "answered",
        7,
        "charged once\n",
        "begin end",
    ),
    "the client stops waiting (1 s)": (
        "RequestTimeoutError, may have run",
        "unanswered: canceled",
        None,
        None,
        "begin",
    ),
    "the daemon is killed mid-run": ("TransportError, may have run", "refused: not_found", None, None, "begin end"),
}


class Proxy(http.server.ThreadingHTTPServer):
    """Passes every request on. While armed, it takes the whole answer to a session call and drops it."""

    def __init__(self):
        self.armed, self.dropped = False, []
        super().__init__(("127.0.0.1", 0), Pass)
        self.url = f"http://127.0.0.1:{self.server_address[1]}"
        threading.Thread(target=self.serve_forever, daemon=True).start()


class Pass(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # the client reads no other

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        up = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
        up.request("POST", self.path, body, dict(self.headers))
        answer = up.getresponse()
        data = answer.read()
        self.close_connection = True
        if self.server.armed and self.path.endswith("/SessionRun"):
            self.server.dropped.append({"status": answer.status, "bytes": len(data)})
            return
        self.send_response(answer.status)
        for k, v in answer.getheaders():
            if k.lower() not in ("connection", "transfer-encoding", "content-length", "date"):
                self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def containers():
    return set(
        subprocess.run(
            ["docker", "ps", "-q", "--no-trunc", "--filter", "name=plsm-session-"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split()
    )


def marks(container):
    """What the code itself wrote, read by docker and not by plimsoll."""
    r = subprocess.run(["docker", "exec", container, "cat", "/work/ran.txt"], capture_output=True, text=True)
    return " ".join(r.stdout.split()) if r.returncode == 0 else f"unreadable: {r.stderr.strip()}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--plimsolld", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    token, rows, faults = secrets.token_hex(24), [], []

    def daemon(name):
        d = Daemon(
            a.plimsolld,
            out,
            name,
            PORT,
            PLIMSOLL_TOKEN=token,
            SANDBOX_MAX_SESSIONS="6",
            SANDBOX_MAX_CONCURRENT="8",
            SANDBOX_PER_KEY_CONCURRENT="8",
        )
        d.ready()
        return d

    def worker(url=None, **kw):
        return Client(url or d.url, token, daemon_name=NAME, **kw)

    d, left = daemon("first"), set()
    proxy = Proxy()
    try:

        def case(name, spin=0, code=0, url=None, wait=60.0, during=None):
            store, before = MemoryCheckpointStore(), containers()
            worker().open_session(checkpoint_store=store, checkpoint_key=name)
            (box,) = containers() - before
            left.add(box)
            sender = worker(url, request_timeout=wait).attach_session(name, store=store)
            row = {"case": name, "container": box[:12], "exit_code": None, "stdout": None}
            proxy.armed = url is not None
            if during:
                threading.Thread(target=during, args=(box,), daemon=True).start()
            sent = time.monotonic()
            try:
                r = sender.run_javascript(CODE % (spin, code), timeout=20.0)
                row.update(worker_a="answer", exit_code=r.exit_code, stdout=r.stdout.decode())
            except PlimsollError as e:
                row["worker_a"] = f"{type(e).__name__}, {'did not run' if e.not_dispatched else 'may have run'}"
            row["a_waited_ms"] = round((time.monotonic() - sent) * 1000)
            proxy.armed = False
            if wait < spin / 1000:
                time.sleep(spin / 1000)  # past the moment the code would have written "end", had it been left running
            row["file"] = marks(box)
            rows.append(row)
            return row, store, box

        def take_over(row, store, box):
            asked = time.monotonic()
            try:
                b = worker().attach_session(row["case"], store=store)
            except PlimsollError as e:
                row["worker_b"] = f"refused: {e.code}"
                return
            row["asked_ms"] = round((time.monotonic() - asked) * 1000)
            lost = b.lost_call
            if lost is None:
                row["worker_b"] = "nothing lost"
            else:
                row["worker_b"] = f"unanswered: {lost.record.unanswered}" if lost.record.unanswered else "answered"
                row["lost_record_sha256"] = lost.record.sha256
                if lost.answer:
                    row.update(exit_code=lost.answer.exit_code, stdout=lost.answer.stdout.decode())
                b.resolve_lost_call()
            # The session goes on: the next call reads the same file, so it also says that nothing ran twice.
            row["next_call_reads"] = " ".join(
                b.run_javascript("console.log(require('fs').readFileSync('/work/ran.txt','utf8'))")
                .stdout.decode()
                .split()
            )
            b.close()

        take_over(*case("the answer arrives (control)"))
        take_over(*case("the run finishes, its answer is lost", url=proxy.url))
        take_over(*case("the run fails with 7, its answer is lost", code=7, url=proxy.url))
        take_over(*case("the client stops waiting (1 s)", spin=4000, wait=1.0))

        def kill(box):
            end = time.monotonic() + 10
            while marks(box) != "begin" and time.monotonic() < end:
                time.sleep(0.05)
            if marks(box) == "begin":  # else the daemon lives, and the wait below fails
                d.proc.kill()

        row, store, box = case("the daemon is killed mid-run", spin=3000, during=kill)
        d.proc.wait(20)
        end = time.monotonic() + 10
        while marks(box) == "begin" and time.monotonic() < end:
            time.sleep(0.1)
        row["file"] = marks(box)
        d = daemon("second")
        take_over(row, store, box)

        for r in rows:
            got = (r["worker_a"], r["worker_b"], r["exit_code"], r["stdout"], r["file"])
            if got != EXPECTED[r["case"]]:
                faults.append(f"{r['case']}: {got}")
            if not r["worker_b"].startswith("refused") and r.get("next_call_reads") != r["file"]:
                faults.append(f"{r['case']}: the next call read {r.get('next_call_reads')}")
            print(
                " | ".join(
                    map(
                        str,
                        (
                            r["case"],
                            r["worker_a"],
                            r["worker_b"],
                            r["exit_code"],
                            repr(r["stdout"]),
                            r["file"],
                            r["a_waited_ms"],
                        ),
                    )
                )
            )
        if (
            [r["case"] for r in rows] != list(EXPECTED)
            or [x["status"] for x in proxy.dropped] != [200, 200]
            or not all(x["bytes"] for x in proxy.dropped)
        ):
            faults.append(f"cases {[r['case'] for r in rows]}, dropped {proxy.dropped}")
        (out / "rows.json").write_text(
            json.dumps({"rows": rows, "answers_dropped": proxy.dropped, "faults": faults}, indent=1)
        )
        print("faults:", faults or "none")
        if faults:
            raise SystemExit(1)
    finally:
        proxy.shutdown()
        d.stop()
        for c in left & containers():  # the killed daemon's own; every other session was closed
            subprocess.run(["docker", "rm", "-f", c], capture_output=True)


if __name__ == "__main__":
    main()
