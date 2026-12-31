#!/usr/bin/env python3
"""The seven scenarios of ../../sandbox-execution-semantics-311.md (issue 311), run on plimsoll.

    python3 harness.py --plimsolld PATH --out DIR

Needs plimsoll-client and opentelemetry-sdk (requirements.txt), docker, and a plimsolld binary. Free, local, harmless
snippets. It starts its own daemons on loopback ports and stops them.

Each execution is described three ways, kept apart on purpose:
  client    what the published client alone can say (this becomes the span)
  daemon    the daemon's own log line, joined by the trace ID the client sent
  docker    docker's event log: which containers really started and how they ended
A client is not independent proof of what happened in a sandbox. A container belongs to the call during which it
started; the calls are arranged so that is exactly one, and the harness stops if it is not. EXPECTED is checked at the end.

The span attributes under "experiment.sandbox." are this experiment's scratch names, not proposed names.

The scenarios under reference/ run a library against a mock server and check its telemetry against a convention. There is
no sandbox convention to check against yet, so this runs a real provider and records what it can and cannot show.
"""

import argparse
import http.client
import json
import os
import pathlib
import socket
import subprocess
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from plimsoll_client import Client, PlimsollError

X = "experiment.sandbox."


class DeadExporter(SpanExporter):
    """A telemetry backend that is down."""

    def __init__(self):
        self.lost = []

    def export(self, spans):
        self.lost += [json.loads(s.to_json()) for s in spans]
        return SpanExportResult.FAILURE

    def shutdown(self):
        pass


class Daemon:
    def __init__(self, binary, out, name, port, **settings):
        self.url = f"http://127.0.0.1:{port}"
        self.log = pathlib.Path(out, f"daemon-{name}.log")
        env = {
            "PATH": os.environ["PATH"],
            "HOME": os.environ["HOME"],
            "SANDBOX_PROVIDER": "docker",
            "PLIMSOLL_INSECURE": "1",
            "PLIMSOLL_ADDR": f"127.0.0.1:{port}",
            "SANDBOX_RATE_PER_MIN": "0",
            "PLIMSOLL_METRICS_ADDR": "off",
            **settings,
        }
        self.proc = subprocess.Popen([binary], env=env, stdout=self.log.open("w"), stderr=subprocess.STDOUT)

    def ready(self, budget=60):
        end = time.monotonic() + budget
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                break
            try:
                if urllib.request.urlopen(self.url + "/readyz", timeout=5).status == 200:
                    return
            except OSError:
                time.sleep(0.2)
        raise SystemExit(f"daemon not ready: {self.log.read_text()[-2000:]}")

    def lines(self, trace_id):
        found = []
        for line in self.log.read_text().splitlines():
            if trace_id in line:
                found.append(json.loads(line))
        return found

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(20)


class LosesTheAnswer(threading.Thread):
    """A proxy that delivers one request, waits for the whole answer, and drops it: the run finished, the caller never hears."""

    def __init__(self, port):
        super().__init__(daemon=True)
        self.upstream, self.listener, self.answer_bytes = port, socket.create_server(("127.0.0.1", 0)), 0
        self.status = None
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"

    def run(self):
        caller, _ = self.listener.accept()
        with caller, socket.create_connection(("127.0.0.1", self.upstream)) as up:
            up.settimeout(20)
            threading.Thread(target=self.forward, args=(caller, up), daemon=True).start()
            answer = http.client.HTTPResponse(up)  # reads the whole answer, or raises
            answer.begin()
            self.status, self.answer_bytes = answer.status, len(answer.read())
            caller.shutdown(socket.SHUT_RDWR)

    @staticmethod
    def forward(caller, up):
        try:
            while data := caller.recv(65536):
                up.sendall(data)
        except OSError:
            pass


class Harness:
    def __init__(self, exporter):
        self.provider = TracerProvider()
        self.provider.add_span_processor(SimpleSpanProcessor(exporter))
        self.tracer = self.provider.get_tracer("sandbox-311")
        self.rows = []

    def tool_call(self, scenario, call_id):
        return self.tracer.start_as_current_span(
            "execute_tool run_code",
            attributes={
                "gen_ai.operation.name": "execute_tool",
                "gen_ai.tool.name": "run_code",
                X + "tool_call": call_id,
                X + "scenario": scenario,
            },
        )

    def execute(self, scenario, case, daemon, code, url=None, request_timeout=60.0, **kw):
        """One execution under the current tool call, described from what the client returned or raised and nothing else."""
        with self.tracer.start_as_current_span("sandbox execution", kind=trace.SpanKind.CLIENT) as span:
            c = span.get_span_context()
            ref = f"{c.trace_id:032x}-{c.span_id:016x}"
            row = {
                "scenario": scenario,
                "case": case,
                "tool_call": c.trace_id and f"{span.parent.span_id:016x}",
                "correlation_id": ref,
                "record_sha256": None,
                "exit_code": None,
                "provider_ms": None,
            }
            row["began"], begin = time.time(), time.monotonic()
            try:
                r = Client(url or daemon.url, request_timeout=request_timeout).run_javascript(code, trace_id=ref, **kw)
                row.update(
                    outcome="timed_out" if r.timed_out else "success" if r.exit_code == 0 else "nonzero_exit",
                    basis="provider answer",
                    exit_code=r.exit_code,
                    provider_ms=r.duration_ms,
                    record_sha256=r.record.sha256,
                    request_sha256=r.record.request_sha256,
                    software=r.software_identity,
                    isolation=r.isolation,
                    error=None,
                )
            except PlimsollError as e:
                refused = e.not_dispatched is not None
                # Only the client's explicit mark decides. A mark with no HTTP status is the client's own: it never sent the request.
                basis = (
                    ("provider refusal mark" if e.http_status else "client: request never sent") if refused else "none"
                )
                row.update(
                    outcome="refused_before_dispatch" if refused else "unknown",
                    basis=basis,
                    reason=e.not_dispatched,
                    error=type(e).__name__,
                    code=e.code,
                )
            row["client_ms"], row["ended"] = round((time.monotonic() - begin) * 1000), time.time()
            for k in ("outcome", "basis", "record_sha256", "provider_ms", "client_ms", "reason"):
                if row.get(k) is not None:
                    span.set_attribute(X + k, row[k])
            if row["exit_code"] is not None:
                span.set_attribute("process.exit.code", row["exit_code"])
            if row["outcome"] != "success":
                span.set_attribute("error.type", row["error"] or row["outcome"])
                span.set_status(trace.StatusCode.ERROR)
        row["daemon"] = daemon
        self.rows.append(row)
        return row


def docker_events(since):
    text = subprocess.run(
        [
            "docker",
            "events",
            "--since",
            str(since),
            "--until",
            str(time.time()),
            "--filter",
            "type=container",
            "--format",
            "{{json .}}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [e for e in map(json.loads, text.splitlines()) if e["Action"] in ("start", "kill", "die")]


def containers(events):
    """{container id: when it started, how it ended}, of plimsoll's containers alone."""
    found = {}
    for e in events:
        at, a = e["timeNano"] / 1e9, e["Actor"]["Attributes"]
        if e["Action"] == "start" and a.get("name", "").startswith("crsbx-") and "smoke" not in a["name"]:
            found[e["Actor"]["ID"]] = {
                "name": a["name"],
                "started": at,
                "killed": None,
                "ended": None,
                "exit_code": None,
            }
        elif e["Actor"]["ID"] in found:
            c = found[e["Actor"]["ID"]]
            if e["Action"] == "kill":
                c["killed"] = at
            else:
                c.update(ended=at, exit_code=int(a["exitCode"]))
    return found


def wait_for_start(since, budget=15):
    """The one container started since then, waited for: a fixed sleep would only guess that it runs."""
    end = time.monotonic() + budget
    while time.monotonic() < end:
        if found := containers(docker_events(since)):
            return found
        time.sleep(0.05)
    raise SystemExit("no container started")


# case: (outcome, the container's exit code, or None when no container may start)
EXPECTED = {
    "prints a line": ("success", 0),
    "exits 7": ("nonzero_exit", 7),
    "the sandbox's own limit (1 s)": ("timed_out", 137),
    "the client stops waiting (1 s)": ("unknown", 137),
    "asks for a VM, daemon has containers": ("refused_before_dispatch", None),
    "bad request caught by the client": ("refused_before_dispatch", None),
    "holds the only place": ("success", 0),
    "no free place": ("refused_before_dispatch", None),
    "same request sent again after the refusal": ("success", 0),
    "same request a second time on purpose": ("success", 0),
    "the daemon is killed mid-run": ("unknown", 0),
    "the run finishes, its answer is lost": ("unknown", 0),
    "the run succeeds, the span is lost": ("success", 0),
    "no daemon answers at all": ("refused_before_dispatch", None),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--plimsolld", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    main_d = Daemon(a.plimsolld, out, "main", 18746, SANDBOX_MAX_CONCURRENT="4", SANDBOX_PER_KEY_CONCURRENT="4")
    small = Daemon(a.plimsolld, out, "one-place", 18747, SANDBOX_MAX_CONCURRENT="1", SANDBOX_PER_KEY_CONCURRENT="1")
    doomed = Daemon(a.plimsolld, out, "killed", 18748)
    daemons = [main_d, small, doomed]
    try:
        for d in daemons:
            d.ready()
        spans = InMemorySpanExporter()
        h = Harness(spans)
        since = time.time()

        def one(scenario, case, daemon, code, on=h, **kw):
            with on.tool_call(scenario, case):
                on.execute(scenario, case, daemon, code, **kw)

        spin = "const t=Date.now();while(Date.now()-t<%d);console.log('done')"
        one("1 success", "prints a line", main_d, "console.log('ok')")
        one("2 nonzero exit", "exits 7", main_d, "process.exit(7)")
        one("3 timeout", "the sandbox's own limit (1 s)", main_d, spin % 30000, timeout=1.0)
        one("3 timeout", "the client stops waiting (1 s)", main_d, spin % 3000, timeout=10.0, request_timeout=1.0)
        one(
            "4 refused before dispatch",
            "asks for a VM, daemon has containers",
            main_d,
            "console.log('no')",
            minimum_isolation="vm",
        )
        one("4 refused before dispatch", "bad request caught by the client", main_d, "")

        # Another caller's run takes the only place; then one tool call is refused, tries again, and runs once more.
        with ThreadPoolExecutor(1) as pool:
            begin = time.time()
            holder = pool.submit(
                one, "4 refused before dispatch", "holds the only place", small, spin % 2500, timeout=10.0
            )
            wait_for_start(begin)
            with h.tool_call("6 several executions", "refused, again, twice"):
                h.execute("4 refused before dispatch", "no free place", small, "console.log('again')")
                holder.result()
                h.execute(
                    "6 several executions", "same request sent again after the refusal", small, "console.log('again')"
                )
                h.execute(
                    "6 several executions", "same request a second time on purpose", small, "console.log('again')"
                )

        # The daemon is killed only once its container is seen running.
        with ThreadPoolExecutor(1) as pool:
            begin = time.time()
            call = pool.submit(
                one, "5 interrupted after dispatch", "the daemon is killed mid-run", doomed, spin % 4000, timeout=10.0
            )
            wait_for_start(begin)
            time.sleep(0.5)
            daemon_killed = time.time()
            doomed.proc.kill()
            doomed.proc.wait()
            call.result()
        proxy = LosesTheAnswer(18746)
        proxy.start()
        one(
            "5 interrupted after dispatch",
            "the run finishes, its answer is lost",
            main_d,
            "console.log('ok')",
            url=proxy.url,
        )
        proxy.join(10)

        dead = DeadExporter()
        lost = Harness(dead)
        one("7 missing observation", "the run succeeds, the span is lost", main_d, "console.log('ok')", on=lost)
        one("7 missing observation", "no daemon answers at all", doomed, "console.log('ok')")

        end = time.monotonic() + 15
        while any(c["ended"] is None for c in containers(docker_events(since)).values()) and time.monotonic() < end:
            time.sleep(0.2)
        found, rows, faults = containers(docker_events(since)), h.rows + lost.rows, []
        for r in rows:
            r["daemon_log"] = r.pop("daemon").lines(r["correlation_id"])
            r["containers"] = [c for c in found.values() if r["began"] <= c["started"] <= r["ended"]]
            got = (r["outcome"], [c["exit_code"] for c in r["containers"]])
            outcome, code = EXPECTED[r["case"]]
            if got != (outcome, [] if code is None else [code]):
                faults.append(f"{r['case']}: {got}")
        if sum(len(r["containers"]) for r in rows) != len(found) or len(rows) != len(EXPECTED):
            faults.append(f"{len(found)} containers and {len(rows)} calls do not pair up")
        cut = next(r for r in rows if r["case"] == "the daemon is killed mid-run")["containers"]
        if not (cut and cut[0]["started"] < daemon_killed < cut[0]["ended"] and cut[0]["killed"] is None):
            faults.append("the killed daemon's container did not outlive it")
        if proxy.status != 200 or not proxy.answer_bytes:
            faults.append(f"the proxy held no whole answer: {proxy.status}")
        kept = [json.loads(s.to_json()) for s in spans.get_finished_spans()]
        dark = {f"{r['correlation_id'].split('-')[1]}" for r in lost.rows}
        if not dark <= {s["context"]["span_id"][2:] for s in dead.lost} or dark & {
            s["context"]["span_id"][2:] for s in kept
        }:
            faults.append("the lost span was not the lost one")
        (out / "rows.json").write_text(json.dumps(rows, indent=1))
        (out / "spans.json").write_text(
            json.dumps({"exported": kept, "refused_by_the_dead_exporter": dead.lost}, indent=1)
        )
        (out / "faults.json").write_text(
            json.dumps(
                {
                    "daemon_killed": daemon_killed,
                    "answer_dropped": {"status": proxy.status, "bytes": proxy.answer_bytes},
                    "faults": faults,
                },
                indent=1,
            )
        )
        for r in rows:
            print(
                r["case"],
                "|",
                r["outcome"],
                r.get("reason") or "",
                r["error"] or "",
                "| client",
                r["client_ms"],
                "ms, provider",
                r["provider_ms"],
                "ms |",
                [(c["exit_code"], round(c["ended"] - c["started"], 2)) for c in r["containers"]],
            )
        print(
            "container outlived the daemon by",
            round(cut[0]["ended"] - daemon_killed, 2),
            "s;",
            "faults:",
            faults or "none",
        )
        if faults:
            raise SystemExit(1)
    finally:
        for d in daemons:
            d.stop()


if __name__ == "__main__":
    main()
