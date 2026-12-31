#!/usr/bin/env python3
"""The seven scenarios of ../../sandbox-execution-semantics-311.md (issue 311), run on E2B.

    E2B_API_KEY=... python3 harness.py --out DIR

Needs requirements.txt and an E2B key. It starts real, billed sandboxes: at most MAX_SANDBOXES, each ended by E2B itself
after LIFETIME seconds, so one run cannot cost more than about a cent (WORST_CASE_USD). The code is harmless and offline.

One execution is one command in a sandbox. Each is described three ways, kept apart on purpose:
  client    what the published client alone can say (this becomes the span)
  witness   a start line and an end line the command writes inside the sandbox, read back over another connection
  e2b       E2B's own event log for the sandbox: created, killed and why. It doesn't list commands
The witness is written by the sandboxed code and read through E2B, so it isn't independent of either. EXPECTED is checked
at the end.

The span attributes under "experiment.sandbox." are this experiment's scratch names, not proposed names.
"""

import argparse
import json
import os
import pathlib
import socket
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from e2b import (
    CommandExitException,
    InvalidArgumentException,
    Sandbox,
    SandboxException,
    SandboxNotFoundException,
    SandboxNotRunningException,
)
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

X = "experiment.sandbox."
MAX_SANDBOXES, LIFETIME, VCPU, MEMORY_MB = 4, 90, 2, 512
# At the rates on e2b.dev/pricing on 2026-12-30, per vCPU second and per GiB second.
WORST_CASE_USD = (
    MAX_SANDBOXES * LIFETIME * (VCPU * 0.000014 + MEMORY_MB / 1024 * 0.0000045)
)


class DeadExporter(SpanExporter):
    """A telemetry backend that is down."""

    def __init__(self):
        self.lost = []

    def export(self, spans):
        self.lost += [json.loads(s.to_json()) for s in spans]
        return SpanExportResult.FAILURE

    def shutdown(self):
        pass


class Network(threading.Thread):
    """An HTTP CONNECT proxy between one client and E2B, so its connection can be held or cut. It can't read the traffic."""

    def __init__(self):
        super().__init__(daemon=True)
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        self.open, self.flowing, self.pairs = True, threading.Event(), []
        self.held_bytes = 0
        self.flowing.set()
        self.start()

    def run(self):
        while True:
            caller, _ = self.listener.accept()
            threading.Thread(target=self.tunnel, args=(caller,), daemon=True).start()

    def tunnel(self, caller):
        head = b""
        while b"\r\n\r\n" not in head:
            if not (data := caller.recv(4096)):
                return caller.close()
            head += data
        if not self.open:
            return caller.close()
        host, port = head.split()[1].decode().rsplit(":", 1)
        up = socket.create_connection((host, int(port)), 10)
        up.settimeout(None)
        self.pairs.append((caller, up))
        caller.sendall(b"HTTP/1.1 200 OK\r\n\r\n")
        threading.Thread(target=self.copy, args=(caller, up, None), daemon=True).start()
        self.copy(up, caller, self.flowing)

    def copy(self, a, b, gate):
        try:
            while data := a.recv(65536):
                if gate and not gate.is_set():
                    self.held_bytes += len(data)
                    gate.wait()
                b.sendall(data)
        except OSError:
            pass

    def hold(self):
        """Answers stop arriving; requests still go out."""
        self.flowing.clear()

    def cut(self, stay_down):
        self.open = not stay_down
        for pair in self.pairs:
            for s in pair:
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        self.pairs = []
        self.flowing.set()


ENDS = {}


def reach(sandbox_id, **kw):
    """A connection of its own to a running sandbox. Connecting can extend a sandbox's life, so ask only for what is left."""
    left = int(ENDS[sandbox_id] - time.monotonic())
    if left < 1:
        raise SandboxNotRunningException("past the lifetime this run gave it")
    return Sandbox.connect(sandbox_id, timeout=left, **kw)


class Sandboxes:
    """Every sandbox of the run, counted against the limit and killed at the end."""

    def __init__(self):
        self.asked, self.made = 0, []

    def create(self, template=None, lifetime=LIFETIME):
        if self.asked >= MAX_SANDBOXES or lifetime > LIFETIME:
            raise SystemExit("over the run's own spending limit")
        self.asked += 1
        s = Sandbox.create(
            template,
            timeout=lifetime,
            allow_internet_access=False,
        )
        self.made.append(s.sandbox_id)
        ENDS[s.sandbox_id] = time.monotonic() + lifetime
        size = s.get_info()
        if size.cpu_count > VCPU or size.memory_mb > MEMORY_MB:
            raise SystemExit("a bigger sandbox than the spending limit counts on")
        return s

    def kill_all(self):
        failed = []
        for i in self.made:
            try:
                Sandbox.kill(i)  # False when it's already gone
            except Exception as e:  # noqa: BLE001 one failure must not leave the others running
                failed.append(f"{i}: {type(e).__name__}")
        return failed


def witnessed(ref, code):
    w = f"/tmp/witness-{ref}"
    return f"echo start $(date +%s.%N) > {w}; ( {code} ); c=$?; echo end $(date +%s.%N) $c >> {w}; exit $c"


def witness(sandbox_id, ref):
    """What the command left behind, over a connection of its own. A failed read is never taken for "nothing there"."""
    try:
        box = reach(sandbox_id)
        if not box.files.exists(f"/tmp/witness-{ref}"):
            return {"file": "none"}
        lines = [x.split() for x in box.files.read(f"/tmp/witness-{ref}").splitlines()]
    except (SandboxNotFoundException, SandboxNotRunningException):
        return {"file": "sandbox gone"}
    found = {
        "file": "read",
        "started": float(lines[0][1]),
        "ended": None,
        "exit_code": None,
    }
    if len(lines) > 1:
        found.update(ended=float(lines[1][1]), exit_code=int(lines[1][2]))
    return found


def wait_for(sandbox_id, ref, key, budget=15):
    end = time.monotonic() + budget
    while time.monotonic() < end:
        if (w := witness(sandbox_id, ref)).get(key):
            return w
        time.sleep(0.2)
    raise SystemExit(f"the command never wrote its {key} line")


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

    def execute(
        self, scenario, case, get_sandbox, code, during=None, ask_again_after=None, **kw
    ):
        """One execution under the current tool call, described from what the client returned or raised and nothing else.

        The command is started and then waited for, so the client hears "started" (a process ID) before the result.
        """
        with self.tracer.start_as_current_span(
            "sandbox execution", kind=trace.SpanKind.CLIENT
        ) as span:
            c = span.get_span_context()
            ref = f"{c.trace_id:032x}-{c.span_id:016x}"
            row = {
                "scenario": scenario,
                "case": case,
                "tool_call": f"{span.parent.span_id:016x}",
                "correlation_id": ref,
                "sandbox_id": None,
                "pid": None,
                "exit_code": None,
                "error": None,
            }
            helper, started = None, threading.Event()
            begin = time.monotonic()
            try:
                sandbox = get_sandbox()
                row["sandbox_id"] = sandbox.sandbox_id
                if during:
                    helper = ThreadPoolExecutor(1).submit(during, ref, started)
                handle = sandbox.commands.run(
                    witnessed(ref, code), background=True, **kw
                )
                row["pid"] = handle.pid
                started.set()
                row["exit_code"] = handle.wait().exit_code
            except CommandExitException as e:
                row["exit_code"] = e.exit_code
            except Exception as e:  # noqa: BLE001 whatever the client raises is the result
                row.update(
                    error=type(e).__name__,
                    http_status=getattr(e, "status_code", None),
                    message=str(e)[:300],
                    # The same type also carries the service's own answer, which arrives wrapped around a transport error.
                    refused_locally=isinstance(e, InvalidArgumentException)
                    and e.__context__ is None,
                )
                if e.__cause__ is not None:
                    row["cause"] = type(e.__cause__).__name__
            if row["error"] is None:
                outcome, basis = (
                    "success" if row["exit_code"] == 0 else "nonzero_exit",
                    "provider answer",
                )
            elif row["pid"]:
                outcome, basis = "started_end_unknown", "provider said it started"
            elif row["sandbox_id"] is None:
                outcome, basis = (
                    "refused_before_dispatch",
                    "no sandbox, so no command sent",
                )
            elif row.pop("refused_locally"):
                outcome, basis = (
                    "refused_before_dispatch",
                    "client refused the argument",
                )
            else:  # the documented meaning of the other types covers both "never sent" and "lost on the way"
                outcome, basis = "unknown", "none"
            row.pop("refused_locally", None)
            row.update(
                outcome=outcome,
                basis=basis,
                client_ms=round((time.monotonic() - begin) * 1000),
            )
            for k in (
                "outcome",
                "basis",
                "sandbox_id",
                "pid",
                "client_ms",
            ):
                if row.get(k) is not None:
                    span.set_attribute(X + k, row[k])
            if row["exit_code"] is not None:
                span.set_attribute("process.exit.code", row["exit_code"])
            if outcome != "success":
                span.set_attribute("error.type", row["error"] or outcome)
                span.set_status(trace.StatusCode.ERROR)
        if helper:
            row["fault"] = helper.result()
        if ask_again_after is not None:
            time.sleep(ask_again_after)
            self.ask_again(row, c)
        self.rows.append(row)
        return row

    def ask_again(self, row, attempt):
        """The same process, asked about over a new connection. A span of its own, linked to the attempt it's about."""
        with self.tracer.start_as_current_span(
            "sandbox execution lookup",
            kind=trace.SpanKind.CLIENT,
            links=[trace.Link(attempt)],
        ) as span:
            found = row["asked_again"] = {"exit_code": None, "error": None}
            try:
                handle = reach(row["sandbox_id"]).commands.connect(row["pid"])
                found["same_pid"] = handle.pid == row["pid"]
                found["exit_code"] = handle.wait().exit_code
            except CommandExitException as e:
                found.update(exit_code=e.exit_code, reason=e.error)
            except SandboxException as e:
                found.update(error=type(e).__name__, message=str(e)[:300])
                span.set_attribute("error.type", found["error"])
                span.set_status(trace.StatusCode.ERROR)
            span.set_attribute(X + "pid", row["pid"])
            if found["exit_code"] is not None:
                span.set_attribute("process.exit.code", found["exit_code"])


def event_log(sandbox_id):
    """E2B's lifecycle events for one sandbox, without the account's own IDs."""
    q = urllib.request.Request(
        f"https://api.e2b.app/events/sandboxes/{sandbox_id}?orderAsc=true&limit=100",
        headers={
            "X-API-Key": os.environ["E2B_API_KEY"],
            "User-Agent": "sandbox-311-harness",
        },
    )
    with urllib.request.urlopen(q, timeout=20) as r:
        events = json.load(r)
    return [
        {
            "type": e["type"],
            "timestamp": e["timestamp"],
            "kill_reason": (e.get("eventData") or {}).get("kill_reason"),
        }
        for e in events
    ]


# case: (outcome, exit code and error the client got, what the witness shows, what asking again gave)
EXPECTED = {
    "prints a line": ("success", 0, None, "exit 0", None),
    "exits 7": ("nonzero_exit", 7, None, "exit 7", None),
    "the client's connection has a 1 s limit": (
        "started_end_unknown",
        None,
        "TimeoutException",
        "start only",
        -1,
    ),
    "the sandbox's lifetime ends mid-run": (
        "started_end_unknown",
        None,
        "SandboxNotRunningException",
        "sandbox gone",
        None,
    ),
    "bad request": (
        "refused_before_dispatch",
        None,
        "InvalidArgumentException",
        "none",
        None,
    ),
    "no such sandbox template": (
        "refused_before_dispatch",
        None,
        "SandboxException",
        "no sandbox",
        None,
    ),
    "the sandbox is killed mid-run": (
        "started_end_unknown",
        None,
        "SandboxNotRunningException",
        "sandbox gone",
        None,
    ),
    "the connection drops mid-run": (
        "started_end_unknown",
        None,
        "ConnectError",
        "exit 5",
        5,
    ),
    "the run finishes, its answer is lost": (
        "started_end_unknown",
        None,
        "SandboxUnreachableException",
        "exit 6",
        6,
    ),
    "the sandbox is already gone": (
        "unknown",
        None,
        "SandboxNotRunningException",
        "sandbox gone",
        None,
    ),
    "same command sent to a live sandbox": ("success", 0, None, "exit 0", None),
    "same command a second time on purpose": ("success", 0, None, "exit 0", None),
    "the run succeeds, the span is lost": ("success", 0, None, "exit 0", None),
    "the connection is already down": (
        "unknown",
        None,
        "SandboxUnreachableException",
        "none",
        None,
    ),
}
KILLED = ["request", "request", "timeout"]


def seen(row):
    w = row["witness"]
    if w is None:
        return "no sandbox"
    if w["file"] != "read":
        return w["file"]
    return "start only" if w["ended"] is None else f"exit {w['exit_code']}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    out = pathlib.Path(ap.parse_args().out)
    out.mkdir(parents=True, exist_ok=True)
    print(f"at most {MAX_SANDBOXES} sandboxes of {LIFETIME} s: ${WORST_CASE_USD:.3f}")
    boxes, spans = Sandboxes(), InMemorySpanExporter()
    began = time.monotonic()
    try:
        h = Harness(spans)
        main_box = boxes.create()
        mid = main_box.sandbox_id

        def one(scenario, case, box, code, on=h, **kw):
            with on.tool_call(scenario, case):
                return on.execute(
                    scenario, case, box if callable(box) else lambda: box, code, **kw
                )

        def through(net):
            return reach(mid, proxy=net.url)

        one("1 success", "prints a line", main_box, "echo ok")
        one("2 nonzero exit", "exits 7", main_box, "exit 7")
        one(
            "3 timeout",
            "the client's connection has a 1 s limit",
            main_box,
            "sleep 3",
            timeout=1,
            ask_again_after=0,
        )
        one(
            "3 timeout",
            "the sandbox's lifetime ends mid-run",
            boxes.create(lifetime=6),
            "sleep 20",
            timeout=30,
        )
        one("4 refused before dispatch", "bad request", main_box, "echo no", shell=[])
        one(
            "4 refused before dispatch",
            "no such sandbox template",
            lambda: boxes.create(template="no-such-template-311", lifetime=10),
            "echo no",
        )

        doomed = boxes.create()

        def kill_it(ref, started):
            assert started.wait(15)
            wait_for(doomed.sandbox_id, ref, "started")
            Sandbox.kill(doomed.sandbox_id)

        one(
            "5 interrupted after dispatch",
            "the sandbox is killed mid-run",
            doomed,
            "sleep 20",
            during=kill_it,
            timeout=30,
        )

        cut = Network()

        def cut_it(ref, started):
            assert started.wait(15)
            before = witness(mid, ref)
            cut.cut(stay_down=False)
            return {"witness_just_before_the_cut": before}

        one(
            "5 interrupted after dispatch",
            "the connection drops mid-run",
            through(cut),
            "sleep 6; exit 5",
            during=cut_it,
            ask_again_after=2,
        )

        lossy = Network()

        def lose_it(ref, started):
            assert started.wait(15)
            lossy.hold()
            before = witness(mid, ref)
            wait_for(mid, ref, "ended")
            time.sleep(0.5)
            held = lossy.held_bytes
            lossy.cut(stay_down=True)
            return {
                "witness_when_the_hold_began": before,
                "bytes_held_back_and_dropped": held,
            }

        one(
            "5 interrupted after dispatch",
            "the run finishes, its answer is lost",
            through(lossy),
            "sleep 3; exit 6",
            during=lose_it,
            ask_again_after=2,
        )

        with h.tool_call("6 several executions", "one dead sandbox, two live attempts"):
            for case, box in (
                ("the sandbox is already gone", doomed),
                ("same command sent to a live sandbox", main_box),
                ("same command a second time on purpose", main_box),
            ):
                h.execute(
                    "6 several executions", case, lambda box=box: box, "echo again"
                )

        dead = DeadExporter()
        lost = Harness(dead)
        one(
            "7 missing observation",
            "the run succeeds, the span is lost",
            main_box,
            "echo ok",
            on=lost,
        )
        down = Network()
        unreachable = through(down)
        down.cut(stay_down=True)
        one(
            "7 missing observation",
            "the connection is already down",
            unreachable,
            "echo ok",
        )

        time.sleep(2)  # past the end of anything that ran on
        rows, faults = h.rows + lost.rows, []
        for r in rows:
            r["witness"] = (
                witness(r["sandbox_id"], r["correlation_id"])
                if r["sandbox_id"]
                else None
            )
        still = [p.pid for p in reach(mid).commands.list()]
        faults += boxes.kill_all()
        logs, end = {}, time.monotonic() + 20  # E2B's log can trail by a few seconds
        while time.monotonic() < end:
            logs = {i: event_log(i) for i in boxes.made}
            if all(any(e["kill_reason"] for e in v) for v in logs.values()):
                break
            time.sleep(1)
        else:
            faults.append("E2B's log never showed every sandbox killed")
        if (
            sorted(
                e["kill_reason"] for v in logs.values() for e in v if e["kill_reason"]
            )
            != KILLED
        ):
            faults.append("sandboxes killed for other reasons than expected")
        if still:
            faults.append(f"processes left: {still}")
        by_case = {r["case"]: r for r in rows}
        for case, key in (
            ("the connection drops mid-run", "witness_just_before_the_cut"),
            ("the run finishes, its answer is lost", "witness_when_the_hold_began"),
        ):
            w = by_case[case]["fault"][key]
            if w.get("started") is None or w["ended"] is not None:
                faults.append(f"{case}: the command wasn't mid-run: {w}")
        if not by_case["the run finishes, its answer is lost"]["fault"][
            "bytes_held_back_and_dropped"
        ]:
            faults.append("nothing was held back, so no answer was lost")
        for r in rows:
            again = r.get("asked_again") or {}
            got = (
                r["outcome"],
                r["exit_code"],
                r["error"],
                seen(r),
                again.get("error") or again.get("exit_code"),
            )
            if got != EXPECTED.get(r["case"]):
                faults.append(f"{r['case']}: {got}")
            print(
                r["case"],
                "|",
                *got,
                "|",
                r.get("fault") or "",
                again or "",
                "| pid",
                r["pid"],
                "|",
                r["client_ms"],
                "ms",
            )
        if sorted(r["case"] for r in rows) != sorted(EXPECTED):
            faults.append("not exactly the expected cases")
        kept = [json.loads(s.to_json()) for s in spans.get_finished_spans()]
        dark = {r["correlation_id"].split("-")[1] for r in lost.rows}
        if not dark <= {s["context"]["span_id"][2:] for s in dead.lost} or dark & {
            s["context"]["span_id"][2:] for s in kept
        }:
            faults.append("the lost span was not the lost one")
        for name, what in {
            "rows": rows,
            "spans": {"exported": kept, "refused_by_the_dead_exporter": dead.lost},
            "e2b-events": logs,
            "faults": {
                "processes_left": still,
                "seconds": round(time.monotonic() - began),
                "faults": faults,
            },
        }.items():
            (out / f"{name}.json").write_text(json.dumps(what, indent=1))
        for k, v in logs.items():
            print(
                k,
                [
                    (e["type"].split(".")[-1], e["kill_reason"])
                    for e in v
                    if not e["type"].endswith("updated")
                ],
            )
        print(
            "processes left:",
            still,
            "|",
            round(time.monotonic() - began),
            "s | faults:",
            faults or "none",
        )
        if faults:
            raise SystemExit(1)
    finally:
        if failed := boxes.kill_all():
            print("STILL RUNNING until their lifetime ends:", failed)


if __name__ == "__main__":
    main()
