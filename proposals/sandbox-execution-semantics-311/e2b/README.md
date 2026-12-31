# The seven scenarios on E2B

One of the providers for the [validation matrix](../../sandbox-execution-semantics-311.md#cross-provider-validation): [E2B](https://e2b.dev), a hosted sandbox service, through its Python client 2.68.0. Carroll Guertin wrote this harness and doesn't work for E2B. He maintains [plimsoll](../plimsoll/README.md), another provider in the matrix, which can also use E2B underneath. An independent rerun is welcome.

No specification change here. Names under `experiment.sandbox.` are scratch names for this test, not proposals.

## How each run is described

One execution is one attempt to run a command in a sandbox. The harness writes down three views and keeps them apart:

- **client**: what the published Python client alone can say. This is what goes on the span.
- **witness**: a start line and an end line the command writes to a file in the sandbox, read back over another connection.
- **E2B's log**: when each sandbox was created and killed, and why.

The witness is weaker than the Docker view in the plimsoll test. The command writes it, E2B carries it, and it can't be read once the sandbox is gone.

## Results

Two runs, same outcomes.

| Scenario | Case | Did it run? (client) | How the client knows | Asked again by process ID | Witness |
| --- | --- | --- | --- | --- | --- |
| Successful execution | prints a line | yes, success | provider's answer | | exit 0 |
| Nonzero exit | exits 7 | yes, exit 7 | provider's answer | | exit 7 |
| Timeout | the client's connection has a 1 s limit | **started, end unknown** | process ID | exit -1, `signal: killed` | start line only |
| Timeout | the sandbox's lifetime ends mid-run | **started, end unknown** | process ID | | sandbox gone; E2B's log says `timeout` |
| Pre-dispatch refusal | bad request | no | client refused it | | no file |
| Pre-dispatch refusal | no such sandbox template | no | no sandbox was made | | no sandbox |
| Post-dispatch interruption | the sandbox is killed mid-run | **started, end unknown** | process ID | | sandbox gone; E2B's log says `request` |
| Post-dispatch interruption | the connection drops mid-run | **started, end unknown** | process ID | exit 5 | exit 5 |
| Post-dispatch interruption | the run finishes, its answer is lost | **started, end unknown** | process ID | exit 6 | exit 6 |
| Multiple executions/retry | one attempt on a dead sandbox, then two on a live one | **unknown**, yes, yes | nothing, then provider's answers | | sandbox gone, exit 0, exit 0 |
| Missing observation | the run succeeds, the span export fails | yes, success | provider's answer | | exit 0 |
| Missing observation | the connection was already down | **unknown** | nothing | | no file |

## What it shows

- **There's a state between "never ran" and "finished".** E2B's client gets a process ID before it gets the result. When the result is lost after that, the client knows the command started and doesn't know how it ended.
- **Unknown can become known later.** Asking again with the process ID gave the real ending in all three cases where the sandbox was still alive. The harness puts that answer on a span of its own, linked to the attempt, so the attempt keeps what was known at the time.
- **The error type doesn't say whether the code ran.** `SandboxNotRunningException` covered a command that never started and one killed halfway. `SandboxUnreachableException` covered a command that was never sent and one that finished with exit 6.
- **A process ID isn't enough on its own.** Different sandboxes gave the same number, so it needs the sandbox's ID beside it.

## Beside plimsoll

What the two harnesses saw:

| | plimsoll 0.39.1 | E2B client 2.68.0 |
| --- | --- | --- |
| How the client knows a command never ran | an explicit refusal mark, or the client never sent it | its own argument check, or no sandbox was made |
| Hears "it started" before the result | no | yes, a process ID |
| Can ask again after a lost answer | no, for a one-time run | yes, in the three cases tried |
| A hash of the run's record with the result | yes | none seen |

## What it can't show

- A full account and a failure of E2B's own service weren't tested.
- How long a finished command's ending can still be asked for. It worked about two seconds later. Nothing longer was tried.
- The lost answer is encrypted, so the harness can't read what it dropped. It checks that something was held back and that the command had already finished.
- After an error, E2B's client checks whether the sandbox is alive, and that can change the error type. The harness lets that check through in one case and blocks it in others.
- One account, the default sandbox, shell commands only.
- The times are from one laptop to a hosted service. Don't compare them across providers.

## Run it

You need an E2B key. The kept runs used Python 3.12.3 and took about 45 seconds each.

It starts real, billed sandboxes: three per run. The harness stops at four, each with a 90 second life, which is about one cent at E2B's listed prices on 2026-12-30.

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
E2B_API_KEY=... .venv/bin/python harness.py --out out
```

It exits 0 only if all 14 cases match the expected outcomes in `EXPECTED`.

## Files

`results/run1` and `results/run2`: `rows.json` has every case with the client's view and the witness, `e2b-events.json` E2B's log, `spans.json` the telemetry, `faults.json` the harness's own checks.
