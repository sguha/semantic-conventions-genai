# The seven scenarios on plimsoll

One of the providers for the [validation matrix](../../sandbox-execution-semantics-311.md#cross-provider-validation): [plimsoll](https://github.com/plimsollmark/plimsoll) 0.39.1, an open-source sandbox service, running snippets in Docker containers. Carroll Guertin maintains plimsoll and wrote this harness, so read it as a provider testing itself. An independent rerun is welcome.

No specification change here. Names under `experiment.sandbox.` are scratch names for this test, not proposals.

## How each one-time run is described

The harness writes down three views and keeps them apart:

- **client**: what the published Python client alone can say. This is what goes on the span.
- **daemon**: the service's own log line, found by the correlation ID the client sent.
- **docker**: which containers really started, and how they ended.

"Did it run?" below is the client's answer. The last column is what Docker saw.

## Results, one-time runs

Two runs, same outcomes.

| Scenario | Case | Did it run? (client) | How the client knows | Docker saw |
| --- | --- | --- | --- | --- |
| Successful execution | prints a line | yes, success | provider's answer | exit 0 |
| Nonzero exit | exits 7 | yes, exit 7 | provider's answer | exit 7 |
| Timeout | the sandbox's own 1 s limit | yes, timed out | provider's answer | killed, exit 137 |
| Timeout | the client stops waiting after 1 s | **unknown** | nothing | started, then killed, exit 137 |
| Pre-dispatch refusal | asks for a VM, only containers offered | no | provider's refusal mark | no container |
| Pre-dispatch refusal | bad request | no | client never sent it | no container |
| Pre-dispatch refusal | no free place | no | provider's refusal mark | no container |
| Post-dispatch interruption | the service is killed mid-run | **unknown** | nothing | ran on for 3.5 s, exit 0 |
| Post-dispatch interruption | the run finishes, its answer is lost | **unknown** | nothing | exit 0 |
| Multiple executions/retry | refused, sent again, then once more on purpose | no, yes, yes | as above, each with its own ID | 0, 1 and 1 containers |
| Missing observation | the run succeeds, the span export fails | yes, success | provider's answer | exit 0 |
| Missing observation | the service was already down | no | client never sent it | no container |

## Lost answers again, in a session

A one-time run can't be looked up afterwards. A plimsoll session can, because the sandbox is kept for many calls. So I ran the lost-answer cases again in one. Each case opens a fresh session. Client A sends a call and loses the answer. Client B tries to take over.

| Case | Client A knows | Client B learns | What the code's own file says |
| --- | --- | --- | --- |
| The run finishes, its answer is lost | **unknown** | finished, exit 0, and its output | one `begin`, one `end` |
| The run exits 7, its answer is lost | **unknown** | finished, exit 7, and its output | one `begin`, one `end` |
| The client stops waiting after 1 s | **unknown** | canceled: none, part or all of it may have run | `begin` only, even on the next call |
| The service is killed mid-run | **unknown** | takeover refused after the restart (`not_found`) | one `begin`, one `end` |

Two runs, same outcomes, plus a control case where the answer arrives. The code writes the file itself, and the harness reads it with `docker exec`, not through plimsoll.

- **"Unknown" isn't always final.** Somebody else can settle it later.
- **It has to be set up first.** Sessions are off by default; the harness turns them on. The Python client then notes each call in a store before sending it, and that note is what client B starts from.
- **The output is only kept for a while**, in the service's memory.
- Both clients ran in one Python process with the same credential and an in-memory store. No spans were recorded for these cases.

## What the one-time runs show

- **The error type doesn't say whether the code ran.** "Service was already down" and "answer was lost" both raise `TransportError`. The first never ran. The second finished with exit 0.
- **A run can outlive the service that started it.** After the service was killed, the container finished with exit 0 and nobody was left to report it.
- **There are two kinds of ID.** The correlation ID is made up by the client before the call, so it survives a lost answer. The record's digest (`record_sha256`) comes from the provider with the answer, so it doesn't.
- **A lost span is not a failed run.**

## What it can't show

- After a lost answer, a caller can't look up what happened to a one-time run. Only the service's log has it, and a killed service has no line for it. A session can, see above.
- One machine, one runtime (runc), snippets only. Multi-file projects and other isolation levels weren't tested.
- The times are from one laptop. Don't compare them across providers.
- A container is matched to the one call during which it started. The harness fails if that isn't exactly the expected number.

## Run it

Run these from this directory. You need Linux, Docker, Go and Python 3.12. It takes about 20 seconds, costs nothing, and uses ports 18746 to 18749 on this machine only.

```bash
docker pull node:22-alpine
GOBIN="$PWD/bin" go install github.com/plimsollmark/plimsoll/cmd/plimsolld@v0.39.1
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python harness.py --plimsolld bin/plimsolld --out out
```

The session cases also need Git and Make to build plimsoll's own image, and then take about 25 seconds:

```bash
git clone --depth 1 --branch v0.39.1 https://github.com/plimsollmark/plimsoll && make -C plimsoll docker-images
.venv/bin/python sessions.py --plimsolld bin/plimsolld --out out-sessions
```

`harness.py` exits 0 only if all 14 cases match the expected outcomes in `EXPECTED`. Run both harnesses with no other plimsoll service on the same Docker, since they look for plimsoll's containers.

The kept runs used Docker 29.1.3, runc, Linux 6.18 (WSL2) and Python 3.12.3. The one-time runs used `node:22-alpine`, linux/amd64 manifest `sha256:b68355f52e69a1401b0dfa53f8655f4fe906cf92729e6a5a4b25966de109c975`.

## Files

- `results/run1` and `results/run2`: `rows.json` has every case with all three views, `spans.json` the telemetry, `faults.json` the harness's own checks.
- `results/sessions/run1` and `run2`: `rows.json` for the session cases.
- For another provider, keep the scenarios and the three views, and replace the client calls and the container matching.
