# Agent Runtime

**A Postgres-backed durable execution engine for AI agents and workflows.**
Kill a worker mid-task and another one resumes from the last saved step: finished work is never redone, and side effects like refunds happen effectively once, via idempotency keys.

**Live demo:** https://runtime.philx.dev (start runs, kill a worker, watch the run survive)

**Used by:** [incident-agent](https://github.com/philxlz06/incident-agent) ([live](https://incident.philx.dev)), an AI on-call agent whose investigations run as durable workflows on this engine.

<!-- Demo video: add a 30–60 s GIF or link here -->
<img width="1372" height="751" alt="Screenshot 2026-11-16 at 9 21 08 PM" src="https://github.com/user-attachments/assets/19b01016-fd9c-4cde-a105-8b93d29c350c" />
<img width="1225" height="948" alt="Screenshot 2026-11-16 at 9 21 31 PM" src="https://github.com/user-attachments/assets/8eb41d43-e56b-43ba-8fc1-f1b6ae01fdd6" />
<img width="1396" height="944" alt="Screenshot 2026-11-16 at 9 21 40 PM" src="https://github.com/user-attachments/assets/f3122c56-f56b-48e4-8272-37e7d8a6d853" />


---

## Why this exists

AI agents run long, multi-step tasks: call a model, call a tool, wait for a human, call another tool. If the process crashes halfway, a naive system either loses the work or **starts over**, re-running expensive LLM calls and repeating side effects (charging a card twice, sending two emails).

Agent Runtime makes every step **durable**:

| Guarantee | How |
|---|---|
| **Resume, don't redo** | Every finished step's result is saved in a journal. A new worker replays saved results instead of re-running them, including LLM calls, so the agent never pays twice or changes its mind. |
| **No duplicate side effects** | Each step gets a deterministic idempotency key (`run_id:seq`); steps with side effects pass it to the external service, so a retried step can't repeat a refund. |
| **Automatic failover** | Workers hold a time-limited lease with heartbeats. If a worker dies, its lease expires and another worker takes the run over. |
| **No zombie writes** | Each claim bumps a fencing token. A worker that was frozen and comes back can't write over the new owner's work. |
| **Human in the loop** | A step can pause the run until a person approves. The run parks without holding a worker and resumes when the decision arrives. |

## How it compares

This is the same model as [Temporal](https://temporal.io) and [DBOS](https://www.dbos.dev): a step journal plus deterministic replay. I built it from scratch on plain Postgres to learn the mechanics (leases, fencing tokens, idempotency keys), and measured it under chaos. The design is closest to DBOS, a library on Postgres with no separate server. In production I'd reach for one of those; they add durable timers, workflow versioning, retries and a UI that this doesn't have.

## Results under chaos

A chaos script ran 4 worker processes against Postgres while randomly **SIGKILL-ing** workers and **freezing** them (SIGSTOP → SIGCONT after their lease expired, to create zombies):

| Metric | Result |
|---|---|
| Attacks | **1,000** (790 kills + 210 freezes) |
| Runs completed | **1,913 / 1,913** |
| Wrong outputs / wrong step counts | **0 / 0** |
| Duplicate refunds | **0** |
| Takeovers | 896 |
| Recovery time (2 s lease) | **p50 2.2 s · p95 3.1 s** |
| Throughput under attack (laptop) | 5.7 runs/s |

Recovery percentiles are over the 896 takeovers: time from the attack until another worker owns the run, which is about one lease (2 s here) plus one poll. Production uses a 10 s lease, so expect about 10 s there.

Full method and numbers: [`bench/RESULTS.md`](bench/RESULTS.md)

## Architecture

```mermaid
flowchart LR
    U[Browser / API client] -->|HTTPS| C
    subgraph LS["AWS Lightsail server · Docker Compose"]
        C[Caddy<br/>HTTPS + reverse proxy] --> A[FastAPI API]
        W1[Worker 1]
        W2[Worker 2]
    end
    A <-->|runs · steps · approvals| P[(Supabase Postgres)]
    W1 <-->|claim · heartbeat · journal| P
    W2 <-->|claim · heartbeat · journal| P
    W1 -.->|LLM steps| L[Claude API]
    W2 -.->|LLM steps| L
    GH[GitHub Actions] -.->|tests, then SSH deploy| LS
```

- **Postgres is the only coordinator.** There is no separate queue or supervisor: workers claim runs with `SELECT … FOR UPDATE SKIP LOCKED`, so two workers can never take the same run.
- **The API never runs workflows.** It writes requests into the database; workers pick them up.
- **Workers are stateless.** Everything needed to resume lives in the database.

### Life of a run

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: worker claims (lease + fencing token)
    running --> running: worker dies → lease expires → another worker claims
    running --> waiting_approval: step needs a human
    waiting_approval --> pending: human decides
    running --> completed
    running --> failed: step error or timeout
    completed --> [*]
    failed --> [*]
```

## Writing a workflow

Simplified example. For a real workflow built on this engine (an AI on-call investigation with approval-gated fixes), see incident-agent's [`investigate_incident`](https://github.com/philxlz06/incident-agent/blob/main/src/incident_agent/workflows.py).

```python
from agent_runtime.step import step
from agent_runtime.workflow import workflow
from agent_runtime.approval import require_approval
from agent_runtime import llm


@step(timeout=30)
async def classify(message):
    # An LLM call inside a step: the answer is journaled,
    # so a resumed run reuses it instead of calling Claude again.
    return await llm.ask(f"Classify as refund, bug, or question: {message}", max_tokens=5)


@workflow
async def support_agent(message, order_id):
    category = await classify(message)
    if category == "refund":
        if await require_approval(f"Refund $25 for order {order_id}?"):   # parks until a human decides
            await issue_refund(order_id)                                    # effectively once, via its idempotency key
    return await draft_reply(message, category)
```

Rules that make replay safe: anything non-deterministic (LLM calls, network, time, randomness) goes **inside** a `@step`, and steps run one at a time in a fixed order.

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/runs` | Start a run. Admin key required. Optional `Idempotency-Key` header. |
| `GET` | `/runs`, `/runs/{id}` | A run with its journal (steps, attempts) and approvals. Public. |
| `POST` | `/runs/{id}/approvals/{seq}` | Approve or reject a parked step. Admin key required. |
| `GET` | `/demo/stats` | Live counters for the demo. |
| `POST` | `/demo/runs`, `/demo/kill` | Public demo actions, rate limited. |

Interactive docs: https://runtime.philx.dev/docs

## Tech stack

Python 3.13 · asyncio · Postgres 16 · psycopg 3 (async, connection pools) · FastAPI · Docker Compose · Caddy (automatic HTTPS) · AWS Lightsail · Supabase Postgres · GitHub Actions (CI/CD) · Anthropic Claude API · pytest

## Run it locally

**You need:** Docker (Docker Desktop or OrbStack), [uv](https://docs.astral.sh/uv/), and git. uv installs the right Python (3.13) for you.

```bash
git clone https://github.com/philxlz06/agent-runtime.git
cd agent-runtime
docker compose up -d --build       # Postgres + API + 2 workers (migrations run on API startup)
```

Open http://localhost:8000. Locally, the admin key is `dev-admin-key`.

Run the tests (stop the local worker first, so it doesn't claim the tests' runs):

```bash
docker compose stop api worker
uv sync
uv run pytest -v
```

Run the chaos benchmark (local database only; it refuses anything else):

```bash
uv run python scripts/chaos.py            # full run
N_KILLS=50 uv run python scripts/chaos.py # quick run
```


## Deployment

Every merge to `main` runs the test suite on GitHub Actions against a throwaway Postgres; if it passes, the deploy job SSHes into the server, rebuilds the containers, and health-checks the live site. Only Caddy's ports 80/443 are public; the API port is never exposed.


## How I built this

I built this with Claude as a pair programmer. Claude proposed the architecture, explained the concepts, and wrote most of the backend code. I worked through every change myself: reading it, running it, testing it, and debugging failures until I understood why it works. The demo page frontend was generated entirely by Claude Code.

Some design calls came from my own questions while building:
- **Step timeouts:** I asked whether a stuck worker could keep heartbeating, and it could: a hung step would hold its lease forever and never be recovered. That led to per-step timeouts.
- **No duplicate runs:** I noticed `start_run` never checks for duplicates. Working through it, that meant a retried request could create a second run, and a second refund. That led to the `Idempotency-Key` header on `POST /runs`.
- **Kill switch:** I specified how it had to behave (kill or freeze a worker mid-run, auto-restart, rate-limited); Claude proposed doing it through a database row so the API never touches Docker.
- **A demo that proves resume:** I pushed back on the first demo page because it only showed "no double refunds." Now each step shows which attempt finished it, so a takeover is visible.

I set up and run the infrastructure: AWS Lightsail, DNS, Supabase, secrets, and CI/CD.

I can walk through any part of the backend in detail: the journal and replay, idempotency keys, leases and fencing, approvals, the chaos benchmark, and the deploy pipeline.


## What I'd do next

- **Post-deploy check that a run completes.** CI only checks `/health`, which once let a worker crash loop pass a green deploy: the API was fine, the workers weren't.
- **Stop zombie work early.** When the heartbeat finds the lease is lost, it just stops; the worker keeps going until fencing rejects its next write. Cancelling the run right away would save wasted work, like an extra LLM call.
- **Several runs per worker.** Each worker runs one run at a time. Steps are mostly waiting on I/O, so one worker could run several at once (with a limit) instead of adding containers.
- **Step retries with backoff.** Today a failed or timed-out step fails the whole run. Retrying temporary errors a few times would make runs more resilient.
- **Workflow versioning.** Changing a workflow's steps while runs are in flight (say, parked for approval) breaks replay with a `NonDeterminismError`. Temporal solves this with explicit versioning.
- **`LISTEN/NOTIFY`.** Idle workers poll every second; Postgres can notify them the instant a run is created. Polling stays as a fallback, since notifications aren't stored if nobody is listening.

## Known limits

- One Postgres is both the store and the coordinator; at very high throughput, the claim query would become the bottleneck.
- Recovery takes about one lease (10 s in production). Shorter leases recover faster, but risk false expiries on a slow network.
