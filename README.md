# Hivemind

**A distributed task queue for AI jobs.** LLM calls are slow, fail at random and hit rate limits, so Hivemind never makes a client wait on one. The API returns a job ID in milliseconds, a pool of workers does the slow work in the background, and no job is lost when a worker crashes or the model API fails.

<p align="center">
  <img src="results/hivemind_4_workers.gif" alt="4 workers sharing one queue" width="100%"><br>
  <sub>Four workers pulling 100 jobs from the same Redis stream (sped up 3x).</sub>
</p>

---

## Features

- **Instant API.** `POST /jobs` returns a job ID right away; clients check back with `GET /jobs/{id}`.
- **Horizontal scaling.** Start more `worker.py` processes and they split the queue automatically through a Redis consumer group.
- **Crash recovery.** If a worker dies mid-job, the job stays in the pending list and a live worker reclaims it with `XAUTOCLAIM` after 30 seconds idle.
- **Retries with exponential backoff.** Failed LLM calls are retried up to 3 times, waiting 1 s, then 2 s.
- **Dead-letter queue.** Jobs that fail every retry are marked failed, parked in a `dead_letter` stream with their error, and acknowledged so they never loop forever.
- **AI failure summarizer.** `summarizer.py` reads the dead-letter queue and has Claude group the failures by root cause and suggest a fix.
- **Permanent job history.** Every job is recorded in MariaDB with millisecond timestamps for when it was created, started and completed.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /jobs| API[FastAPI]
    API -->|status hash| R[(Redis)]
    API -->|INSERT row| DB[(MariaDB)]
    API -->|XADD| S[[Redis stream: job_queue]]
    S -->|XREADGROUP| W1[Worker 1]
    S -->|XREADGROUP| W2[Worker 2]
    S -->|XREADGROUP| W3[Worker N]
    W1 & W2 & W3 -->|prompt| LLM[Claude API]
    W1 & W2 & W3 -->|result + XACK| R
    W1 & W2 & W3 -->|UPDATE row| DB
    W1 & W2 & W3 -.->|after 3 failed tries| DL[[dead_letter stream]]
    DL --> SUM[summarizer.py] --> LLM
```

### How a job flows

1. The client sends `{"type": "question", "input": "..."}` to `POST /jobs`.
2. The API lowercases and validates the type, generates a UUID, saves the job to Redis (live status) and MariaDB (history), then adds it to the `job_queue` stream and returns the ID.
3. A worker in the `workers` consumer group reads the next undelivered entry with `XREADGROUP ... >`, stamps `started_at`, and sends a type-specific prompt to Claude.
4. On success it writes the status and result to Redis in a single `HSET`, updates MariaDB with `completed_at`, then `XACK`s the message.
5. If the call fails three times, the job is marked failed, moved to `dead_letter` and acknowledged.
6. If a worker crashes before `XACK`, the job stays pending; at the top of every loop, workers run `XAUTOCLAIM` and take over anything idle for 30+ seconds.

## Results

Measured with `load_test.py`: 100 jobs, each with 2 s of simulated work, on one PC.

| | 1 worker | 4 workers |
|---|---|---|
| Total time | 201.54 s | 50.34 s |
| Throughput | 0.50 jobs/s | 1.99 jobs/s |
| Avg queue wait | 99.0 s | 23.5 s |
| Avg processing | 2,005 ms | 2,005 ms |

- **3.98x throughput** with 4 workers, and about a quarter of the queue wait: near-linear horizontal scaling.
- **About 5 ms of overhead per job** on top of the 2 s of work.
- The API accepted all 100 jobs in **1.34 s** (about 75 jobs/s), because it only queues work and returns.
- A repeat run gave 50.42 s and 1.98 jobs/s, so the numbers are consistent.
- Sanity check: with one worker the first job waits 0 s and the last about 198 s, so the average wait should be about 100 s. Measured: 99 s.

![Load test output](results/load_test_1vs4_workers.png)

> Throughput here is capped by the simulated 2 s job, not by Redis. With real LLM calls, the model API's speed and rate limits become the limit.

## Design decisions and tradeoffs

### Architecture

| Decision | Why | Tradeoff / what I'd change |
|---|---|---|
| Queue instead of calling the LLM inside the request | LLM calls are slow and flaky. Accepting work is decoupled from doing it, so the API answers in milliseconds and never ties up a connection waiting on a model | The client has to poll for the result; webhooks or callbacks would be the next step |
| Redis Streams with a consumer group | Each job goes to exactly one worker, workers acknowledge when done, and unacknowledged jobs stay pending so they can be reclaimed after a crash | A plain Redis list is simpler but loses a job if a worker dies mid-task |
| Redis for live state, MariaDB for the permanent record | Redis is fast in-memory state that the API and every worker share. MariaDB survives restarts and can answer questions like "how many jobs failed today?" | Two stores to keep in sync |
| Relational database instead of MongoDB | Every job has the same fixed shape, and I need aggregate queries (counts by status, average times), which is what SQL is built for | MongoDB fits data whose shape varies from record to record; mine doesn't |
| MariaDB instead of the official MySQL image | The MySQL image crashed on start (`exec format error`) on my machine. MariaDB is wire-compatible with MySQL, so no code changed | Postgres would also have worked |
| Workers as independent processes | They only talk through Redis, so scaling out is just starting another process | Tested with several workers on one PC, not across machines |

### Reliability

| Decision | Why | Tradeoff / what I'd change |
|---|---|---|
| Crash detection by idle timeout (`XAUTOCLAIM`, 30 s) | The standard Redis Streams pattern; no extra infrastructure | A shorter timeout recovers faster but risks stealing a job from a worker that's just slow. Heartbeats would detect crashes faster |
| `XAUTOCLAIM` at the top of every loop, not just at startup | Long-running workers keep sweeping up after teammates that crash | One extra Redis call per loop |
| Retries with exponential backoff (3 tries) | Most LLM failures (timeouts, rate limits, overload) are temporary; waiting longer each time gives the API room to recover instead of hammering it | Currently retries every error, including permanent ones like a bad model name. Next step: only retry errors that can recover |
| Dead-letter stream instead of raising on the last retry | Raising would crash the worker and leave the job pending, so `XAUTOCLAIM` would hand it out forever. Instead: mark failed, park it with its error, `XACK`, and return | Failed jobs need someone (or something) to look at them, which is what the summarizer is for |
| AI failure summarizer | Turns a pile of raw errors into root causes and fixes, so nobody has to dig through logs by hand | Re-reads every failure each run; could track the last-read ID or run on a schedule |

### Correctness

| Decision | Why |
|---|---|
| Job record written **before** `XADD` | A fast worker could otherwise finish a job and write `completed` before the API wrote `queued`, and the API would overwrite the finished job |
| Status and result written in **one** `HSET` | With two separate writes, a client checking in between could see `completed` with no result (a race condition). Writing the result first, then the status, would also work |
| Worker name created once, outside the loop | Redis tracks which consumer holds which pending job. A new name every loop would make one process look like hundreds of workers |
| `started_at` column and `DATETIME(3)` timestamps | Splits each job's time into queue wait vs processing, in milliseconds. Without `started_at` you can't tell whether a slow job was stuck in line or slow to run |
| Server-generated UUID v4 job IDs | Random, so many API servers can create IDs without coordinating or colliding, and hard to guess, so nobody can peek at another job by trying `job 5`. The server also sets the status, so a client can't fake one |
| `CHAR(36)` for IDs | UUIDs are always exactly 36 characters, so a wrong-length value stands out |

### API and security

| Decision | Why | Tradeoff / what I'd change |
|---|---|---|
| Validate the job type at the API (lowercase, then `400` if not allowed) | Bad input fails fast at the door instead of being queued and wasting a worker and an LLM call | A Pydantic `Literal` + validator would keep the rule in the model and list the options in `/docs` |
| Job type maps to a prompt (`question`, `summarize`, `rewrite`) | The type decides the instruction; adding a new job type is one line in a dictionary | Could auto-classify with an extra LLM call, but that doubles the calls and can guess wrong |
| Parameterized SQL (`%s` placeholders) | User input is always treated as data, never as SQL, so it can't be used for SQL injection | — |
| API key in `.env`, `.env` in `.gitignore` | The key is a password tied to money; bots scan GitHub for keys, and Git history keeps everything forever | Production would use a secrets manager |
| Root database user, password in the compose file | Fine for local development | Production: a least-privilege app user that can only touch this database |
| `db.ping(reconnect=True)` before queries | The API and workers survive a database restart | Under real concurrent load, a connection per request or a pool, since one pymysql connection isn't thread-safe |

### AI

| Decision | Why | Tradeoff |
|---|---|---|
| Claude Haiku for jobs | Matched the model to the task: short jobs don't need a big model, so it's faster and cheaper | A larger model would give better answers on hard tasks |
| LLM behind one `call_llm()` function | Switching models or providers is a one-place change | — |
| `max_tokens` cap | Keeps every job fast and bounds the cost of a runaway answer | Long answers get cut off; the summarizer uses a higher cap |
| Pick the response block by type, not `content[0]` | Some models return a thinking block before the text, so index 0 isn't always the answer | — |
| Build with fake work first, then the real LLM | Debug the queue, workers and recovery without also debugging the AI call. The fixed 2 s job also makes the load-test numbers clean | — |

## Debugging notes

A few problems I hit while building this, and what they taught me:

- **The first load test measured the client, not the system.** One worker and 100 jobs showed a 510 ms average queue wait, which can't be right (it should be about 100 s). The database rows showed jobs created exactly 2 s apart: on Windows, `localhost` tries IPv6 first and stalls about 2 s per request, so jobs trickled in at the same pace the worker finished them. Fix: call `127.0.0.1`.
- **Timestamps silently lost their milliseconds.** `created_at` defaulted to `CURRENT_TIMESTAMP(3)`, but the column itself was plain `DATETIME`, so the decimals were thrown away and part of the fake wait came from rounding. Fix: `ALTER TABLE ... MODIFY created_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3)`.
- **Orphaned jobs.** `XPENDING` showed three jobs held by three dead workers that would never finish. That's the exact problem `XAUTOCLAIM` solves.
- **One worker acting like two.** `XAUTOCLAIM` and `XREADGROUP` used different consumer names, so Redis saw two consumers per process. Fix: build the name once.
- **Testing failure on purpose.** I broke the model name so every call failed, watched three attempts with backoff, and confirmed the job landed in `dead_letter` with a 404. Then I ran the summarizer, which grouped both failures under "invalid model ID" and suggested the right fix.

## Tech stack

Python, FastAPI, Uvicorn, Redis Streams, MariaDB (MySQL-compatible), Docker Compose, Anthropic API (Claude Haiku)

## Getting started

**Requirements:** Python 3.12+, Docker Desktop (running), and an Anthropic API key.

```bash
# 1. Set up Python
python -m venv .venv
source .venv/Scripts/activate      # Windows Git Bash  (macOS/Linux: source .venv/bin/activate)
pip install -r requirements.txt

# 2. Add your API key (this file is git-ignored)
echo "ANTHROPIC_API_KEY=your-key-here" > .env

# 3. Start everything: Redis, MariaDB, the API and 4 workers
./scripts/start.sh              # or ./scripts/start.sh 2 for 2 workers
./scripts/start.sh --fresh      # wipe all data and start clean
```

Then open **http://127.0.0.1:8000/docs** to submit jobs and check their status.

Press **Ctrl+C** to stop the API and workers. Hivemind then prints an AI summary of any jobs that failed. The Redis and MariaDB containers keep running; stop them with `docker compose stop`..

### Example

```bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"type": "question", "input": "What is a message queue?"}'
# {"job_id": "3f1c...", "status": "queued"}

curl http://127.0.0.1:8000/jobs/3f1c...
# {"status": "completed", "result": "A message queue is ...", ...}
```

**Job types:** `question`, `summarize`, `rewrite` (case-insensitive). Anything else returns `400`.

### Other scripts

| Script | What it does |
|---|---|
| `load_test.py` | Sends N jobs, waits for them to finish, and prints throughput, queue wait and processing time from MariaDB. Results above used N = 100 with simulated work. |
| `summarizer.py` | Reads the dead-letter queue and asks Claude to group the failures by root cause and suggest fixes. |

## Project structure

```
HiveMind/
├── app/
│   ├── main.py            # FastAPI service: accepts jobs, returns status
│   └── worker.py          # Workers: pull jobs, call Claude, retry, dead-letter
├── scripts/
│   ├── start.sh           # One command to start the whole system
│   ├── load_test.py       # Measures throughput and queue wait
│   └── summarizer.py      # AI root-cause report on failed jobs
├── results/               # Load test video, GIF and screenshot
├── schema.sql             # MariaDB jobs table, runs on first start
├── docker-compose.yml     # Redis and MariaDB containers
├── requirements.txt
└── README.md
```

## Roadmap

- Run the API and workers in Docker so `docker compose up` starts everything
- Only retry errors that can recover (timeouts, rate limits), not permanent ones
- Connection pooling for MariaDB under concurrent load
- Track token usage per job to report cost
- Small web dashboard showing jobs move from queued to completed

---

<sub>Built by Kwame Sey. Developed with AI as a pair programmer; I reviewed, tested and can explain every line.</sub>
