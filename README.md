# swarm-compute-demo

Go + WebAssembly demo evolving toward a productized browser-assisted distributed execution system.

## What It Does

- Native Go master owns local file I/O, task orchestration, persistence, health, and worker lifecycle.
- Browser-executable Go/WASM workers pull tasks, compute locally, and push results back.
- The UI supports multi-job management, corpus editing, chunk sizing, multi-worker runs, live status, worker visibility, and result download.

## Current Product Features

- Multiple persisted jobs backed by `data/state.json`
- Browser worker register / heartbeat / online-offline status
- Task lease expiry and stale-worker requeue
- Failed-task state after exceeding max attempts
- Server-side result validation for the built-in word-count workload
- Rejected-result accounting in worker views and Prometheus metrics
- Job cancel and retry-failed actions
- Server-Sent Events live job snapshots
- Optional API key auth
- Configurable CORS + basic security headers
- Reproducible evaluation harness for throughput, ownership, validation, and lease recovery
- Architecture diagram artifact for slides: [`web/architecture.svg`](./web/architecture.svg)

## Local Run

```bash
make build
make run
```

Open <http://127.0.0.1:8080>.

## Docker Run

```bash
docker compose up --build
```

Then open <http://127.0.0.1:8080>.

## Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `SWARM_COMPUTE_ADDR` | `127.0.0.1:8080` | HTTP bind address |
| `SWARM_COMPUTE_STATE_PATH` | `data/state.json` | Persistent state file |
| `SWARM_COMPUTE_API_KEY` | unset | Enables API key auth when set |
| `SWARM_COMPUTE_ALLOW_ORIGIN` | `*` | CORS allow origin |
| `SWARM_COMPUTE_WORKER_TTL` | `30s` | Worker offline threshold |
| `SWARM_COMPUTE_TASK_LEASE` | `20s` | Assigned task lease before requeue |
| `SWARM_COMPUTE_MAX_ATTEMPTS` | `3` | Maximum stale retries before task becomes failed |

## API Overview

### Jobs

- `GET /api/jobs`
- `POST /api/jobs`
- `GET /api/jobs/:id`
- `POST /api/jobs/:id`
- `DELETE /api/jobs/:id`
- `POST /api/jobs/:id/reset`
- `POST /api/jobs/:id/cancel`
- `POST /api/jobs/:id/retry-failed`
- `GET /api/jobs/:id/next-task?workerId=...`
- `POST /api/jobs/:id/result`
- `GET /api/jobs/:id/events`

### Workers

- `GET /api/workers`
- `POST /api/workers/register`
- `POST /api/workers/heartbeat`

### Health

- `GET /api/health`
- `GET /api/metrics`

## Auth

When `SWARM_COMPUTE_API_KEY` is set:

- API requests must send `X-API-Key: <key>` or `?api_key=<key>`
- the front-end can store the key locally using the API key field in the top bar

## Tests

```bash
/opt/homebrew/opt/go/bin/go test ./...
npm install
npm run test:e2e
```

## Evaluation Evidence

Run the product-level experiment suite against a short-lease local master:

```bash
make evaluate
```

The suite builds the Go master and WASM worker, starts an isolated local server,
then writes:

- `outputs/evaluation/latest.json`
- `outputs/evaluation/latest.csv`

Current scenarios:

- `throughput`: simulated browser workers complete a synthetic corpus and the exact aggregate is verified.
- `wrong_worker_rejected`: a non-owner worker cannot submit another worker's assigned task.
- `invalid_result_requeued`: an owner worker's incorrect result is rejected, counted, and requeued.
- `lease_recovery`: a stale leased task is reassigned and completed by a replacement worker.
