# swarm-compute-demo

Go + WebAssembly demo evolving toward a productized browser-assisted distributed execution system.

This repository is a browser-worker slice of the RabbitMQ-based research direction, not a replacement for it. The older [`BH3GEI/swarm-compute`](https://github.com/BH3GEI/swarm-compute) repository is the RabbitMQ/native-worker baseline. This prototype focuses on the missing browser side: a Go master assigns chunks to browser-resident workers, and each browser worker runs a Go/WASM word-count kernel inside a Dedicated Web Worker. RabbitMQ has been added back as an optional master-side task queue backend.

## What It Does

- Native Go master owns local file I/O, task orchestration, persistence, health, and worker lifecycle.
- Browser-resident Dedicated Web Workers load `web/dist/worker.wasm`, execute the Go/WASM word-count kernel locally, and push results back.
- The UI supports multi-job management, corpus editing, chunk sizing, multi-worker runs, live status, worker visibility, and result download.

## Browser Execution Path

The current workload is word count because it is deterministic and easy for the master to validate.

1. `make build` compiles `./worker` with `GOOS=js GOARCH=wasm` into `web/dist/worker.wasm`.
2. The browser app creates one Dedicated Web Worker per logical browser worker.
3. `web/browser-worker.js` imports Go's `wasm_exec.js`, fetches `worker.wasm`, instantiates it with `WebAssembly.instantiate`, and waits for the Go module to expose `processChunk`.
4. Each browser worker heartbeats to the Go master, pulls `/api/jobs/:id/next-task`, computes the assigned lines in WASM, and posts the result to `/api/jobs/:id/result`.
5. In `memory` mode, the Go master assigns queued chunks from local state. In `rabbitmq` mode, the Go master publishes queued task IDs into per-job RabbitMQ queues and consumes them when browser workers request work.
6. The Go master accepts only the assigned worker's result, validates the deterministic word count, rejects stale or invalid results, and requeues or fails tasks according to lease and attempt rules.

This means the word-count program itself runs in the browser's WebAssembly runtime. The master remains native Go and authoritative for state. RabbitMQ is currently integrated on the master-side task queue. A browser-direct RabbitMQ WebSocket/MQTT adapter remains the next implementation step.

## Current Product Features

- Multiple persisted jobs backed by `data/state.json`
- Browser Dedicated Worker register / heartbeat / online-offline status
- Optional RabbitMQ-backed task queues with per-job queue names
- Task lease expiry and stale-worker requeue
- Failed-task state after exceeding max attempts
- Server-side result validation for the built-in word-count workload
- Rejected-result accounting in worker views and Prometheus metrics
- Job cancel and retry-failed actions
- Server-Sent Events live job snapshots
- Optional API key auth
- Configurable CORS + basic security headers
- CI workflow for Go build/test and Playwright smoke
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
| `SWARM_COMPUTE_BROKER` | `memory` | Task queue backend: `memory` or `rabbitmq` |
| `SWARM_COMPUTE_RABBITMQ_URL` | `amqp://guest:guest@127.0.0.1:5672/` | RabbitMQ AMQP URL when `SWARM_COMPUTE_BROKER=rabbitmq` |
| `SWARM_COMPUTE_RABBITMQ_QUEUE_PREFIX` | `swarm_compute_tasks` | Prefix for per-job RabbitMQ task queues |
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

## CI

GitHub Actions workflow: [`.github/workflows/ci.yml`](./.github/workflows/ci.yml)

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

To run the evaluator against RabbitMQ instead of the default memory queue, start RabbitMQ locally and set:

```bash
SWARM_COMPUTE_BROKER=rabbitmq \
SWARM_COMPUTE_RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672/ \
make evaluate
```
