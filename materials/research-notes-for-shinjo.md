# Building Computing Clusters of Web Browsers

## Current Status

I am working on a prototype for using web browsers as workers in a computing cluster.

The current implementation has:

- a Go master process
- optional RabbitMQ-backed task queues in the Go master
- browser-side Dedicated Web Workers that load a Go/WASM module
- job and task management
- worker registration and heartbeat
- task lease and requeue
- stale-result rejection
- result validation for the current word-count task

This should be treated as a browser-worker slice of the previous RabbitMQ-based direction, not as a replacement for it. The previous `swarm-compute` repository used RabbitMQ and server-side worker nodes. The current prototype is smaller, but it now keeps RabbitMQ in the architecture as an optional master-side task queue and directly tests the missing browser execution path: the browser loads `worker.wasm`, runs the word-count kernel in a Dedicated Web Worker, and sends the result back to the Go master. The next implementation step should make the browser worker communicate through a RabbitMQ WebSocket/MQTT adapter.

The main point I want to discuss is how the master should control unreliable browser-resident workers.

## Current Prototype

The prototype is still small. The current workload is word count. I use it because the result is easy to check, and it helps me test the control logic.

Current behavior:

- browser workers pull tasks from the master
- in RabbitMQ mode, the master pulls task IDs from RabbitMQ queues before assigning them
- each browser worker computes the chunk with the Go/WASM `processChunk` function
- the master records which worker owns each task
- wrong-worker results are ignored
- invalid owner results are rejected and requeued
- leased tasks can be recovered by another worker
- the UI can show jobs, workers, task state, and results

## Current Validation

I added tests and a small evaluation script.

Commands:

```bash
make build
make test
make evaluate
```

Current evaluation scenarios:

- throughput with exact aggregate checking
- wrong-worker rejection
- invalid-result requeue
- lease recovery

I also ran the Playwright end-to-end tests for the UI. These tests exercise the browser path by starting browser workers from the page and completing a multi-worker word-count job.

## Next Work

The current evaluation is not enough for the final paper yet. I think the next step is to measure:

- browser-side RabbitMQ WebSocket/MQTT adapter behavior
- number of workers
- chunk size
- worker failure or browser reload
- recovery latency
- larger workloads

I would like to discuss whether this framing is suitable for the paper, and what kind of evaluation would be most appropriate.
