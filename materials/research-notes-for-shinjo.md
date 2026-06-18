# Building Computing Clusters of Web Browsers

## Current Status

I am working on a prototype for using web browsers as workers in a computing cluster.

The current implementation has:

- a Go master process
- browser-side WebAssembly workers
- job and task management
- worker registration and heartbeat
- task lease and requeue
- stale-result rejection
- result validation for the current word-count task

The main point I want to discuss is how the master should control unreliable browser workers.

## Current Prototype

The prototype is still small. The current workload is word count. I use it because the result is easy to check, and it helps me test the control logic.

Current behavior:

- workers pull tasks from the master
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

I also ran the Playwright end-to-end tests for the UI.

## Next Work

The current evaluation is not enough for the final paper yet. I think the next step is to measure:

- number of workers
- chunk size
- worker failure or browser reload
- recovery latency
- larger workloads

I would like to discuss whether this framing is suitable for the paper, and what kind of evaluation would be most appropriate.

