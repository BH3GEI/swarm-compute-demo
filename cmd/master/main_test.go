package main

import (
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func newTestManager(t *testing.T) *jobManager {
	t.Helper()
	return newJobManager(filepath.Join(t.TempDir(), "state.json"), memoryTaskBroker{})
}

type fakeQueueBroker struct {
	mu     sync.Mutex
	queues map[string][]string
}

func newFakeQueueBroker() *fakeQueueBroker {
	return &fakeQueueBroker{queues: make(map[string][]string)}
}

func (b *fakeQueueBroker) Name() string { return "fake-rabbitmq" }

func (b *fakeQueueBroker) QueueBacked() bool { return true }

func (b *fakeQueueBroker) EnqueueTask(jobID, taskID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.queues[jobID] = append(b.queues[jobID], taskID)
	return nil
}

func (b *fakeQueueBroker) DequeueTask(jobID string, _ time.Duration) (*queuedTaskDelivery, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	queue := b.queues[jobID]
	if len(queue) == 0 {
		return nil, nil
	}
	taskID := queue[0]
	b.queues[jobID] = queue[1:]
	return &queuedTaskDelivery{
		queuedTaskRef: queuedTaskRef{JobID: jobID, TaskID: taskID},
		ack:           func() error { return nil },
		nack: func(requeue bool) error {
			if requeue {
				_ = b.EnqueueTask(jobID, taskID)
			}
			return nil
		},
	}, nil
}

func (b *fakeQueueBroker) Close() error { return nil }

func (b *fakeQueueBroker) queuedCount(jobID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.queues[jobID])
}

func createTestJob(t *testing.T, manager *jobManager, name, raw string, chunkSize int) string {
	t.Helper()
	job, err := manager.createJob(name, raw, chunkSize)
	if err != nil {
		t.Fatalf("createJob: %v", err)
	}
	jobID, ok := job["id"].(string)
	if !ok || jobID == "" {
		t.Fatalf("createJob returned invalid id: %#v", job["id"])
	}
	return jobID
}

func findTask(t *testing.T, manager *jobManager, jobID, taskID string) *jobTask {
	t.Helper()
	manager.mu.Lock()
	defer manager.mu.Unlock()

	job := manager.jobs[jobID]
	if job == nil {
		t.Fatalf("job %s not found", jobID)
	}
	for _, task := range job.Tasks {
		if task.ID == taskID {
			return task
		}
	}
	t.Fatalf("task %s not found", taskID)
	return nil
}

func TestSubmitResultIgnoresCanceledTask(t *testing.T) {
	manager := newTestManager(t)
	jobID := createTestJob(t, manager, "cancel-race", "a\nb\nc\nd", 2)

	if _, err := manager.registerWorker("w1", "browser", jobID); err != nil {
		t.Fatalf("registerWorker: %v", err)
	}
	next, err := manager.nextTask(jobID, "w1")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)

	if _, err := manager.cancelJob(jobID); err != nil {
		t.Fatalf("cancelJob: %v", err)
	}
	if _, err := manager.submitResult(jobID, resultPayload{
		TaskID:     taskID,
		ChunkID:    task["chunkIndex"].(int),
		WorkerID:   "w1",
		WordCounts: map[string]int{"hacked": 1},
		LineCount:  2,
	}); err != nil {
		t.Fatalf("submitResult: %v", err)
	}

	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskCanceled {
		t.Fatalf("expected canceled task to stay canceled, got %s", got.Status)
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if len(manager.jobs[jobID].Aggregated) != 0 {
		t.Fatalf("expected aggregated counts to stay empty, got %#v", manager.jobs[jobID].Aggregated)
	}
	if manager.workers["w1"].TasksDone != 0 {
		t.Fatalf("expected worker tasksDone to stay 0, got %d", manager.workers["w1"].TasksDone)
	}
}

func TestSubmitResultIgnoresWrongWorker(t *testing.T) {
	manager := newTestManager(t)
	jobID := createTestJob(t, manager, "wrong-worker", "x\ny\nz", 1)

	if _, err := manager.registerWorker("w1", "browser", jobID); err != nil {
		t.Fatalf("registerWorker w1: %v", err)
	}
	if _, err := manager.registerWorker("w2", "browser", jobID); err != nil {
		t.Fatalf("registerWorker w2: %v", err)
	}
	next, err := manager.nextTask(jobID, "w1")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)

	if _, err := manager.submitResult(jobID, resultPayload{
		TaskID:     taskID,
		ChunkID:    task["chunkIndex"].(int),
		WorkerID:   "w2",
		WordCounts: map[string]int{"fake": 2},
		LineCount:  1,
	}); err != nil {
		t.Fatalf("submitResult: %v", err)
	}

	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskAssigned {
		t.Fatalf("expected task to remain assigned, got %s", got.Status)
	}
	if got.WorkerID != "w1" {
		t.Fatalf("expected task to stay owned by w1, got %s", got.WorkerID)
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if len(manager.jobs[jobID].Aggregated) != 0 {
		t.Fatalf("expected aggregated counts to stay empty, got %#v", manager.jobs[jobID].Aggregated)
	}
	if manager.workers["w2"].TasksDone != 0 {
		t.Fatalf("expected w2 tasksDone to stay 0, got %d", manager.workers["w2"].TasksDone)
	}
}

func TestQueueBackedBrokerAssignsQueuedTask(t *testing.T) {
	broker := newFakeQueueBroker()
	manager := newJobManager(filepath.Join(t.TempDir(), "state.json"), broker)
	jobID := createTestJob(t, manager, "queue-backed", "a\nb\nc", 1)
	if got := broker.queuedCount(jobID); got != 3 {
		t.Fatalf("expected 3 queued broker tasks, got %d", got)
	}

	next, err := manager.nextTask(jobID, "browser-worker")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)
	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskAssigned {
		t.Fatalf("expected task to be assigned through broker, got %s", got.Status)
	}
	if got.WorkerID != "browser-worker" {
		t.Fatalf("expected task owner browser-worker, got %s", got.WorkerID)
	}
}

func TestQueueBackedBrokerRequeuesInvalidResult(t *testing.T) {
	broker := newFakeQueueBroker()
	manager := newJobManager(filepath.Join(t.TempDir(), "state.json"), broker)
	jobID := createTestJob(t, manager, "queue-invalid", "alpha beta", 1)

	next, err := manager.nextTask(jobID, "validator")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)
	if _, err := manager.submitResult(jobID, resultPayload{
		TaskID:     taskID,
		ChunkID:    task["chunkIndex"].(int),
		WorkerID:   "validator",
		WordCounts: map[string]int{"wrong": 9},
		LineCount:  1,
	}); err != nil {
		t.Fatalf("submit invalid result: %v", err)
	}

	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskQueued {
		t.Fatalf("expected invalid result to requeue task, got %s", got.Status)
	}
	if broker.queuedCount(jobID) == 0 {
		t.Fatalf("expected invalid result to enqueue the task again")
	}
}

func TestSubmitResultRejectsInvalidOwnerResult(t *testing.T) {
	manager := newTestManager(t)
	jobID := createTestJob(t, manager, "invalid-owner", "alpha beta", 1)

	if _, err := manager.registerWorker("w1", "browser", jobID); err != nil {
		t.Fatalf("registerWorker: %v", err)
	}
	next, err := manager.nextTask(jobID, "w1")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)

	if _, err := manager.submitResult(jobID, resultPayload{
		TaskID:     taskID,
		ChunkID:    task["chunkIndex"].(int),
		WorkerID:   "w1",
		WordCounts: map[string]int{"fake": 99},
		LineCount:  1,
	}); err != nil {
		t.Fatalf("submitResult invalid: %v", err)
	}

	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskQueued {
		t.Fatalf("expected invalid owner result to requeue task, got %s", got.Status)
	}
	if got.WorkerID != "" {
		t.Fatalf("expected invalid owner result to clear worker ownership, got %s", got.WorkerID)
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if len(manager.jobs[jobID].Aggregated) != 0 {
		t.Fatalf("expected rejected result to keep aggregate empty, got %#v", manager.jobs[jobID].Aggregated)
	}
	if manager.workers["w1"].ResultsRejected != 1 {
		t.Fatalf("expected one rejected result, got %d", manager.workers["w1"].ResultsRejected)
	}
}

func TestSubmitResultFailsAfterRepeatedInvalidResults(t *testing.T) {
	originalMaxAttempts := maxAttempts
	defer func() { maxAttempts = originalMaxAttempts }()
	maxAttempts = 1

	manager := newTestManager(t)
	jobID := createTestJob(t, manager, "invalid-fail", "alpha beta", 1)

	if _, err := manager.registerWorker("w1", "browser", jobID); err != nil {
		t.Fatalf("registerWorker: %v", err)
	}
	next, err := manager.nextTask(jobID, "w1")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)

	if _, err := manager.submitResult(jobID, resultPayload{
		TaskID:     taskID,
		ChunkID:    task["chunkIndex"].(int),
		WorkerID:   "w1",
		WordCounts: map[string]int{"fake": 99},
		LineCount:  1,
	}); err != nil {
		t.Fatalf("submitResult invalid: %v", err)
	}

	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskFailed {
		t.Fatalf("expected invalid result at attempt limit to fail task, got %s", got.Status)
	}
}

func TestReapStaleRequeuesLeasedTask(t *testing.T) {
	originalWorkerTTL := workerTTL
	originalTaskLease := taskLease
	originalMaxAttempts := maxAttempts
	defer func() {
		workerTTL = originalWorkerTTL
		taskLease = originalTaskLease
		maxAttempts = originalMaxAttempts
	}()
	workerTTL = time.Hour
	taskLease = time.Nanosecond
	maxAttempts = 3

	manager := newTestManager(t)
	jobID := createTestJob(t, manager, "lease-requeue", "alpha beta", 1)
	if _, err := manager.registerWorker("w1", "browser", jobID); err != nil {
		t.Fatalf("registerWorker: %v", err)
	}
	next, err := manager.nextTask(jobID, "w1")
	if err != nil {
		t.Fatalf("nextTask: %v", err)
	}
	task := next["task"].(map[string]any)
	taskID := task["id"].(string)
	time.Sleep(time.Millisecond)

	if _, err := manager.getJob(jobID); err != nil {
		t.Fatalf("getJob: %v", err)
	}
	got := findTask(t, manager, jobID, taskID)
	if got.Status != taskQueued {
		t.Fatalf("expected stale lease to requeue task, got %s", got.Status)
	}
	if got.WorkerID != "" {
		t.Fatalf("expected stale lease to clear worker ownership, got %s", got.WorkerID)
	}
}

func TestUpdateJobPreservesNameWhenBlank(t *testing.T) {
	manager := newTestManager(t)
	jobID := createTestJob(t, manager, "Named Job", "a\nb", 1)

	job, err := manager.updateJob(jobID, "", "a\nb\nc", 1)
	if err != nil {
		t.Fatalf("updateJob: %v", err)
	}
	if job["name"] != "Named Job" {
		t.Fatalf("expected name to stay unchanged, got %#v", job["name"])
	}
}

func TestHealthCountsOnlyRunningJobs(t *testing.T) {
	manager := newTestManager(t)
	createTestJob(t, manager, "queued", "a\nb", 1)

	canceledID := createTestJob(t, manager, "canceled", "a\nb", 1)
	if _, err := manager.cancelJob(canceledID); err != nil {
		t.Fatalf("cancelJob: %v", err)
	}

	runningID := createTestJob(t, manager, "running", "a\nb", 1)
	if _, err := manager.registerWorker("runner", "browser", runningID); err != nil {
		t.Fatalf("registerWorker: %v", err)
	}
	if _, err := manager.nextTask(runningID, "runner"); err != nil {
		t.Fatalf("nextTask: %v", err)
	}

	health := manager.health()
	if got := health["runningJobs"].(int); got != 1 {
		t.Fatalf("expected exactly 1 running job, got %d", got)
	}
}

func TestApplyRuntimeConfigIncludesWorkerRetention(t *testing.T) {
	originalWorkerTTL := workerTTL
	originalTaskLease := taskLease
	originalWorkerRetention := workerRetention
	originalMaxAttempts := maxAttempts
	defer func() {
		workerTTL = originalWorkerTTL
		taskLease = originalTaskLease
		workerRetention = originalWorkerRetention
		maxAttempts = originalMaxAttempts
	}()

	cfg := appConfig{
		WorkerTTL:       11 * time.Second,
		TaskLease:       7 * time.Second,
		WorkerRetention: 99 * time.Second,
		MaxAttempts:     5,
	}
	applyRuntimeConfig(cfg)

	if workerTTL != cfg.WorkerTTL {
		t.Fatalf("expected workerTTL %s, got %s", cfg.WorkerTTL, workerTTL)
	}
	if taskLease != cfg.TaskLease {
		t.Fatalf("expected taskLease %s, got %s", cfg.TaskLease, taskLease)
	}
	if workerRetention != cfg.WorkerRetention {
		t.Fatalf("expected workerRetention %s, got %s", cfg.WorkerRetention, workerRetention)
	}
	if maxAttempts != cfg.MaxAttempts {
		t.Fatalf("expected maxAttempts %d, got %d", cfg.MaxAttempts, maxAttempts)
	}
}
