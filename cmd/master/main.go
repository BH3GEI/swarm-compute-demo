package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/BH3GEI/swarm-compute-demo/internal/wordcount"
)

const (
	defaultListenAddr      = "127.0.0.1:8080"
	defaultStatePath       = "data/state.json"
	defaultWorkerTTL       = 30 * time.Second
	defaultTaskLease       = 20 * time.Second
	defaultWorkerRetention = 45 * time.Second
	defaultMaxAttempts     = 3
)

var (
	workerTTL       = defaultWorkerTTL
	taskLease       = defaultTaskLease
	workerRetention = defaultWorkerRetention
	maxAttempts     = defaultMaxAttempts
)

type taskStatus string

const (
	taskQueued   taskStatus = "queued"
	taskAssigned taskStatus = "assigned"
	taskDone     taskStatus = "done"
	taskFailed   taskStatus = "failed"
	taskCanceled taskStatus = "canceled"
)

type jobTask struct {
	ID         string         `json:"id"`
	ChunkIndex int            `json:"chunkIndex"`
	Lines      []string       `json:"lines"`
	Status     taskStatus     `json:"status"`
	WorkerID   string         `json:"workerId,omitempty"`
	Attempts   int            `json:"attempts"`
	AssignedAt *time.Time     `json:"assignedAt,omitempty"`
	WordCounts map[string]int `json:"wordCounts,omitempty"`
	LineCount  int            `json:"lineCount"`
	UpdatedAt  time.Time      `json:"updatedAt"`
}

type jobRecord struct {
	ID         string         `json:"id"`
	Name       string         `json:"name"`
	RawText    string         `json:"rawText"`
	ChunkSize  int            `json:"chunkSize"`
	Tasks      []*jobTask     `json:"tasks"`
	Aggregated map[string]int `json:"aggregated"`
	Workers    map[string]int `json:"workers"`
	CreatedAt  time.Time      `json:"createdAt"`
	UpdatedAt  time.Time      `json:"updatedAt"`
}

type workerRecord struct {
	ID              string    `json:"id"`
	Kind            string    `json:"kind"`
	CurrentJobID    string    `json:"currentJobId,omitempty"`
	TasksDone       int       `json:"tasksDone"`
	ResultsRejected int       `json:"resultsRejected"`
	LastSeenAt      time.Time `json:"lastSeenAt"`
	CreatedAt       time.Time `json:"createdAt"`
}

type stateFile struct {
	Jobs      []*jobRecord    `json:"jobs"`
	Workers   []*workerRecord `json:"workers"`
	UpdatedAt time.Time       `json:"updatedAt"`
}

type apiError struct {
	Error string `json:"error"`
}

type resultPayload struct {
	TaskID     string         `json:"taskId"`
	ChunkID    int            `json:"chunkId"`
	WorkerID   string         `json:"workerId"`
	WordCounts map[string]int `json:"wordCounts"`
	LineCount  int            `json:"lineCount"`
}

type appConfig struct {
	ListenAddr          string
	StatePath           string
	APIKey              string
	AllowOrigin         string
	Broker              string
	RabbitMQURL         string
	RabbitMQQueuePrefix string
	WorkerTTL           time.Duration
	TaskLease           time.Duration
	WorkerRetention     time.Duration
	MaxAttempts         int
}

func applyRuntimeConfig(cfg appConfig) {
	workerTTL = cfg.WorkerTTL
	taskLease = cfg.TaskLease
	workerRetention = cfg.WorkerRetention
	maxAttempts = cfg.MaxAttempts
}

type jobManager struct {
	mu       sync.Mutex
	state    string
	jobs     map[string]*jobRecord
	jobOrder []string
	workers  map[string]*workerRecord
	broker   taskBroker
}

func newJobManager(state string, broker taskBroker) *jobManager {
	return &jobManager{
		state:   state,
		jobs:    make(map[string]*jobRecord),
		workers: make(map[string]*workerRecord),
		broker:  broker,
	}
}

func loadConfig() appConfig {
	cfg := appConfig{
		ListenAddr:          strings.TrimSpace(os.Getenv("SWARM_COMPUTE_ADDR")),
		StatePath:           strings.TrimSpace(os.Getenv("SWARM_COMPUTE_STATE_PATH")),
		APIKey:              strings.TrimSpace(os.Getenv("SWARM_COMPUTE_API_KEY")),
		AllowOrigin:         strings.TrimSpace(os.Getenv("SWARM_COMPUTE_ALLOW_ORIGIN")),
		Broker:              strings.TrimSpace(os.Getenv("SWARM_COMPUTE_BROKER")),
		RabbitMQURL:         strings.TrimSpace(os.Getenv("SWARM_COMPUTE_RABBITMQ_URL")),
		RabbitMQQueuePrefix: strings.TrimSpace(os.Getenv("SWARM_COMPUTE_RABBITMQ_QUEUE_PREFIX")),
		WorkerTTL:           durationFromEnv("SWARM_COMPUTE_WORKER_TTL", defaultWorkerTTL),
		TaskLease:           durationFromEnv("SWARM_COMPUTE_TASK_LEASE", defaultTaskLease),
		WorkerRetention:     durationFromEnv("SWARM_COMPUTE_WORKER_RETENTION", defaultWorkerRetention),
		MaxAttempts:         intFromEnv("SWARM_COMPUTE_MAX_ATTEMPTS", defaultMaxAttempts),
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = defaultListenAddr
	}
	if cfg.StatePath == "" {
		cfg.StatePath = defaultStatePath
	}
	if cfg.AllowOrigin == "" {
		cfg.AllowOrigin = "*"
	}
	if cfg.Broker == "" {
		cfg.Broker = "memory"
	}
	if cfg.RabbitMQURL == "" {
		cfg.RabbitMQURL = "amqp://guest:guest@127.0.0.1:5672/"
	}
	if cfg.RabbitMQQueuePrefix == "" {
		cfg.RabbitMQQueuePrefix = "swarm_compute_tasks"
	}
	if cfg.WorkerRetention < cfg.WorkerTTL {
		cfg.WorkerRetention = cfg.WorkerTTL * 2
	}
	return cfg
}

func intFromEnv(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	var value int
	_, err := fmt.Sscanf(raw, "%d", &value)
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

func durationFromEnv(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

func (m *jobManager) load() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	data, err := os.ReadFile(m.state)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	var state stateFile
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	m.jobs = make(map[string]*jobRecord, len(state.Jobs))
	m.workers = make(map[string]*workerRecord, len(state.Workers))
	m.jobOrder = m.jobOrder[:0]
	for _, job := range state.Jobs {
		if job.Aggregated == nil {
			job.Aggregated = make(map[string]int)
		}
		if job.Workers == nil {
			job.Workers = make(map[string]int)
		}
		m.jobs[job.ID] = job
		m.jobOrder = append(m.jobOrder, job.ID)
	}
	for _, worker := range state.Workers {
		m.workers[worker.ID] = worker
	}
	return nil
}

func (m *jobManager) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(m.state), 0o755); err != nil {
		return err
	}

	state := stateFile{UpdatedAt: time.Now()}
	for _, id := range m.jobOrder {
		if job, ok := m.jobs[id]; ok {
			state.Jobs = append(state.Jobs, job)
		}
	}
	for _, worker := range m.workers {
		state.Workers = append(state.Workers, worker)
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	tmp := m.state + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, m.state)
}

func (m *jobManager) ensureDefaultJob(rawText string, chunkSize int) (*jobRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.jobOrder) > 0 {
		return m.jobs[m.jobOrder[0]], nil
	}

	job := buildJob("Demo Corpus", rawText, chunkSize)
	m.jobs[job.ID] = job
	m.jobOrder = append(m.jobOrder, job.ID)
	return job, m.saveLocked()
}

func buildJob(name, rawText string, chunkSize int) *jobRecord {
	if chunkSize <= 0 {
		chunkSize = 3
	}
	lines := normalizeLines(rawText)
	now := time.Now()
	id := fmt.Sprintf("job-%d", now.UnixNano())
	job := &jobRecord{
		ID:         id,
		Name:       name,
		RawText:    rawText,
		ChunkSize:  chunkSize,
		Aggregated: make(map[string]int),
		Workers:    make(map[string]int),
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	for i := 0; i < len(lines); i += chunkSize {
		end := min(i+chunkSize, len(lines))
		job.Tasks = append(job.Tasks, &jobTask{
			ID:         fmt.Sprintf("%s-task-%03d", id, len(job.Tasks)),
			ChunkIndex: len(job.Tasks),
			Lines:      lines[i:end],
			Status:     taskQueued,
			UpdatedAt:  now,
		})
	}
	return job
}

func (m *jobManager) listJobs() []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	list := make([]map[string]any, 0, len(m.jobOrder))
	for i := len(m.jobOrder) - 1; i >= 0; i-- {
		id := m.jobOrder[i]
		if job, ok := m.jobs[id]; ok {
			list = append(list, summarizeJob(job))
		}
	}
	return list
}

func (m *jobManager) createJob(name, rawText string, chunkSize int) (map[string]any, error) {
	lines := normalizeLines(rawText)
	if len(lines) == 0 {
		return nil, fmt.Errorf("corpus must contain at least one non-empty line")
	}
	if strings.TrimSpace(name) == "" {
		name = fmt.Sprintf("Job %s", time.Now().Format("15:04:05"))
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	job := buildJob(name, rawText, chunkSize)
	m.jobs[job.ID] = job
	m.jobOrder = append(m.jobOrder, job.ID)
	if err := m.enqueueQueuedTasksLocked(job); err != nil {
		return nil, err
	}
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(job), nil
}

func (m *jobManager) resetJob(jobID string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}
	resetJobState(job)
	if err := m.enqueueQueuedTasksLocked(job); err != nil {
		return nil, err
	}
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(job), nil
}

func (m *jobManager) cancelJob(jobID string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}

	now := time.Now()
	for _, task := range job.Tasks {
		if task.Status == taskDone || task.Status == taskFailed || task.Status == taskCanceled {
			continue
		}
		task.Status = taskCanceled
		task.WorkerID = ""
		task.AssignedAt = nil
		task.UpdatedAt = now
	}
	job.UpdatedAt = now
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(job), nil
}

func (m *jobManager) retryFailedTasks(jobID string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}

	now := time.Now()
	for _, task := range job.Tasks {
		if task.Status != taskFailed {
			continue
		}
		task.Status = taskQueued
		task.WorkerID = ""
		task.AssignedAt = nil
		task.Attempts = 0
		task.UpdatedAt = now
		if err := m.enqueueTaskLocked(job.ID, task); err != nil {
			return nil, err
		}
	}
	job.UpdatedAt = now
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(job), nil
}

func resetJobState(job *jobRecord) {
	job.Aggregated = make(map[string]int)
	job.Workers = make(map[string]int)
	job.UpdatedAt = time.Now()
	for _, task := range job.Tasks {
		task.Status = taskQueued
		task.WorkerID = ""
		task.AssignedAt = nil
		task.Attempts = 0
		task.WordCounts = nil
		task.LineCount = 0
		task.UpdatedAt = time.Now()
	}
}

func (m *jobManager) updateJob(jobID, name, rawText string, chunkSize int) (map[string]any, error) {
	lines := normalizeLines(rawText)
	if len(lines) == 0 {
		return nil, fmt.Errorf("corpus must contain at least one non-empty line")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	current, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}
	if strings.TrimSpace(name) == "" {
		name = current.Name
	}

	updated := buildJob(name, rawText, chunkSize)
	updated.ID = jobID
	updated.CreatedAt = current.CreatedAt
	for index, task := range updated.Tasks {
		task.ID = fmt.Sprintf("%s-task-%03d", jobID, index)
	}
	m.jobs[jobID] = updated
	if err := m.enqueueQueuedTasksLocked(updated); err != nil {
		return nil, err
	}
	for i, id := range m.jobOrder {
		if id == jobID {
			m.jobOrder[i] = jobID
			break
		}
	}
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(updated), nil
}

func (m *jobManager) deleteJob(jobID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.jobs[jobID]; !ok {
		return fmt.Errorf("job not found")
	}

	delete(m.jobs, jobID)
	filtered := m.jobOrder[:0]
	for _, id := range m.jobOrder {
		if id != jobID {
			filtered = append(filtered, id)
		}
	}
	m.jobOrder = filtered

	for _, worker := range m.workers {
		if worker.CurrentJobID == jobID {
			worker.CurrentJobID = ""
		}
	}

	return m.saveLocked()
}

func (m *jobManager) getJob(jobID string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}
	return detailJob(job), nil
}

func (m *jobManager) nextTask(jobID, workerID string) (map[string]any, error) {
	if m.broker != nil && m.broker.QueueBacked() {
		return m.nextTaskFromBroker(jobID, workerID)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}
	m.ensureWorkerLocked(workerID, "browser", jobID)

	for _, task := range job.Tasks {
		if task.Status != taskQueued {
			continue
		}
		now := time.Now()
		task.Status = taskAssigned
		task.WorkerID = workerID
		task.Attempts++
		task.AssignedAt = &now
		task.UpdatedAt = now
		job.UpdatedAt = now
		m.workers[workerID].CurrentJobID = jobID
		m.workers[workerID].LastSeenAt = now
		if err := m.saveLocked(); err != nil {
			return nil, err
		}
		return nextTaskResponse(task), nil
	}

	return map[string]any{"done": true}, nil
}

func (m *jobManager) nextTaskFromBroker(jobID, workerID string) (map[string]any, error) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		delivery, err := m.broker.DequeueTask(jobID, 250*time.Millisecond)
		if err != nil {
			return nil, err
		}
		if delivery == nil {
			done, err := m.requeueIfBrokerIsEmpty(jobID, workerID)
			if err != nil {
				return nil, err
			}
			if done || time.Now().After(deadline) {
				return map[string]any{"done": true}, nil
			}
			continue
		}

		response, accepted, err := m.assignBrokerTask(jobID, workerID, delivery.TaskID)
		if err != nil {
			_ = delivery.Nack(true)
			return nil, err
		}
		if err := delivery.Ack(); err != nil {
			return nil, err
		}
		if accepted {
			return response, nil
		}
		if time.Now().After(deadline) {
			return map[string]any{"done": true}, nil
		}
	}
}

func (m *jobManager) requeueIfBrokerIsEmpty(jobID, workerID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	job, ok := m.jobs[jobID]
	if !ok {
		return true, fmt.Errorf("job not found")
	}
	m.ensureWorkerLocked(workerID, "browser", jobID)
	if !hasQueuedTask(job) {
		return true, nil
	}
	if err := m.enqueueQueuedTasksLocked(job); err != nil {
		return false, err
	}
	return false, nil
}

func (m *jobManager) assignBrokerTask(jobID, workerID, taskID string) (map[string]any, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, false, fmt.Errorf("job not found")
	}
	m.ensureWorkerLocked(workerID, "browser", jobID)

	task := findJobTask(job, taskID)
	if task == nil || task.Status != taskQueued {
		return nil, false, nil
	}

	now := time.Now()
	task.Status = taskAssigned
	task.WorkerID = workerID
	task.Attempts++
	task.AssignedAt = &now
	task.UpdatedAt = now
	job.UpdatedAt = now
	m.workers[workerID].CurrentJobID = jobID
	m.workers[workerID].LastSeenAt = now
	if err := m.saveLocked(); err != nil {
		return nil, false, err
	}
	return nextTaskResponse(task), true, nil
}

func (m *jobManager) submitResult(jobID string, payload resultPayload) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job not found")
	}
	m.ensureWorkerLocked(payload.WorkerID, "browser", jobID)

	var target *jobTask
	for _, task := range job.Tasks {
		if task.ID == payload.TaskID {
			target = task
			break
		}
	}
	if target == nil {
		return nil, fmt.Errorf("task not found")
	}

	if target.Status == taskDone {
		return detailJob(job), nil
	}
	if target.Status != taskAssigned || target.WorkerID != payload.WorkerID {
		return detailJob(job), nil
	}

	if !validTaskResult(target, payload) {
		return m.rejectResultLocked(job, target, payload.WorkerID)
	}

	target.Status = taskDone
	target.WorkerID = payload.WorkerID
	target.AssignedAt = nil
	target.WordCounts = payload.WordCounts
	target.LineCount = payload.LineCount
	target.UpdatedAt = time.Now()
	job.Workers[payload.WorkerID]++
	m.workers[payload.WorkerID].TasksDone++
	m.workers[payload.WorkerID].CurrentJobID = jobID
	m.workers[payload.WorkerID].LastSeenAt = time.Now()
	for word, count := range payload.WordCounts {
		job.Aggregated[word] += count
	}
	job.UpdatedAt = time.Now()

	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(job), nil
}

func (m *jobManager) rejectResultLocked(job *jobRecord, task *jobTask, workerID string) (map[string]any, error) {
	now := time.Now()
	if worker, ok := m.workers[workerID]; ok {
		worker.ResultsRejected++
		worker.LastSeenAt = now
	}
	if task.Attempts >= maxAttempts {
		task.Status = taskFailed
	} else {
		task.Status = taskQueued
	}
	task.WorkerID = ""
	task.AssignedAt = nil
	task.WordCounts = nil
	task.LineCount = 0
	task.UpdatedAt = now
	job.UpdatedAt = now
	if err := m.enqueueTaskLocked(job.ID, task); err != nil {
		return nil, err
	}
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return detailJob(job), nil
}

func (m *jobManager) ensureWorkerLocked(workerID, kind, jobID string) {
	if workerID == "" {
		workerID = "anonymous-worker"
	}
	if worker, ok := m.workers[workerID]; ok {
		worker.Kind = kind
		worker.CurrentJobID = jobID
		worker.LastSeenAt = time.Now()
		return
	}
	now := time.Now()
	m.workers[workerID] = &workerRecord{
		ID:           workerID,
		Kind:         kind,
		CurrentJobID: jobID,
		LastSeenAt:   now,
		CreatedAt:    now,
	}
}

func (m *jobManager) registerWorker(workerID, kind, jobID string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if strings.TrimSpace(workerID) == "" {
		return nil, fmt.Errorf("workerId is required")
	}
	if strings.TrimSpace(kind) == "" {
		kind = "browser"
	}
	m.ensureWorkerLocked(workerID, kind, jobID)
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return workerView(m.workers[workerID]), nil
}

func (m *jobManager) heartbeatWorker(workerID, jobID string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	worker, ok := m.workers[workerID]
	if !ok {
		return nil, fmt.Errorf("worker not found")
	}
	worker.LastSeenAt = time.Now()
	if jobID != "" {
		worker.CurrentJobID = jobID
	}
	if err := m.saveLocked(); err != nil {
		return nil, err
	}
	return workerView(worker), nil
}

func (m *jobManager) unregisterWorker(workerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.workers[workerID]; !ok {
		return nil
	}
	delete(m.workers, workerID)
	return m.saveLocked()
}

func (m *jobManager) listWorkers() []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	rows := make([]map[string]any, 0, len(m.workers))
	for _, worker := range m.workers {
		rows = append(rows, workerView(worker))
	}
	sort.Slice(rows, func(i, j int) bool {
		return rows[i]["id"].(string) < rows[j]["id"].(string)
	})
	return rows
}

func (m *jobManager) health() map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapStaleLocked()

	totalJobs := len(m.jobs)
	runningJobs := 0
	queuedTasks := 0
	assignedTasks := 0
	doneTasks := 0
	failedTasks := 0
	canceledTasks := 0
	for _, id := range m.jobOrder {
		job := m.jobs[id]
		completed, _, _, failed, canceled := jobProgress(job)
		if deriveJobState(job, completed, failed, canceled) == "running" {
			runningJobs++
		}
		for _, task := range job.Tasks {
			switch task.Status {
			case taskQueued:
				queuedTasks++
			case taskAssigned:
				assignedTasks++
			case taskDone:
				doneTasks++
			case taskFailed:
				failedTasks++
			case taskCanceled:
				canceledTasks++
			}
		}
	}

	onlineWorkers := 0
	offlineWorkers := 0
	resultsRejected := 0
	for _, worker := range m.workers {
		if time.Since(worker.LastSeenAt) <= workerTTL {
			onlineWorkers++
		} else {
			offlineWorkers++
		}
		resultsRejected += worker.ResultsRejected
	}

	return map[string]any{
		"status":             "ok",
		"totalJobs":          totalJobs,
		"runningJobs":        runningJobs,
		"queuedTasks":        queuedTasks,
		"assignedTasks":      assignedTasks,
		"doneTasks":          doneTasks,
		"failedTasks":        failedTasks,
		"canceledTasks":      canceledTasks,
		"onlineWorkers":      onlineWorkers,
		"offlineWorkers":     offlineWorkers,
		"resultsRejected":    resultsRejected,
		"taskLeaseSec":       int(taskLease.Seconds()),
		"workerTTLSec":       int(workerTTL.Seconds()),
		"workerRetentionSec": int(workerRetention.Seconds()),
		"maxAttempts":        maxAttempts,
		"broker":             m.broker.Name(),
	}
}

func (m *jobManager) reapStaleLocked() {
	now := time.Now()
	changed := false

	for _, job := range m.jobs {
		for _, task := range job.Tasks {
			if task.Status != taskAssigned {
				continue
			}

			workerExpired := false
			if worker, ok := m.workers[task.WorkerID]; ok {
				if now.Sub(worker.LastSeenAt) > workerTTL {
					workerExpired = true
				}
			} else {
				workerExpired = true
			}

			leaseExpired := task.AssignedAt == nil || now.Sub(*task.AssignedAt) > taskLease
			if !workerExpired && !leaseExpired {
				continue
			}

			if task.Attempts >= maxAttempts {
				task.Status = taskFailed
			} else {
				task.Status = taskQueued
				if err := m.enqueueTaskLocked(job.ID, task); err != nil {
					log.Printf("enqueue stale task %s: %v", task.ID, err)
				}
			}
			task.WorkerID = ""
			task.AssignedAt = nil
			task.UpdatedAt = now
			job.UpdatedAt = now
			changed = true
		}
	}

	for workerID, worker := range m.workers {
		if now.Sub(worker.LastSeenAt) <= workerRetention {
			continue
		}
		delete(m.workers, workerID)
		changed = true
	}

	if changed {
		_ = m.saveLocked()
	}
}

func (m *jobManager) enqueueQueuedTasksLocked(job *jobRecord) error {
	for _, task := range job.Tasks {
		if err := m.enqueueTaskLocked(job.ID, task); err != nil {
			return err
		}
	}
	return nil
}

func (m *jobManager) syncQueuedTasks() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range m.jobOrder {
		job, ok := m.jobs[id]
		if !ok {
			continue
		}
		if err := m.enqueueQueuedTasksLocked(job); err != nil {
			return err
		}
	}
	return nil
}

func (m *jobManager) enqueueTaskLocked(jobID string, task *jobTask) error {
	if m.broker == nil || !m.broker.QueueBacked() || task.Status != taskQueued {
		return nil
	}
	return m.broker.EnqueueTask(jobID, task.ID)
}

func hasQueuedTask(job *jobRecord) bool {
	for _, task := range job.Tasks {
		if task.Status == taskQueued {
			return true
		}
	}
	return false
}

func findJobTask(job *jobRecord, taskID string) *jobTask {
	for _, task := range job.Tasks {
		if task.ID == taskID {
			return task
		}
	}
	return nil
}

func nextTaskResponse(task *jobTask) map[string]any {
	return map[string]any{
		"done": false,
		"task": map[string]any{
			"id":         task.ID,
			"chunkIndex": task.ChunkIndex,
			"lines":      task.Lines,
		},
	}
}

func workerView(worker *workerRecord) map[string]any {
	state := "offline"
	if time.Since(worker.LastSeenAt) <= workerTTL {
		state = "online"
	}
	return map[string]any{
		"id":              worker.ID,
		"kind":            worker.Kind,
		"currentJobId":    worker.CurrentJobID,
		"tasksDone":       worker.TasksDone,
		"resultsRejected": worker.ResultsRejected,
		"lastSeenAt":      worker.LastSeenAt,
		"status":          state,
	}
}

func summarizeJob(job *jobRecord) map[string]any {
	completed, processedLines, totalLines, failed, canceled := jobProgress(job)
	return map[string]any{
		"id":             job.ID,
		"name":           job.Name,
		"chunkSize":      job.ChunkSize,
		"totalTasks":     len(job.Tasks),
		"completedTasks": completed,
		"failedTasks":    failed,
		"canceledTasks":  canceled,
		"processedLines": processedLines,
		"totalLines":     totalLines,
		"workers":        len(job.Workers),
		"maxAttempts":    maxAttempts,
		"finished":       completed == len(job.Tasks),
		"state":          deriveJobState(job, completed, failed, canceled),
		"updatedAt":      job.UpdatedAt,
		"createdAt":      job.CreatedAt,
	}
}

func detailJob(job *jobRecord) map[string]any {
	completed, processedLines, totalLines, failed, canceled := jobProgress(job)
	workerRuns := make([]map[string]any, 0, len(job.Workers))
	for workerID, count := range job.Workers {
		workerRuns = append(workerRuns, map[string]any{
			"workerId": workerID,
			"chunks":   count,
		})
	}
	sort.Slice(workerRuns, func(i, j int) bool {
		return workerRuns[i]["workerId"].(string) < workerRuns[j]["workerId"].(string)
	})

	taskRows := make([]map[string]any, 0, len(job.Tasks))
	for _, task := range job.Tasks {
		taskRows = append(taskRows, map[string]any{
			"id":         task.ID,
			"chunkIndex": task.ChunkIndex,
			"lineCount":  len(task.Lines),
			"status":     task.Status,
			"workerId":   task.WorkerID,
			"attempts":   task.Attempts,
			"updatedAt":  task.UpdatedAt,
		})
	}

	return map[string]any{
		"id":                 job.ID,
		"name":               job.Name,
		"rawText":            job.RawText,
		"chunkSize":          job.ChunkSize,
		"corpusCharacters":   len(job.RawText),
		"exampleApplication": "Parallel browser-side document analysis",
		"totalChunks":        len(job.Tasks),
		"completedChunks":    completed,
		"remainingChunks":    len(job.Tasks) - completed,
		"failedChunks":       failed,
		"canceledChunks":     canceled,
		"totalLines":         totalLines,
		"processedLines":     processedLines,
		"registeredWorkers":  workerRuns,
		"maxAttempts":        maxAttempts,
		"topWords":           topWords(job.Aggregated, 10),
		"aggregated":         copyStringIntMap(job.Aggregated),
		"finished":           completed == len(job.Tasks),
		"state":              deriveJobState(job, completed, failed, canceled),
		"tasks":              taskRows,
		"updatedAt":          job.UpdatedAt,
		"createdAt":          job.CreatedAt,
	}
}

func copyStringIntMap(source map[string]int) map[string]int {
	copy := make(map[string]int, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func deriveJobState(job *jobRecord, completed, failed, canceled int) string {
	total := len(job.Tasks)
	if total == 0 {
		return "empty"
	}
	if completed == total {
		return "completed"
	}
	if canceled+completed == total && canceled > 0 {
		return "canceled"
	}
	if failed+completed == total && failed > 0 {
		return "failed"
	}
	for _, task := range job.Tasks {
		if task.Status == taskAssigned {
			return "running"
		}
	}
	if failed > 0 {
		return "attention"
	}
	return "queued"
}

func jobProgress(job *jobRecord) (completed, processedLines, totalLines, failed, canceled int) {
	for _, task := range job.Tasks {
		totalLines += len(task.Lines)
		if task.Status == taskDone {
			completed++
			processedLines += task.LineCount
		}
		if task.Status == taskFailed {
			failed++
		}
		if task.Status == taskCanceled {
			canceled++
		}
	}
	return completed, processedLines, totalLines, failed, canceled
}

func topWords(counts map[string]int, limit int) []map[string]any {
	type wordCount struct {
		Word  string
		Count int
	}

	rows := make([]wordCount, 0, len(counts))
	for word, count := range counts {
		rows = append(rows, wordCount{Word: word, Count: count})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Count == rows[j].Count {
			return rows[i].Word < rows[j].Word
		}
		return rows[i].Count > rows[j].Count
	})
	if len(rows) > limit {
		rows = rows[:limit]
	}

	result := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		result = append(result, map[string]any{
			"word":  row.Word,
			"count": row.Count,
		})
	}
	return result
}

func loadText(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func normalizeLines(rawText string) []string {
	matches := strings.Split(strings.TrimSpace(rawText), "\n")
	lines := make([]string, 0, len(matches))
	for _, line := range matches {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

func authorize(apiKey string, next http.HandlerFunc) http.HandlerFunc {
	if strings.TrimSpace(apiKey) == "" {
		return next
	}

	return func(w http.ResponseWriter, r *http.Request) {
		provided := strings.TrimSpace(r.Header.Get("X-API-Key"))
		if provided == "" {
			provided = strings.TrimSpace(r.URL.Query().Get("api_key"))
		}
		if provided != apiKey {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next(w, r)
	}
}

func withSecurity(cfg appConfig, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", cfg.AllowOrigin)
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-API-Key")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func validTaskResult(task *jobTask, payload resultPayload) bool {
	return payload.LineCount == len(task.Lines) && wordcount.Equal(payload.WordCounts, wordcount.Count(task.Lines))
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.WriteHeader(status)
	writeJSON(w, apiError{Error: message})
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func main() {
	cfg := loadConfig()
	applyRuntimeConfig(cfg)

	rawText, err := loadText("sample/input.txt")
	if err != nil {
		log.Fatalf("load input: %v", err)
	}

	broker, err := newTaskBroker(cfg)
	if err != nil {
		log.Fatalf("init broker: %v", err)
	}
	defer func() {
		if err := broker.Close(); err != nil {
			log.Printf("close broker: %v", err)
		}
	}()

	manager := newJobManager(cfg.StatePath, broker)
	if err := manager.load(); err != nil {
		log.Fatalf("load state: %v", err)
	}
	job, err := manager.ensureDefaultJob(rawText, 3)
	if err != nil {
		log.Fatalf("seed default job: %v", err)
	}
	if err := manager.syncQueuedTasks(); err != nil {
		log.Fatalf("sync queued tasks: %v", err)
	}
	log.Printf("loaded %d jobs; default job %s (%s)", len(manager.jobOrder), job.ID, job.Name)
	log.Printf("config: addr=%s state=%s allowOrigin=%s broker=%s workerTTL=%s taskLease=%s maxAttempts=%d", cfg.ListenAddr, cfg.StatePath, cfg.AllowOrigin, broker.Name(), cfg.WorkerTTL, cfg.TaskLease, cfg.MaxAttempts)
	if cfg.APIKey != "" {
		log.Printf("api key auth enabled")
	}

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.Dir("web")))

	mux.HandleFunc("/api/jobs", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, map[string]any{"jobs": manager.listJobs()})
		case http.MethodPost:
			var payload struct {
				Name      string `json:"name"`
				RawText   string `json:"rawText"`
				ChunkSize int    `json:"chunkSize"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("decode job: %v", err))
				return
			}
			job, err := manager.createJob(payload.Name, payload.RawText, payload.ChunkSize)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, job)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))

	mux.HandleFunc("/api/workers", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, map[string]any{"workers": manager.listWorkers()})
	}))

	mux.HandleFunc("/api/workers/register", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var payload struct {
			WorkerID string `json:"workerId"`
			Kind     string `json:"kind"`
			JobID    string `json:"jobId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("decode worker register: %v", err))
			return
		}
		worker, err := manager.registerWorker(payload.WorkerID, payload.Kind, payload.JobID)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, worker)
	}))

	mux.HandleFunc("/api/workers/heartbeat", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var payload struct {
			WorkerID string `json:"workerId"`
			JobID    string `json:"jobId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("decode worker heartbeat: %v", err))
			return
		}
		worker, err := manager.heartbeatWorker(payload.WorkerID, payload.JobID)
		if err != nil {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, worker)
	}))

	mux.HandleFunc("/api/workers/unregister", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var payload struct {
			WorkerID string `json:"workerId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("decode worker unregister: %v", err))
			return
		}
		if strings.TrimSpace(payload.WorkerID) == "" {
			writeError(w, http.StatusBadRequest, "workerId is required")
			return
		}
		if err := manager.unregisterWorker(payload.WorkerID); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, map[string]any{"removed": true, "workerId": payload.WorkerID})
	}))

	mux.HandleFunc("/api/health", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		writeJSON(w, manager.health())
	}))

	mux.HandleFunc("/api/metrics", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		health := manager.health()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = fmt.Fprintf(w, "swarm_compute_total_jobs %v\n", health["totalJobs"])
		_, _ = fmt.Fprintf(w, "swarm_compute_running_jobs %v\n", health["runningJobs"])
		_, _ = fmt.Fprintf(w, "swarm_compute_queued_tasks %v\n", health["queuedTasks"])
		_, _ = fmt.Fprintf(w, "swarm_compute_assigned_tasks %v\n", health["assignedTasks"])
		_, _ = fmt.Fprintf(w, "swarm_compute_done_tasks %v\n", health["doneTasks"])
		_, _ = fmt.Fprintf(w, "swarm_compute_failed_tasks %v\n", health["failedTasks"])
		_, _ = fmt.Fprintf(w, "swarm_compute_canceled_tasks %v\n", health["canceledTasks"])
		_, _ = fmt.Fprintf(w, "swarm_compute_online_workers %v\n", health["onlineWorkers"])
		_, _ = fmt.Fprintf(w, "swarm_compute_offline_workers %v\n", health["offlineWorkers"])
		_, _ = fmt.Fprintf(w, "swarm_compute_results_rejected %v\n", health["resultsRejected"])
	}))

	mux.HandleFunc("/api/jobs/", authorize(cfg.APIKey, func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/jobs/")
		path = strings.Trim(path, "/")
		if path == "" {
			http.NotFound(w, r)
			return
		}

		parts := strings.Split(path, "/")
		jobID := parts[0]
		action := ""
		if len(parts) > 1 {
			action = parts[1]
		}

		switch action {
		case "":
			switch r.Method {
			case http.MethodGet:
				job, err := manager.getJob(jobID)
				if err != nil {
					writeError(w, http.StatusNotFound, err.Error())
					return
				}
				writeJSON(w, job)
			case http.MethodPost:
				var payload struct {
					Name      string `json:"name"`
					RawText   string `json:"rawText"`
					ChunkSize int    `json:"chunkSize"`
				}
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					writeError(w, http.StatusBadRequest, fmt.Sprintf("decode update: %v", err))
					return
				}
				job, err := manager.updateJob(jobID, payload.Name, payload.RawText, payload.ChunkSize)
				if err != nil {
					status := http.StatusBadRequest
					if err.Error() == "job not found" {
						status = http.StatusNotFound
					}
					writeError(w, status, err.Error())
					return
				}
				writeJSON(w, job)
			case http.MethodDelete:
				if err := manager.deleteJob(jobID); err != nil {
					writeError(w, http.StatusNotFound, err.Error())
					return
				}
				writeJSON(w, map[string]any{"deleted": true, "jobId": jobID})
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
		case "reset":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			job, err := manager.resetJob(jobID)
			if err != nil {
				writeError(w, http.StatusNotFound, err.Error())
				return
			}
			writeJSON(w, job)
		case "cancel":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			job, err := manager.cancelJob(jobID)
			if err != nil {
				writeError(w, http.StatusNotFound, err.Error())
				return
			}
			writeJSON(w, job)
		case "retry-failed":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			job, err := manager.retryFailedTasks(jobID)
			if err != nil {
				writeError(w, http.StatusNotFound, err.Error())
				return
			}
			writeJSON(w, job)
		case "next-task":
			if r.Method != http.MethodGet {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			workerID := strings.TrimSpace(r.URL.Query().Get("workerId"))
			if workerID == "" {
				workerID = "anonymous-worker"
			}
			task, err := manager.nextTask(jobID, workerID)
			if err != nil {
				writeError(w, http.StatusNotFound, err.Error())
				return
			}
			writeJSON(w, task)
		case "result":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			var payload resultPayload
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("decode result: %v", err))
				return
			}
			job, err := manager.submitResult(jobID, payload)
			if err != nil {
				status := http.StatusBadRequest
				if strings.Contains(err.Error(), "not found") {
					status = http.StatusNotFound
				}
				writeError(w, status, err.Error())
				return
			}
			writeJSON(w, job)
		case "events":
			if r.Method != http.MethodGet {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("Connection", "keep-alive")
			flusher, ok := w.(http.Flusher)
			if !ok {
				writeError(w, http.StatusInternalServerError, "streaming unsupported")
				return
			}

			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			ctx := r.Context()

			sendSnapshot := func() bool {
				jobView, err := manager.getJob(jobID)
				if err != nil {
					_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", `{"error":"job not found"}`)
					flusher.Flush()
					return false
				}
				payload := map[string]any{
					"job":     jobView,
					"workers": manager.listWorkers(),
					"health":  manager.health(),
				}
				data, _ := json.Marshal(payload)
				_, _ = fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", data)
				flusher.Flush()
				return true
			}

			if !sendSnapshot() {
				return
			}

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if !sendSnapshot() {
						return
					}
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))

	log.Printf("serving demo on http://%s", cfg.ListenAddr)
	if err := http.ListenAndServe(cfg.ListenAddr, withSecurity(cfg, mux)); err != nil {
		log.Fatal(err)
	}
}
