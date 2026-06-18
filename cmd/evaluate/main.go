package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/BH3GEI/swarm-compute-demo/internal/wordcount"
)

type client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

type task struct {
	ID         string   `json:"id"`
	ChunkIndex int      `json:"chunkIndex"`
	Lines      []string `json:"lines"`
}

type nextTaskResponse struct {
	Done bool  `json:"done"`
	Task *task `json:"task"`
}

type jobDetail struct {
	ID              string         `json:"id"`
	Name            string         `json:"name"`
	State           string         `json:"state"`
	TotalChunks     int            `json:"totalChunks"`
	CompletedChunks int            `json:"completedChunks"`
	FailedChunks    int            `json:"failedChunks"`
	Aggregated      map[string]int `json:"aggregated"`
	Tasks           []taskView     `json:"tasks"`
}

type taskView struct {
	ID         string `json:"id"`
	ChunkIndex int    `json:"chunkIndex"`
	Status     string `json:"status"`
	WorkerID   string `json:"workerId"`
	Attempts   int    `json:"attempts"`
}

type workerView struct {
	ID              string `json:"id"`
	ResultsRejected int    `json:"resultsRejected"`
}

type scenarioResult struct {
	Scenario        string  `json:"scenario"`
	Workers         int     `json:"workers,omitempty"`
	Lines           int     `json:"lines,omitempty"`
	Chunks          int     `json:"chunks,omitempty"`
	DurationMS      int64   `json:"durationMs"`
	ChunksPerSecond float64 `json:"chunksPerSecond,omitempty"`
	Passed          bool    `json:"passed"`
	Detail          string  `json:"detail"`
}

func main() {
	baseURL := flag.String("base-url", getenv("SWARM_COMPUTE_BASE_URL", "http://127.0.0.1:8080"), "master base URL")
	apiKey := flag.String("api-key", os.Getenv("SWARM_COMPUTE_API_KEY"), "optional API key")
	workers := flag.Int("workers", 4, "browser worker count to simulate")
	lines := flag.Int("lines", 240, "synthetic corpus line count")
	chunkSize := flag.Int("chunk-size", 6, "lines per task chunk")
	leaseWait := flag.Duration("lease-wait", 1200*time.Millisecond, "wait before checking lease recovery")
	outDir := flag.String("out", "outputs/evaluation", "output directory")
	flag.Parse()

	c := &client{
		baseURL: strings.TrimRight(*baseURL, "/"),
		apiKey:  *apiKey,
		http:    &http.Client{Timeout: 10 * time.Second},
	}

	startedAt := time.Now().UTC()
	results := []scenarioResult{
		runThroughputScenario(c, *workers, *lines, *chunkSize),
		runWrongWorkerScenario(c),
		runInvalidResultScenario(c),
		runLeaseRecoveryScenario(c, *leaseWait),
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "create output dir: %v\n", err)
		os.Exit(1)
	}
	if err := writeJSON(filepath.Join(*outDir, "latest.json"), startedAt, results); err != nil {
		fmt.Fprintf(os.Stderr, "write json: %v\n", err)
		os.Exit(1)
	}
	if err := writeCSV(filepath.Join(*outDir, "latest.csv"), results); err != nil {
		fmt.Fprintf(os.Stderr, "write csv: %v\n", err)
		os.Exit(1)
	}

	allPassed := true
	for _, result := range results {
		status := "PASS"
		if !result.Passed {
			status = "FAIL"
			allPassed = false
		}
		fmt.Printf("%s %-28s %s\n", status, result.Scenario, result.Detail)
	}
	fmt.Printf("wrote %s and %s\n", filepath.Join(*outDir, "latest.json"), filepath.Join(*outDir, "latest.csv"))
	if !allPassed {
		os.Exit(1)
	}
}

func runThroughputScenario(c *client, workers, lines, chunkSize int) scenarioResult {
	start := time.Now()
	corpusLines := syntheticCorpus(lines)
	expected := wordcount.Count(corpusLines)
	job, err := c.createJob("evaluation-throughput", strings.Join(corpusLines, "\n"), chunkSize)
	if err != nil {
		return fail("throughput", time.Since(start), err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		workerID := fmt.Sprintf("eval-w%d", i+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.registerWorker(workerID, job.ID); err != nil {
				errCh <- err
				return
			}
			defer func() { _ = c.unregisterWorker(workerID) }()
			for {
				select {
				case <-ctx.Done():
					errCh <- ctx.Err()
					return
				default:
				}
				next, err := c.nextTask(job.ID, workerID)
				if err != nil {
					errCh <- err
					return
				}
				if next.Done {
					return
				}
				if next.Task == nil {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				counts := wordcount.Count(next.Task.Lines)
				if _, err := c.submitResult(job.ID, next.Task.ID, next.Task.ChunkIndex, workerID, counts, len(next.Task.Lines)); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return fail("throughput", time.Since(start), err)
		}
	}

	final, err := c.getJob(job.ID)
	if err != nil {
		return fail("throughput", time.Since(start), err)
	}
	duration := time.Since(start)
	passed := final.State == "completed" && wordcount.Equal(final.Aggregated, expected)
	detail := fmt.Sprintf("%d chunks completed by %d workers; exact aggregate verified", final.CompletedChunks, workers)
	if !passed {
		detail = fmt.Sprintf("state=%s completed=%d/%d aggregateMatch=%v", final.State, final.CompletedChunks, final.TotalChunks, wordcount.Equal(final.Aggregated, expected))
	}
	chunksPerSecond := 0.0
	if duration.Seconds() > 0 {
		chunksPerSecond = float64(final.CompletedChunks) / duration.Seconds()
	}
	return scenarioResult{
		Scenario:        "throughput",
		Workers:         workers,
		Lines:           lines,
		Chunks:          final.TotalChunks,
		DurationMS:      duration.Milliseconds(),
		ChunksPerSecond: chunksPerSecond,
		Passed:          passed,
		Detail:          detail,
	}
}

func runWrongWorkerScenario(c *client) scenarioResult {
	start := time.Now()
	job, err := c.createJob("evaluation-wrong-worker", "alpha beta", 1)
	if err != nil {
		return fail("wrong_worker_rejected", time.Since(start), err)
	}
	if err := c.registerWorker("owner", job.ID); err != nil {
		return fail("wrong_worker_rejected", time.Since(start), err)
	}
	if err := c.registerWorker("attacker", job.ID); err != nil {
		return fail("wrong_worker_rejected", time.Since(start), err)
	}
	next, err := c.nextTask(job.ID, "owner")
	if err != nil {
		return fail("wrong_worker_rejected", time.Since(start), err)
	}
	if _, err := c.submitResult(job.ID, next.Task.ID, next.Task.ChunkIndex, "attacker", map[string]int{"fake": 99}, 1); err != nil {
		return fail("wrong_worker_rejected", time.Since(start), err)
	}
	final, err := c.getJob(job.ID)
	if err != nil {
		return fail("wrong_worker_rejected", time.Since(start), err)
	}
	passed := len(final.Tasks) == 1 && final.Tasks[0].Status == "assigned" && final.Tasks[0].WorkerID == "owner" && len(final.Aggregated) == 0
	return scenarioResult{
		Scenario:   "wrong_worker_rejected",
		DurationMS: time.Since(start).Milliseconds(),
		Passed:     passed,
		Detail:     fmt.Sprintf("task status=%s owner=%s aggregateWords=%d", final.Tasks[0].Status, final.Tasks[0].WorkerID, len(final.Aggregated)),
	}
}

func runInvalidResultScenario(c *client) scenarioResult {
	start := time.Now()
	job, err := c.createJob("evaluation-invalid-result", "alpha beta", 1)
	if err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	if err := c.registerWorker("validator", job.ID); err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	next, err := c.nextTask(job.ID, "validator")
	if err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	afterBad, err := c.submitResult(job.ID, next.Task.ID, next.Task.ChunkIndex, "validator", map[string]int{"fake": 99}, 1)
	if err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	if len(afterBad.Tasks) != 1 || afterBad.Tasks[0].Status != "queued" {
		return scenarioResult{
			Scenario:   "invalid_result_requeued",
			DurationMS: time.Since(start).Milliseconds(),
			Passed:     false,
			Detail:     fmt.Sprintf("bad result left task status=%s", afterBad.Tasks[0].Status),
		}
	}
	next, err = c.nextTask(job.ID, "validator")
	if err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	counts := wordcount.Count(next.Task.Lines)
	final, err := c.submitResult(job.ID, next.Task.ID, next.Task.ChunkIndex, "validator", counts, len(next.Task.Lines))
	if err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	worker, err := c.getWorker("validator")
	if err != nil {
		return fail("invalid_result_requeued", time.Since(start), err)
	}
	passed := final.State == "completed" && worker.ResultsRejected >= 1
	return scenarioResult{
		Scenario:   "invalid_result_requeued",
		DurationMS: time.Since(start).Milliseconds(),
		Passed:     passed,
		Detail:     fmt.Sprintf("rejected=%d finalState=%s", worker.ResultsRejected, final.State),
	}
}

func runLeaseRecoveryScenario(c *client, leaseWait time.Duration) scenarioResult {
	start := time.Now()
	job, err := c.createJob("evaluation-lease-recovery", "alpha beta", 1)
	if err != nil {
		return fail("lease_recovery", time.Since(start), err)
	}
	if err := c.registerWorker("stale", job.ID); err != nil {
		return fail("lease_recovery", time.Since(start), err)
	}
	first, err := c.nextTask(job.ID, "stale")
	if err != nil {
		return fail("lease_recovery", time.Since(start), err)
	}
	time.Sleep(leaseWait)
	if err := c.registerWorker("rescuer", job.ID); err != nil {
		return fail("lease_recovery", time.Since(start), err)
	}
	recovered, err := c.nextTask(job.ID, "rescuer")
	if err != nil {
		return fail("lease_recovery", time.Since(start), err)
	}
	if recovered.Done || recovered.Task == nil {
		final, _ := c.getJob(job.ID)
		return scenarioResult{
			Scenario:   "lease_recovery",
			DurationMS: time.Since(start).Milliseconds(),
			Passed:     false,
			Detail:     fmt.Sprintf("no recovered task after %s; jobState=%s", leaseWait, final.State),
		}
	}
	counts := wordcount.Count(recovered.Task.Lines)
	final, err := c.submitResult(job.ID, recovered.Task.ID, recovered.Task.ChunkIndex, "rescuer", counts, len(recovered.Task.Lines))
	if err != nil {
		return fail("lease_recovery", time.Since(start), err)
	}
	passed := first.Task.ID == recovered.Task.ID && final.State == "completed" && len(final.Aggregated) > 0
	return scenarioResult{
		Scenario:   "lease_recovery",
		DurationMS: time.Since(start).Milliseconds(),
		Passed:     passed,
		Detail:     fmt.Sprintf("recovered task=%s attempts=%d finalState=%s", recovered.Task.ID, final.Tasks[0].Attempts, final.State),
	}
}

func fail(scenario string, duration time.Duration, err error) scenarioResult {
	return scenarioResult{
		Scenario:   scenario,
		DurationMS: duration.Milliseconds(),
		Passed:     false,
		Detail:     err.Error(),
	}
}

func syntheticCorpus(lines int) []string {
	vocabulary := []string{"browser", "cluster", "worker", "lease", "wasm", "parallel", "task", "heartbeat"}
	result := make([]string, 0, lines)
	for i := 0; i < lines; i++ {
		result = append(result, fmt.Sprintf("%s %s sample-%03d", vocabulary[i%len(vocabulary)], vocabulary[(i*3+1)%len(vocabulary)], i))
	}
	return result
}

func (c *client) createJob(name, rawText string, chunkSize int) (*jobDetail, error) {
	var job jobDetail
	err := c.doJSON(http.MethodPost, "/api/jobs", map[string]any{
		"name":      name,
		"rawText":   rawText,
		"chunkSize": chunkSize,
	}, &job)
	return &job, err
}

func (c *client) getJob(jobID string) (*jobDetail, error) {
	var job jobDetail
	err := c.doJSON(http.MethodGet, "/api/jobs/"+jobID, nil, &job)
	return &job, err
}

func (c *client) registerWorker(workerID, jobID string) error {
	return c.doJSON(http.MethodPost, "/api/workers/register", map[string]any{
		"workerId": workerID,
		"kind":     "evaluation",
		"jobId":    jobID,
	}, nil)
}

func (c *client) unregisterWorker(workerID string) error {
	return c.doJSON(http.MethodPost, "/api/workers/unregister", map[string]any{"workerId": workerID}, nil)
}

func (c *client) getWorker(workerID string) (*workerView, error) {
	var payload struct {
		Workers []workerView `json:"workers"`
	}
	if err := c.doJSON(http.MethodGet, "/api/workers", nil, &payload); err != nil {
		return nil, err
	}
	for _, worker := range payload.Workers {
		if worker.ID == workerID {
			return &worker, nil
		}
	}
	return nil, fmt.Errorf("worker %s not found", workerID)
}

func (c *client) nextTask(jobID, workerID string) (*nextTaskResponse, error) {
	var next nextTaskResponse
	err := c.doJSON(http.MethodGet, fmt.Sprintf("/api/jobs/%s/next-task?workerId=%s", jobID, workerID), nil, &next)
	return &next, err
}

func (c *client) submitResult(jobID, taskID string, chunkID int, workerID string, counts map[string]int, lineCount int) (*jobDetail, error) {
	var job jobDetail
	err := c.doJSON(http.MethodPost, "/api/jobs/"+jobID+"/result", map[string]any{
		"taskId":     taskID,
		"chunkId":    chunkID,
		"workerId":   workerID,
		"wordCounts": counts,
		"lineCount":  lineCount,
	}, &job)
	return &job, err
}

func (c *client) doJSON(method, path string, payload any, out any) error {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("%s %s: %s", method, path, strings.TrimSpace(string(data)))
	}
	if out == nil || len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, out)
}

func writeJSON(path string, startedAt time.Time, results []scenarioResult) error {
	payload := map[string]any{
		"startedAt": startedAt.Format(time.RFC3339),
		"results":   results,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func writeCSV(path string, results []scenarioResult) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	writer := csv.NewWriter(file)
	defer writer.Flush()
	if err := writer.Write([]string{"scenario", "passed", "workers", "lines", "chunks", "duration_ms", "chunks_per_second", "detail"}); err != nil {
		return err
	}
	for _, result := range results {
		if err := writer.Write([]string{
			result.Scenario,
			fmt.Sprintf("%t", result.Passed),
			fmt.Sprintf("%d", result.Workers),
			fmt.Sprintf("%d", result.Lines),
			fmt.Sprintf("%d", result.Chunks),
			fmt.Sprintf("%d", result.DurationMS),
			fmt.Sprintf("%.3f", result.ChunksPerSecond),
			result.Detail,
		}); err != nil {
			return err
		}
	}
	return nil
}

func getenv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}
