package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
)

type scheduledRetry struct {
	job           model.Job
	nextAttemptAt time.Time
}

type testJobQueue struct {
	jobs      []queue.Delivery
	scheduled []scheduledRetry
	completed []queue.Delivery
	failed    []model.Job
	cancel    context.CancelFunc
}

func (q *testJobQueue) Pop(ctx context.Context) (*queue.Delivery, error) {
	if len(q.jobs) == 0 {
		q.cancel()
		return nil, ctx.Err()
	}

	delivery := q.jobs[0]
	q.jobs = q.jobs[1:]
	return &delivery, nil
}

func (q *testJobQueue) ScheduleRetry(_ context.Context, delivery queue.Delivery, job model.Job, _ string, nextAttemptAt time.Time) error {
	q.scheduled = append(q.scheduled, scheduledRetry{job: job, nextAttemptAt: nextAttemptAt})
	job.Status = model.JobStatusQueued
	job.NextAttemptAt = nil
	q.jobs = append(q.jobs, queue.Delivery{Job: job, MessageID: delivery.MessageID + "-retry"})
	return nil
}

func (q *testJobQueue) Complete(_ context.Context, delivery queue.Delivery) error {
	q.completed = append(q.completed, delivery)
	return nil
}

func (q *testJobQueue) Fail(_ context.Context, _ queue.Delivery, job model.Job, _ string) error {
	q.failed = append(q.failed, job)
	return nil
}

func TestRunSchedulesRetryableJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "log"}, MessageID: "message-1"}},
		cancel: cancel,
	}
	var retriesSeen []int
	processor := jobProcessorFunc(func(_ context.Context, job model.Job) error {
		retriesSeen = append(retriesSeen, job.Retries)
		if len(retriesSeen) == 1 {
			return retryableError(errors.New("temporary failure"))
		}
		return nil
	})
	config := retryConfig{MaxRetries: 2, BaseDelay: time.Second, MaxDelay: time.Minute}

	run(ctx, q, processor, config)

	if len(retriesSeen) != 2 || retriesSeen[0] != 0 || retriesSeen[1] != 1 {
		t.Fatalf("processor retry counts = %v, want [0 1]", retriesSeen)
	}
	if len(q.scheduled) != 1 || q.scheduled[0].job.Retries != 1 {
		t.Fatalf("scheduled retries = %v, want one retry with count 1", q.scheduled)
	}
	delay := time.Until(q.scheduled[0].nextAttemptAt)
	if delay < 400*time.Millisecond || delay > time.Second {
		t.Fatalf("retry delay = %s, want between 400ms and 1s", delay)
	}
	if len(q.completed) != 1 || q.completed[0].Job.ID != "job-1" {
		t.Fatalf("completed deliveries = %v, want one completed job", q.completed)
	}
}

func TestRunDoesNotRetryPermanentError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "unknown"}, MessageID: "message-1"}},
		cancel: cancel,
	}
	run(ctx, q, jobProcessorFunc(func(context.Context, model.Job) error {
		return permanentError(errors.New("unknown job type"))
	}), retryConfig{MaxRetries: 3, BaseDelay: time.Second, MaxDelay: time.Minute})

	if len(q.scheduled) != 0 {
		t.Fatalf("scheduled retries = %v, want none", q.scheduled)
	}
	if len(q.failed) != 1 || q.failed[0].Retries != 1 {
		t.Fatalf("failed jobs = %v, want one failed attempt", q.failed)
	}
}

func TestRunFailsAfterRetryLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "log"}, MessageID: "message-1"}},
		cancel: cancel,
	}
	run(ctx, q, jobProcessorFunc(func(context.Context, model.Job) error {
		return retryableError(errors.New("temporary failure"))
	}), retryConfig{MaxRetries: 1, BaseDelay: time.Millisecond, MaxDelay: time.Second})

	if len(q.scheduled) != 1 {
		t.Fatalf("scheduled retries = %d, want 1", len(q.scheduled))
	}
	if len(q.failed) != 1 || q.failed[0].Retries != 2 {
		t.Fatalf("failed jobs = %v, want one failure after two attempts", q.failed)
	}
}

func TestRunRetriesFlakyJobBeforePermanentFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "flaky", Payload: `{"duration":"0s","failure_probability":1}`}, MessageID: "message-1"}},
		cancel: cancel,
	}
	run(ctx, q, handlerRegistry{"flaky": handleFlakyJob}, retryConfig{
		MaxRetries: 2,
		BaseDelay:  time.Millisecond,
		MaxDelay:   time.Millisecond,
	})

	if len(q.scheduled) != 2 {
		t.Fatalf("scheduled retries = %d, want 2", len(q.scheduled))
	}
	if len(q.failed) != 1 || q.failed[0].Retries != 3 {
		t.Fatalf("failed jobs = %#v, want one failed job after 3 attempts", q.failed)
	}
}

func TestRunFinishesActiveJobAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "log"}, MessageID: "message-1"}},
		cancel: cancel,
	}
	started := make(chan struct{})
	release := make(chan struct{})
	processorContextErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		run(ctx, q, jobProcessorFunc(func(jobCtx context.Context, _ model.Job) error {
			close(started)
			<-release
			processorContextErr <- jobCtx.Err()
			return nil
		}), retryConfig{})
		close(done)
	}()

	<-started
	cancel()
	select {
	case <-done:
		t.Fatal("worker stopped before the active job completed")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	<-done

	if err := <-processorContextErr; err != nil {
		t.Fatalf("active job context was canceled: %v", err)
	}
	if len(q.completed) != 1 || q.completed[0].Job.ID != "job-1" {
		t.Fatalf("completed jobs = %v, want the active job to complete", q.completed)
	}
}

func TestRunDoesNotStartJobsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "log"}, MessageID: "message-1"}},
		cancel: cancel,
	}
	processed := false

	run(ctx, q, jobProcessorFunc(func(context.Context, model.Job) error {
		processed = true
		return nil
	}), retryConfig{})

	if processed || len(q.completed) != 0 {
		t.Fatal("worker started a job after shutdown was requested")
	}
}

func TestHandlerRegistry(t *testing.T) {
	seen := false
	registry := handlerRegistry{
		"test": func(_ context.Context, job model.Job) error {
			seen = job.Payload == "payload"
			return nil
		},
	}

	if err := registry.Process(context.Background(), model.Job{Type: "test", Payload: "payload"}); err != nil {
		t.Fatalf("registered handler returned an error: %v", err)
	}
	if !seen {
		t.Fatal("registered handler did not receive the job")
	}

	err := registry.Process(context.Background(), model.Job{Type: "missing"})
	if err == nil || isRetryable(err) {
		t.Fatalf("unknown job error = %v, want permanent failure", err)
	}
}

func TestHTTPJobHandlerClassifiesResponses(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		wantRetry   bool
		wantSuccess bool
	}{
		{name: "success", status: http.StatusCreated, wantSuccess: true},
		{name: "client error is permanent", status: http.StatusBadRequest},
		{name: "server error is retryable", status: http.StatusServiceUnavailable, wantRetry: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Errorf("method = %q, want POST", r.Method)
				}
				if r.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
					t.Errorf("content type = %q", r.Header.Get("Content-Type"))
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read request body: %v", err)
				}
				if string(body) != "hello" {
					t.Errorf("request body = %q, want hello", body)
				}
				w.WriteHeader(tt.status)
			}))
			defer server.Close()

			parsed, err := url.Parse(server.URL)
			if err != nil {
				t.Fatalf("parse server URL: %v", err)
			}
			handler := newHTTPJobHandler(
				map[string]struct{}{parsed.Hostname(): {}},
				newHTTPJobClient(time.Second),
			)
			err = handler(context.Background(), model.Job{Payload: marshalHTTPPayload(t, server.URL, "hello")})
			if tt.wantSuccess && err != nil {
				t.Fatalf("handler error = %v, want success", err)
			}
			if !tt.wantSuccess && err == nil {
				t.Fatal("handler succeeded, want an error")
			}
			if got := isRetryable(err); got != tt.wantRetry {
				t.Fatalf("retryable = %t, want %t; error: %v", got, tt.wantRetry, err)
			}
		})
	}
}

func TestHTTPJobHandlerRejectsDisallowedHostsAndRedirects(t *testing.T) {
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("HTTP handler followed a redirect")
	}))
	defer redirectTarget.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL, http.StatusFound)
	}))
	defer redirect.Close()

	parsed, err := url.Parse(redirect.URL)
	if err != nil {
		t.Fatalf("parse redirect URL: %v", err)
	}
	handler := newHTTPJobHandler(map[string]struct{}{parsed.Hostname(): {}}, newHTTPJobClient(time.Second))
	err = handler(context.Background(), model.Job{Payload: marshalHTTPPayload(t, redirect.URL, "hello")})
	if err == nil || isRetryable(err) {
		t.Fatalf("redirect response error = %v, want permanent failure", err)
	}
	disallowed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("HTTP handler contacted a disallowed host")
	}))
	defer disallowed.Close()
	err = newHTTPJobHandler(nil, newHTTPJobClient(time.Second))(
		context.Background(),
		model.Job{Payload: marshalHTTPPayload(t, disallowed.URL, "hello")},
	)
	if err == nil || isRetryable(err) {
		t.Fatalf("disallowed host error = %v, want permanent failure", err)
	}
}

func TestHTTPJobHandlerRetriesNetworkAndTimeoutErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(100 * time.Millisecond)
	}))
	parsed, err := url.Parse(server.URL)
	if err != nil {
		server.Close()
		t.Fatalf("parse server URL: %v", err)
	}
	timeoutHandler := newHTTPJobHandler(
		map[string]struct{}{parsed.Hostname(): {}},
		newHTTPJobClient(10*time.Millisecond),
	)
	err = timeoutHandler(context.Background(), model.Job{Payload: marshalHTTPPayload(t, server.URL, "hello")})
	server.Close()
	if err == nil || !isRetryable(err) {
		t.Fatalf("timeout error = %v, want retryable failure", err)
	}

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	parsed, err = url.Parse(closedURL)
	if err != nil {
		t.Fatalf("parse closed server URL: %v", err)
	}
	err = newHTTPJobHandler(
		map[string]struct{}{parsed.Hostname(): {}},
		newHTTPJobClient(time.Second),
	)(context.Background(), model.Job{Payload: marshalHTTPPayload(t, closedURL, "hello")})
	if err == nil || !isRetryable(err) {
		t.Fatalf("network error = %v, want retryable failure", err)
	}
}

func TestHTTPJobHandlerRejectsInvalidPayloads(t *testing.T) {
	handler := newHTTPJobHandler(nil, newHTTPJobClient(time.Second))
	for _, payload := range []string{
		`not-json`,
		`{"url":"file:///etc/passwd","body":"hello"}`,
		`{"url":"https://example.test","body":"hello","other":true}`,
		`{"url":"https://example.test","body":"hello"} {}`,
	} {
		err := handler(context.Background(), model.Job{Payload: payload})
		if err == nil || isRetryable(err) {
			t.Errorf("payload %q error = %v, want permanent failure", payload, err)
		}
	}
}

func TestFlakyHandler(t *testing.T) {
	tests := []struct {
		name      string
		payload   string
		wantError bool
		retryable bool
	}{
		{name: "does not fail at zero probability", payload: `{"duration":"0s","failure_probability":0}`},
		{name: "fails at full probability", payload: `{"duration":"0s","failure_probability":1}`, wantError: true, retryable: true},
		{name: "rejects probability outside range", payload: `{"duration":"0s","failure_probability":1.1}`, wantError: true},
		{name: "rejects excessive duration", payload: `{"duration":"6m","failure_probability":0}`, wantError: true},
		{name: "rejects unknown fields", payload: `{"duration":"0s","failure_probability":0,"other":true}`, wantError: true},
		{name: "rejects multiple JSON values", payload: `{"duration":"0s","failure_probability":0} {}`, wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := handleFlakyJob(context.Background(), model.Job{Payload: tt.payload})
			if (err != nil) != tt.wantError {
				t.Fatalf("error = %v, want error %t", err, tt.wantError)
			}
			if err != nil && isRetryable(err) != tt.retryable {
				t.Fatalf("retryable = %t, want %t", isRetryable(err), tt.retryable)
			}
		})
	}
}

func TestFlakyHandlerHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := handleFlakyJob(ctx, model.Job{Payload: `{"duration":"1s","failure_probability":0}`})
	if err == nil || !isRetryable(err) {
		t.Fatalf("canceled job error = %v, want retryable failure", err)
	}
}

func marshalHTTPPayload(t *testing.T, target, body string) string {
	t.Helper()
	payload, err := json.Marshal(httpJobPayload{URL: target, Body: body})
	if err != nil {
		t.Fatalf("marshal HTTP payload: %v", err)
	}
	return string(payload)
}

func TestRetryDelay(t *testing.T) {
	config := retryConfig{BaseDelay: time.Second, MaxDelay: 4 * time.Second}
	tests := []struct {
		retry  int
		random float64
		want   time.Duration
	}{
		{retry: 1, random: 0, want: 500 * time.Millisecond},
		{retry: 1, random: 1, want: time.Second},
		{retry: 2, random: 0, want: time.Second},
		{retry: 2, random: 1, want: 2 * time.Second},
		{retry: 10, random: 1, want: 4 * time.Second},
	}
	for _, tt := range tests {
		if got := config.delay(tt.retry, tt.random); got != tt.want {
			t.Errorf("delay(%d, %v) = %s, want %s", tt.retry, tt.random, got, tt.want)
		}
	}
}

func TestLoadRetryConfig(t *testing.T) {
	t.Setenv("JOB_MAX_RETRIES", "5")
	t.Setenv("JOB_RETRY_BASE_DELAY", "250ms")
	t.Setenv("JOB_RETRY_MAX_DELAY", "10s")

	config, err := loadRetryConfig()
	if err != nil {
		t.Fatalf("load retry config: %v", err)
	}
	if config.MaxRetries != 5 || config.BaseDelay != 250*time.Millisecond || config.MaxDelay != 10*time.Second {
		t.Fatalf("retry config = %#v", config)
	}

	t.Setenv("JOB_MAX_RETRIES", "-1")
	if _, err := loadRetryConfig(); err == nil {
		t.Fatal("negative retry count should be rejected")
	}
	t.Setenv("JOB_MAX_RETRIES", "3")
	t.Setenv("JOB_RETRY_MAX_DELAY", "100ms")
	if _, err := loadRetryConfig(); err == nil {
		t.Fatal("maximum delay below base delay should be rejected")
	}
}

func TestWorkerShutdownTimeoutConfiguration(t *testing.T) {
	t.Setenv("WORKER_SHUTDOWN_TIMEOUT", "4s")
	if got, err := workerShutdownTimeout(); err != nil || got != 4*time.Second {
		t.Fatalf("configured timeout = %s, error = %v", got, err)
	}
	t.Setenv("WORKER_SHUTDOWN_TIMEOUT", "0")
	if _, err := workerShutdownTimeout(); err == nil {
		t.Fatal("zero shutdown timeout should be rejected")
	}
}
