package main

import (
	"context"
	"errors"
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
