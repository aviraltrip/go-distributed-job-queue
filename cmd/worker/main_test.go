package main

import (
	"context"
	"errors"
	"testing"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
)

type testJobQueue struct {
	jobs      []queue.Delivery
	scheduled []model.Job
	retried   []model.Job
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

func (q *testJobQueue) ScheduleRetry(_ context.Context, _ queue.Delivery, job model.Job, _ string) error {
	q.scheduled = append(q.scheduled, job)
	return nil
}

func (q *testJobQueue) Retry(_ context.Context, _ queue.Delivery, job model.Job, _ string) error {
	q.retried = append(q.retried, job)
	q.jobs = append(q.jobs, queue.Delivery{Job: job, MessageID: "retry-1"})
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

func TestRunRetriesJobWithoutRedis(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := &testJobQueue{
		jobs:   []queue.Delivery{{Job: model.Job{ID: "job-1", Type: "email"}, MessageID: "message-1"}},
		cancel: cancel,
	}
	var retriesSeen []int
	process := func(job model.Job) error {
		retriesSeen = append(retriesSeen, job.Retries)
		if len(retriesSeen) == 1 {
			return errors.New("temporary failure")
		}
		return nil
	}

	run(ctx, q, process, 0)

	if len(retriesSeen) != 2 || retriesSeen[0] != 0 || retriesSeen[1] != 1 {
		t.Fatalf("processor saw retry counts %v, want [0 1]", retriesSeen)
	}
	if len(q.scheduled) != 1 || q.scheduled[0].Retries != 1 {
		t.Fatalf("scheduled retries = %v, want one retry with count 1", q.scheduled)
	}
	if len(q.retried) != 1 || q.retried[0].Retries != 1 {
		t.Fatalf("retried jobs = %v, want one retry with count 1", q.retried)
	}
	if len(q.completed) != 1 || q.completed[0].Job.ID != "job-1" {
		t.Fatalf("completed deliveries = %v, want one completed job", q.completed)
	}
}

func TestRunRecordsExhaustedFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := &testJobQueue{
		jobs: []queue.Delivery{{
			Job:       model.Job{ID: "job-1", Type: "email", Retries: maxRetries},
			MessageID: "message-1",
		}},
		cancel: cancel,
	}
	run(ctx, q, func(model.Job) error {
		return errors.New("permanent failure")
	}, 0)

	if len(q.failed) != 1 || q.failed[0].Retries != maxRetries+1 {
		t.Fatalf("failed jobs = %v, want one job at retry count %d", q.failed, maxRetries+1)
	}
	if len(q.completed) != 0 {
		t.Fatalf("completed jobs = %v, want none", q.completed)
	}
}
