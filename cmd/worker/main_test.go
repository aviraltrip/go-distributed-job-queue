package main

import (
	"context"
	"errors"
	"testing"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
)

type testJobQueue struct {
	jobs   []model.Job
	pushed []model.Job
	cancel context.CancelFunc
}

func (q *testJobQueue) Pop(ctx context.Context) (*model.Job, error) {
	if len(q.jobs) == 0 {
		q.cancel()
		return nil, ctx.Err()
	}

	job := q.jobs[0]
	q.jobs = q.jobs[1:]
	return &job, nil
}

func (q *testJobQueue) Push(_ context.Context, job model.Job) error {
	q.pushed = append(q.pushed, job)
	q.jobs = append(q.jobs, job)
	return nil
}

func TestRunRetriesJobWithoutRedis(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := &testJobQueue{
		jobs:   []model.Job{{ID: "job-1", Type: "email"}},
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
	if len(q.pushed) != 1 || q.pushed[0].Retries != 1 {
		t.Fatalf("queued retries = %v, want one retry with count 1", q.pushed)
	}
}
