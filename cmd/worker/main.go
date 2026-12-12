package main

import (
	"context"
	"log"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
)

const maxRetries = 3

type jobQueue interface {
	Pop(ctx context.Context) (*model.Job, error)
	Push(ctx context.Context, job model.Job) error
}

type jobProcessor func(model.Job) error

func main() {
	log.Println("worker started")
	q := queue.NewRedisQueue("jobs")
	run(context.Background(), q, processJob, 2*time.Second)
}

func run(ctx context.Context, q jobQueue, process jobProcessor, retryDelay time.Duration) {
	for {
		job, err := q.Pop(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Println("error fetching job:", err)
			continue
		}

		log.Printf("processing job %s (type=%s,retry=%d)", job.ID, job.Type, job.Retries)
		if err := process(*job); err != nil {
			job.Retries++
			if job.Retries <= maxRetries {
				log.Printf("retrying job %s (%d/%d)", job.ID, job.Retries, maxRetries)
				time.Sleep(retryDelay)
				_ = q.Push(ctx, *job)
			} else {
				log.Printf("job %s failed permanently", job.ID)
			}
			continue
		}
		log.Printf("job %s completed successfully", job.ID)
	}
}

func processJob(job model.Job) error {
	time.Sleep(time.Second)
	return nil
}
