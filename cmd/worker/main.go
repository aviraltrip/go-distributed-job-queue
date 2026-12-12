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
	Pop(ctx context.Context) (*queue.Delivery, error)
	ScheduleRetry(ctx context.Context, delivery queue.Delivery, job model.Job, reason string) error
	Retry(ctx context.Context, delivery queue.Delivery, job model.Job, reason string) error
	Complete(ctx context.Context, delivery queue.Delivery) error
	Fail(ctx context.Context, delivery queue.Delivery, job model.Job, reason string) error
}

type jobProcessor func(model.Job) error

func main() {
	log.Println("worker started")
	q := queue.NewRedisQueue("jobs")
	run(context.Background(), q, processJob, 2*time.Second)
}

func run(ctx context.Context, q jobQueue, process jobProcessor, retryDelay time.Duration) {
	for {
		delivery, err := q.Pop(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Println("error fetching job:", err)
			continue
		}

		job := delivery.Job
		log.Printf("processing job %s (type=%s,retry=%d)", job.ID, job.Type, job.Retries)
		if processErr := process(job); processErr != nil {
			job.Retries++
			if job.Retries <= maxRetries {
				log.Printf("retrying job %s (%d/%d)", job.ID, job.Retries, maxRetries)
				if err := q.ScheduleRetry(ctx, *delivery, job, processErr.Error()); err != nil {
					log.Printf("error scheduling retry for job %s: %v", job.ID, err)
					continue
				}
				time.Sleep(retryDelay)
				if err := q.Retry(ctx, *delivery, job, processErr.Error()); err != nil {
					log.Printf("error retrying job %s: %v", job.ID, err)
				}
			} else {
				log.Printf("job %s failed permanently", job.ID)
				if err := q.Fail(ctx, *delivery, job, processErr.Error()); err != nil {
					log.Printf("error recording failure for job %s: %v", job.ID, err)
				}
			}
			continue
		}
		if err := q.Complete(ctx, *delivery); err != nil {
			log.Printf("error completing job %s: %v", job.ID, err)
			continue
		}
		log.Printf("job %s completed successfully", job.ID)
	}
}

func processJob(job model.Job) error {
	time.Sleep(time.Second)
	return nil
}
