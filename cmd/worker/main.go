package main

import (
	"context"
	"log"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
)

const maxRetries = 3

func main() {
	log.Println("worker started")
	q := queue.NewRedisQueue("jobs")
	ctx := context.Background()
	for {
		job, err := q.Pop(ctx)
		if err != nil {
			log.Println("error fetching job:", err)
			continue
		}
		log.Printf("processing job %s (type=%s,retry=%d)", job.ID, job.Type, job.Retries)
		if err := processJob(job); err != nil {
			job.Retries++
			if job.Retries <= maxRetries {
				log.Printf("retrying job %s (%d/%d)", job.ID, job.Retries, maxRetries)
				time.Sleep(2 * time.Second)
				_ = q.Push(ctx, *job)
			} else {
				log.Printf("job %s failed permanently", job.ID)
			}
			continue
		}
		log.Printf("job %s completed successfully", job.ID)
	}
}
func processJob(job interface{}) error {
	time.Sleep(1 * time.Second)
	return nil
}
