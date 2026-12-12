package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
)

type jobQueue interface {
	Pop(ctx context.Context) (*queue.Delivery, error)
	ScheduleRetry(ctx context.Context, delivery queue.Delivery, job model.Job, reason string, nextAttemptAt time.Time) error
	Complete(ctx context.Context, delivery queue.Delivery) error
	Fail(ctx context.Context, delivery queue.Delivery, job model.Job, reason string) error
}

type jobProcessor interface {
	Process(ctx context.Context, job model.Job) error
}

type jobHandler func(context.Context, model.Job) error

type handlerRegistry map[string]jobHandler

type handlerError struct {
	err       error
	retryable bool
}

type retryConfig struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

type jobProcessorFunc func(context.Context, model.Job) error

func (p jobProcessorFunc) Process(ctx context.Context, job model.Job) error {
	return p(ctx, job)
}

func main() {
	config, err := loadRetryConfig()
	if err != nil {
		log.Fatal(err)
	}

	log.Println("worker started")
	q := queue.NewRedisQueue("jobs")
	run(context.Background(), q, newHandlerRegistry(), config)
}

func (h handlerRegistry) Process(ctx context.Context, job model.Job) error {
	handler, ok := h[job.Type]
	if !ok {
		return permanentError(fmt.Errorf("unknown job type %q", job.Type))
	}
	return handler(ctx, job)
}

func newHandlerRegistry() handlerRegistry {
	return handlerRegistry{
		"log": func(ctx context.Context, job model.Job) error {
			if err := ctx.Err(); err != nil {
				return retryableError(err)
			}
			log.Printf("job %s: %q", job.ID, job.Payload)
			return nil
		},
	}
}

func run(ctx context.Context, q jobQueue, processor jobProcessor, config retryConfig) {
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
		processErr := processor.Process(ctx, job)
		if processErr != nil {
			job.Retries++
			if isRetryable(processErr) && job.Retries <= config.MaxRetries {
				delay := config.delay(job.Retries, rand.Float64())
				nextAttemptAt := time.Now().UTC().Add(delay)
				if err := q.ScheduleRetry(ctx, *delivery, job, processErr.Error(), nextAttemptAt); err != nil {
					log.Printf("error scheduling retry for job %s: %v", job.ID, err)
					continue
				}
				log.Printf("retrying job %s (%d/%d) at %s", job.ID, job.Retries, config.MaxRetries, nextAttemptAt.Format(time.RFC3339))
				continue
			}

			if err := q.Fail(ctx, *delivery, job, processErr.Error()); err != nil {
				log.Printf("error recording failure for job %s: %v", job.ID, err)
				continue
			}
			log.Printf("job %s failed: %v", job.ID, processErr)
			continue
		}

		if err := q.Complete(ctx, *delivery); err != nil {
			log.Printf("error completing job %s: %v", job.ID, err)
			continue
		}
		log.Printf("job %s completed successfully", job.ID)
	}
}

func (e *handlerError) Error() string {
	return e.err.Error()
}

func (e *handlerError) Unwrap() error {
	return e.err
}

func retryableError(err error) error {
	if err == nil {
		return nil
	}
	return &handlerError{err: err, retryable: true}
}

func permanentError(err error) error {
	if err == nil {
		return nil
	}
	return &handlerError{err: err}
}

func isRetryable(err error) bool {
	var jobErr *handlerError
	return errors.As(err, &jobErr) && jobErr.retryable
}

func loadRetryConfig() (retryConfig, error) {
	config := retryConfig{
		MaxRetries: 3,
		BaseDelay:  time.Second,
		MaxDelay:   time.Minute,
	}

	if value := os.Getenv("JOB_MAX_RETRIES"); value != "" {
		retries, err := strconv.Atoi(value)
		if err != nil || retries < 0 {
			return retryConfig{}, fmt.Errorf("JOB_MAX_RETRIES must be a non-negative integer")
		}
		config.MaxRetries = retries
	}
	if value := os.Getenv("JOB_RETRY_BASE_DELAY"); value != "" {
		delay, err := time.ParseDuration(value)
		if err != nil || delay <= 0 {
			return retryConfig{}, fmt.Errorf("JOB_RETRY_BASE_DELAY must be a positive duration")
		}
		config.BaseDelay = delay
	}
	if value := os.Getenv("JOB_RETRY_MAX_DELAY"); value != "" {
		delay, err := time.ParseDuration(value)
		if err != nil || delay <= 0 {
			return retryConfig{}, fmt.Errorf("JOB_RETRY_MAX_DELAY must be a positive duration")
		}
		config.MaxDelay = delay
	}
	if config.MaxDelay < config.BaseDelay {
		return retryConfig{}, errors.New("JOB_RETRY_MAX_DELAY must be greater than or equal to JOB_RETRY_BASE_DELAY")
	}
	return config, nil
}

func (config retryConfig) delay(retry int, randomValue float64) time.Duration {
	delay := config.BaseDelay
	for i := 1; i < retry && delay < config.MaxDelay; i++ {
		if delay > config.MaxDelay/2 {
			delay = config.MaxDelay
			break
		}
		delay *= 2
	}
	if delay > config.MaxDelay {
		delay = config.MaxDelay
	}

	if randomValue < 0 {
		randomValue = 0
	}
	if randomValue > 1 {
		randomValue = 1
	}
	minimum := delay / 2
	if minimum == 0 {
		minimum = 1
	}
	spread := delay - minimum
	jitter := time.Duration(randomValue * float64(spread))
	if jitter > spread {
		jitter = spread
	}
	return minimum + jitter
}
