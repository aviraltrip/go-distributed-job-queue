package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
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

const defaultWorkerShutdownTimeout = 30 * time.Second
const defaultHTTPHandlerTimeout = 10 * time.Second
const maxFlakyJobDuration = 5 * time.Minute

func (p jobProcessorFunc) Process(ctx context.Context, job model.Job) error {
	return p(ctx, job)
}

func main() {
	if err := runWorker(); err != nil {
		log.Fatal(err)
	}
}

func runWorker() error {
	config, err := loadRetryConfig()
	if err != nil {
		return err
	}
	shutdownTimeout, err := workerShutdownTimeout()
	if err != nil {
		return err
	}
	registry, err := newHandlerRegistry()
	if err != nil {
		return err
	}
	q, err := queue.NewRedisQueue("jobs")
	if err != nil {
		return fmt.Errorf("initialize job queue: %w", err)
	}

	log.Println("worker started")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() {
		run(ctx, q, registry, config)
		close(done)
	}()

	<-ctx.Done()
	log.Println("shutdown requested; waiting for current job")
	var shutdownErr error
	if !waitForWorker(done, shutdownTimeout) {
		shutdownErr = fmt.Errorf("worker shutdown exceeded %s; unfinished job remains pending", shutdownTimeout)
	}
	if err := q.Close(); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close Redis connection: %w", err))
	}
	return shutdownErr
}

func (h handlerRegistry) Process(ctx context.Context, job model.Job) error {
	handler, ok := h[job.Type]
	if !ok {
		return permanentError(fmt.Errorf("unknown job type %q", job.Type))
	}
	return handler(ctx, job)
}

func newHandlerRegistry() (handlerRegistry, error) {
	allowedHosts, err := httpAllowedHostsFromEnv()
	if err != nil {
		return nil, err
	}
	return handlerRegistry{
		"log": func(ctx context.Context, job model.Job) error {
			if err := ctx.Err(); err != nil {
				return retryableError(err)
			}
			log.Printf("job %s: %q", job.ID, job.Payload)
			return nil
		},
		"http":  newHTTPJobHandler(allowedHosts, newHTTPJobClient(defaultHTTPHandlerTimeout)),
		"flaky": handleFlakyJob,
	}, nil
}

type httpJobPayload struct {
	URL  string `json:"url"`
	Body string `json:"body"`
}

type flakyJobPayload struct {
	Duration           string  `json:"duration"`
	FailureProbability float64 `json:"failure_probability"`
}

func newHTTPJobClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func httpAllowedHostsFromEnv() (map[string]struct{}, error) {
	hosts := make(map[string]struct{})
	for _, host := range strings.Split(os.Getenv("HTTP_ALLOWED_HOSTS"), ",") {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		parsed, err := url.Parse("https://" + host)
		if err != nil || parsed.Host != host || parsed.Hostname() == "" || parsed.Port() != "" || parsed.User != nil {
			return nil, fmt.Errorf("HTTP_ALLOWED_HOSTS must contain hostnames without schemes or ports")
		}
		hosts[parsed.Hostname()] = struct{}{}
	}
	return hosts, nil
}

func newHTTPJobHandler(allowedHosts map[string]struct{}, client *http.Client) jobHandler {
	return func(ctx context.Context, job model.Job) error {
		var payload httpJobPayload
		if err := decodeHandlerPayload(job.Payload, &payload); err != nil {
			return permanentError(fmt.Errorf("invalid HTTP job payload: %w", err))
		}
		target, err := url.ParseRequestURI(payload.URL)
		if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Hostname() == "" || target.User != nil || target.Fragment != "" {
			return permanentError(errors.New("HTTP job URL must be an absolute HTTP or HTTPS URL without user info or a fragment"))
		}
		if _, ok := allowedHosts[strings.ToLower(target.Hostname())]; !ok {
			return permanentError(fmt.Errorf("HTTP job destination %q is not allowed", target.Hostname()))
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), strings.NewReader(payload.Body))
		if err != nil {
			return permanentError(fmt.Errorf("create HTTP job request: %w", err))
		}
		request.Header.Set("Content-Type", "text/plain; charset=utf-8")
		response, err := client.Do(request)
		if err != nil {
			return retryableError(fmt.Errorf("send HTTP job request: %w", err))
		}
		defer response.Body.Close()
		if response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices {
			return nil
		}
		err = fmt.Errorf("HTTP job endpoint returned status %d", response.StatusCode)
		if response.StatusCode >= http.StatusInternalServerError {
			return retryableError(err)
		}
		return permanentError(err)
	}
}

func handleFlakyJob(ctx context.Context, job model.Job) error {
	var payload flakyJobPayload
	if err := decodeHandlerPayload(job.Payload, &payload); err != nil {
		return permanentError(fmt.Errorf("invalid flaky job payload: %w", err))
	}
	duration, err := time.ParseDuration(payload.Duration)
	if err != nil || duration < 0 || duration > maxFlakyJobDuration {
		return permanentError(fmt.Errorf("flaky job duration must be between 0 and %s", maxFlakyJobDuration))
	}
	if payload.FailureProbability < 0 || payload.FailureProbability > 1 {
		return permanentError(errors.New("flaky job failure_probability must be between 0 and 1"))
	}
	if err := ctx.Err(); err != nil {
		return retryableError(err)
	}

	if duration > 0 {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return retryableError(ctx.Err())
		case <-timer.C:
		}
	}
	if rand.Float64() < payload.FailureProbability {
		return retryableError(errors.New("simulated transient failure"))
	}
	return nil
}

func decodeHandlerPayload(payload string, target any) error {
	decoder := json.NewDecoder(strings.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("payload must contain one JSON object")
	}
	return nil
}

func run(ctx context.Context, q jobQueue, processor jobProcessor, config retryConfig) {
	for {
		if ctx.Err() != nil {
			return
		}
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
		jobCtx := context.WithoutCancel(ctx)
		processErr := processor.Process(jobCtx, job)
		if processErr != nil {
			job.Retries++
			if isRetryable(processErr) && job.Retries <= config.MaxRetries {
				delay := config.delay(job.Retries, rand.Float64())
				nextAttemptAt := time.Now().UTC().Add(delay)
				if err := q.ScheduleRetry(jobCtx, *delivery, job, processErr.Error(), nextAttemptAt); err != nil {
					log.Printf("error scheduling retry for job %s: %v", job.ID, err)
					continue
				}
				log.Printf("retrying job %s (%d/%d) at %s", job.ID, job.Retries, config.MaxRetries, nextAttemptAt.Format(time.RFC3339))
				continue
			}

			if err := q.Fail(jobCtx, *delivery, job, processErr.Error()); err != nil {
				log.Printf("error recording failure for job %s: %v", job.ID, err)
				continue
			}
			log.Printf("job %s failed: %v", job.ID, processErr)
			continue
		}

		if err := q.Complete(jobCtx, *delivery); err != nil {
			log.Printf("error completing job %s: %v", job.ID, err)
			continue
		}
		log.Printf("job %s completed successfully", job.ID)
	}
}

func workerShutdownTimeout() (time.Duration, error) {
	value := os.Getenv("WORKER_SHUTDOWN_TIMEOUT")
	if value == "" {
		return defaultWorkerShutdownTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, errors.New("WORKER_SHUTDOWN_TIMEOUT must be a positive duration")
	}
	return timeout, nil
}

func waitForWorker(done <-chan struct{}, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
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
