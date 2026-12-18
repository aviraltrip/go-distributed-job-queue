package queue

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/redis/go-redis/v9"
)

func TestPushPopAndComplete(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()

	job := model.Job{ID: "job-1", Type: "email", Payload: "hello"}
	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("push job: %v", err)
	}

	stored, err := q.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("get queued job: %v", err)
	}
	if stored.Status != model.JobStatusQueued {
		t.Fatalf("queued status = %q, want %q", stored.Status, model.JobStatusQueued)
	}

	delivery, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop job: %v", err)
	}
	if delivery.Job.Status != model.JobStatusRunning || delivery.Job.StartedAt == nil {
		t.Fatalf("delivered job = %#v, want running with start time", delivery.Job)
	}
	if err := q.Complete(ctx, *delivery); err != nil {
		t.Fatalf("complete job: %v", err)
	}

	stored, err = q.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("get completed job: %v", err)
	}
	if stored.Status != model.JobStatusSucceeded || stored.CompletedAt == nil {
		t.Fatalf("completed job = %#v", stored)
	}
	if ttl := server.TTL(q.statusKey(job.ID)); ttl != statusRetention {
		t.Fatalf("status TTL = %s, want %s", ttl, statusRetention)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read stream length: %v", err)
	} else if got != 0 {
		t.Fatalf("stream length after completion = %d, want 0", got)
	}
	if _, err := q.GetJob(ctx, "missing"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("missing job error = %v, want ErrJobNotFound", err)
	}
}

func TestRetryIsAtomicAndIdempotent(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	job := model.Job{ID: "job-1", Type: "email"}

	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("push job: %v", err)
	}
	delivery, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop job: %v", err)
	}

	job = delivery.Job
	job.Retries++
	nextAttemptAt := time.Now().UTC().Add(time.Hour)
	if err := q.ScheduleRetry(ctx, *delivery, job, "temporary error", nextAttemptAt); err != nil {
		t.Fatalf("schedule retry: %v", err)
	}
	stored, err := q.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("get scheduled job: %v", err)
	}
	if stored.Status != model.JobStatusRetryScheduled || stored.Error != "temporary error" || stored.NextAttemptAt == nil || !stored.NextAttemptAt.Equal(nextAttemptAt) {
		t.Fatalf("scheduled job = %#v", stored)
	}

	if err := q.ScheduleRetry(ctx, *delivery, job, "temporary error", nextAttemptAt); err != nil {
		t.Fatalf("repeat schedule: %v", err)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read stream length: %v", err)
	} else if got != 0 {
		t.Fatalf("stream length before retry is due = %d, want 0", got)
	}
	if got, err := q.client.ZCard(ctx, q.delayed).Result(); err != nil {
		t.Fatalf("read delayed count: %v", err)
	} else if got != 1 {
		t.Fatalf("delayed count = %d, want 1", got)
	}

	if err := q.promoteDueRetries(ctx); err != nil {
		t.Fatalf("promote early retry: %v", err)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read stream length: %v", err)
	} else if got != 0 {
		t.Fatalf("stream length before retry time = %d, want 0", got)
	}

	server.SetTime(nextAttemptAt.Add(time.Second))
	retryDelivery, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop scheduled retry: %v", err)
	}
	if retryDelivery.Job.Retries != 1 || retryDelivery.Job.NextAttemptAt != nil || retryDelivery.Job.Status != model.JobStatusRunning {
		t.Fatalf("retried job = %#v", retryDelivery.Job)
	}
}

func TestPushIsIdempotentForSameJob(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	job := model.Job{ID: "job-1", Type: "email", Payload: "hello"}

	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("first push: %v", err)
	}
	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("repeated push: %v", err)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read stream length: %v", err)
	} else if got != 1 {
		t.Fatalf("stream length = %d, want 1", got)
	}
}

func TestPushWithIdempotencyKey(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()

	first := model.Job{ID: "job-1", Type: "http", Payload: `{"url":"https://example.test","body":"hello"}`}
	jobID, err := q.PushWithIdempotencyKey(ctx, first, "request-1")
	if err != nil {
		t.Fatalf("push first job: %v", err)
	}
	if jobID != first.ID {
		t.Fatalf("first job ID = %q, want %q", jobID, first.ID)
	}
	if ttl := server.TTL(q.name + ":idem:" + idempotencyKeyHash("request-1")); ttl != idempotencyTTL {
		t.Fatalf("idempotency TTL = %s, want %s", ttl, idempotencyTTL)
	}

	retry := first
	retry.ID = "job-2"
	jobID, err = q.PushWithIdempotencyKey(ctx, retry, "request-1")
	if err != nil {
		t.Fatalf("push duplicate request: %v", err)
	}
	if jobID != first.ID {
		t.Fatalf("duplicate job ID = %q, want original ID %q", jobID, first.ID)
	}

	different := retry
	different.Payload = "different"
	if _, err := q.PushWithIdempotencyKey(ctx, different, "request-1"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("different request error = %v, want idempotency conflict", err)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read stream length: %v", err)
	} else if got != 1 {
		t.Fatalf("stream length = %d, want 1", got)
	}

	server.FastForward(idempotencyTTL)
	jobID, err = q.PushWithIdempotencyKey(ctx, retry, "request-1")
	if err != nil {
		t.Fatalf("push after idempotency expiry: %v", err)
	}
	if jobID != retry.ID {
		t.Fatalf("job ID after expiry = %q, want %q", jobID, retry.ID)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read stream length after expiry: %v", err)
	} else if got != 2 {
		t.Fatalf("stream length after expiry = %d, want 2", got)
	}
}

func TestFailAcknowledgesAndRetainsFailure(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	job := model.Job{ID: "job-1", Type: "email"}

	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("push job: %v", err)
	}
	delivery, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop job: %v", err)
	}
	if err := q.Fail(ctx, *delivery, delivery.Job, "invalid job type"); err != nil {
		t.Fatalf("fail job: %v", err)
	}
	if err := q.Fail(ctx, *delivery, delivery.Job, "invalid job type"); err != nil {
		t.Fatalf("repeat failure: %v", err)
	}

	stored, err := q.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("get failed job: %v", err)
	}
	if stored.Status != model.JobStatusFailed || stored.Error != "invalid job type" || stored.CompletedAt == nil {
		t.Fatalf("failed job = %#v", stored)
	}
	entries, err := q.client.XRange(ctx, q.deadLetter, "-", "+").Result()
	if err != nil {
		t.Fatalf("read dead-letter stream: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("dead-letter entries = %d, want 1", len(entries))
	}
	data, ok := entries[0].Values["job"].(string)
	if !ok {
		t.Fatal("dead-letter entry has no job data")
	}
	var deadJob model.Job
	if err := json.Unmarshal([]byte(data), &deadJob); err != nil {
		t.Fatalf("decode dead-letter job: %v", err)
	}
	if deadJob.ID != job.ID || deadJob.Status != model.JobStatusFailed || deadJob.Error != "invalid job type" {
		t.Fatalf("dead-letter job = %#v", deadJob)
	}
}

func TestDeadLetterPaginationAndReplay(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	createdAt := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	first := failTestJob(t, q, ctx, model.Job{
		ID:        "job-1",
		Type:      "flaky",
		Payload:   `{"duration":"0s","failure_probability":1}`,
		CreatedAt: createdAt,
	}, 3)
	second := failTestJob(t, q, ctx, model.Job{
		ID:        "job-2",
		Type:      "flaky",
		Payload:   `{"duration":"0s","failure_probability":1}`,
		CreatedAt: createdAt.Add(time.Second),
	}, 1)

	firstPage, err := q.ListDeadLetters(ctx, "", 1)
	if err != nil {
		t.Fatalf("list first dead-letter page: %v", err)
	}
	if len(firstPage) != 1 || firstPage[0].Job.ID != first.ID || firstPage[0].Job.Retries != 3 || firstPage[0].Job.Error != "final failure" {
		t.Fatalf("first dead-letter page = %#v", firstPage)
	}
	secondPage, err := q.ListDeadLetters(ctx, firstPage[0].EntryID, 1)
	if err != nil {
		t.Fatalf("list second dead-letter page: %v", err)
	}
	if len(secondPage) != 1 || secondPage[0].Job.ID != second.ID {
		t.Fatalf("second dead-letter page = %#v", secondPage)
	}
	if _, err := q.ListDeadLetters(ctx, "", 0); err == nil {
		t.Fatal("zero page size should be rejected")
	}
	if _, err := q.ListDeadLetters(ctx, "invalid", 1); !errors.Is(err, ErrInvalidDeadLetterID) {
		t.Fatalf("invalid cursor error = %v, want invalid stream ID", err)
	}

	jobID, err := q.ReplayDeadLetter(ctx, firstPage[0].EntryID)
	if err != nil {
		t.Fatalf("replay dead-letter job: %v", err)
	}
	if jobID != first.ID {
		t.Fatalf("replayed job ID = %q, want %q", jobID, first.ID)
	}
	replayed, err := q.GetJob(ctx, first.ID)
	if err != nil {
		t.Fatalf("get replayed job: %v", err)
	}
	if replayed.Status != model.JobStatusQueued || replayed.Retries != 0 || replayed.Error != "" {
		t.Fatalf("replayed job state = %#v", replayed)
	}
	if replayed.StartedAt != nil || replayed.CompletedAt != nil || replayed.NextAttemptAt != nil || !replayed.CreatedAt.Equal(createdAt) {
		t.Fatalf("replayed job timestamps = %#v", replayed)
	}
	if ttl := server.TTL(q.statusKey(first.ID)); ttl != statusRetention {
		t.Fatalf("replayed status TTL = %s, want %s", ttl, statusRetention)
	}
	if got, err := q.client.XLen(ctx, q.deadLetter).Result(); err != nil {
		t.Fatalf("read dead-letter length: %v", err)
	} else if got != 1 {
		t.Fatalf("dead-letter length after replay = %d, want 1", got)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read job stream length: %v", err)
	} else if got != 1 {
		t.Fatalf("job stream length after replay = %d, want 1", got)
	}
	if _, err := q.ReplayDeadLetter(ctx, firstPage[0].EntryID); !errors.Is(err, ErrDeadLetterNotFound) {
		t.Fatalf("repeat replay error = %v, want not found", err)
	}

	delivery, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop replayed job: %v", err)
	}
	if delivery.Job.ID != first.ID || delivery.Job.Retries != 0 {
		t.Fatalf("replayed delivery = %#v", delivery.Job)
	}
	if err := q.Complete(ctx, *delivery); err != nil {
		t.Fatalf("complete replayed job: %v", err)
	}
	replayed, err = q.GetJob(ctx, first.ID)
	if err != nil {
		t.Fatalf("get completed replay: %v", err)
	}
	if replayed.Status != model.JobStatusSucceeded {
		t.Fatalf("completed replay status = %q, want %q", replayed.Status, model.JobStatusSucceeded)
	}
}

func TestReplayDeadLetterIsAtomicForConcurrentRequests(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	failTestJob(t, q, ctx, model.Job{ID: "job-1", Type: "flaky"}, 2)
	entries, err := q.ListDeadLetters(ctx, "", 1)
	if err != nil {
		t.Fatalf("list dead-letter entries: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("dead-letter entries = %d, want 1", len(entries))
	}

	start := make(chan struct{})
	results := make(chan error, 2)
	var workers sync.WaitGroup
	for range 2 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			_, err := q.ReplayDeadLetter(ctx, entries[0].EntryID)
			results <- err
		}()
	}
	close(start)
	workers.Wait()
	close(results)

	successes := 0
	notFound := 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrDeadLetterNotFound):
			notFound++
		default:
			t.Fatalf("concurrent replay error = %v", err)
		}
	}
	if successes != 1 || notFound != 1 {
		t.Fatalf("replay results = %d successful, %d not found; want one of each", successes, notFound)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read job stream length: %v", err)
	} else if got != 1 {
		t.Fatalf("job stream length = %d, want 1", got)
	}
}

func TestReplayDeadLetterRejectsChangedJobState(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	failTestJob(t, q, ctx, model.Job{ID: "job-1", Type: "flaky"}, 1)
	entries, err := q.ListDeadLetters(ctx, "", 1)
	if err != nil {
		t.Fatalf("list dead-letter entries: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("dead-letter entries = %d, want 1", len(entries))
	}
	if err := q.client.HSet(ctx, q.statusKey("job-1"), "status", string(model.JobStatusSucceeded)).Err(); err != nil {
		t.Fatalf("change job status: %v", err)
	}

	if _, err := q.ReplayDeadLetter(ctx, entries[0].EntryID); !errors.Is(err, ErrDeadLetterConflict) {
		t.Fatalf("replay error = %v, want dead-letter conflict", err)
	}
	if got, err := q.client.XLen(ctx, q.deadLetter).Result(); err != nil {
		t.Fatalf("read dead-letter length: %v", err)
	} else if got != 1 {
		t.Fatalf("dead-letter length = %d, want 1", got)
	}
	if got, err := q.client.XLen(ctx, q.stream).Result(); err != nil {
		t.Fatalf("read job stream length: %v", err)
	} else if got != 0 {
		t.Fatalf("job stream length = %d, want 0", got)
	}
}

func TestPopRecoversAbandonedDelivery(t *testing.T) {
	server := miniredis.RunT(t)
	q1 := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	q2 := newTestQueue(t, server, "jobs", "worker-2", time.Second)
	ctx := context.Background()
	job := model.Job{ID: "job-1", Type: "email"}

	if err := q1.Push(ctx, job); err != nil {
		t.Fatalf("push job: %v", err)
	}
	first, err := q1.Pop(ctx)
	if err != nil {
		t.Fatalf("first pop: %v", err)
	}

	server.FastForward(2 * time.Second)
	recovered, err := q2.Pop(ctx)
	if err != nil {
		t.Fatalf("recover pending job: %v", err)
	}
	if recovered.MessageID != first.MessageID || recovered.Job.ID != job.ID {
		t.Fatalf("recovered delivery = %#v, want original delivery %q", recovered, first.MessageID)
	}
	staleJob := first.Job
	staleJob.Retries++
	if err := q1.ScheduleRetry(ctx, *first, staleJob, "stale failure", time.Now().Add(time.Hour)); err == nil {
		t.Fatal("original worker scheduled a retry after the delivery was claimed")
	}
	if err := q1.Complete(ctx, *first); err == nil {
		t.Fatal("original worker completed a delivery after it was claimed by another worker")
	}
	if err := q2.Complete(ctx, *recovered); err != nil {
		t.Fatalf("complete recovered job: %v", err)
	}
}

func TestQueueMigratesExistingListJobs(t *testing.T) {
	server := miniredis.RunT(t)
	q := newTestQueue(t, server, "jobs", "worker-1", time.Second)
	ctx := context.Background()
	createdAt := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
	first := `{"id":"job-1","type":"email","payload":"first","retries":0,"created_at":"` + createdAt + `"}`
	second := `{"id":"job-2","type":"email","payload":"second","retries":0,"created_at":"` + createdAt + `"}`
	if err := q.client.LPush(ctx, "jobs", first, second).Err(); err != nil {
		t.Fatalf("seed old list: %v", err)
	}

	gotFirst, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop first migrated job: %v", err)
	}
	if gotFirst.Job.ID != "job-1" || gotFirst.Job.Payload != "first" {
		t.Fatalf("first migrated job = %#v", gotFirst.Job)
	}
	if err := q.Complete(ctx, *gotFirst); err != nil {
		t.Fatalf("complete first migrated job: %v", err)
	}

	gotSecond, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop second migrated job: %v", err)
	}
	if gotSecond.Job.ID != "job-2" || gotSecond.Job.Payload != "second" {
		t.Fatalf("second migrated job = %#v", gotSecond.Job)
	}
}

func TestRedisOptionsFromEnvironment(t *testing.T) {
	t.Setenv("REDIS_ADDR", "redis.example:6380")
	t.Setenv("REDIS_USERNAME", "queue-user")
	t.Setenv("REDIS_PASSWORD", "secret")
	t.Setenv("REDIS_TLS", "true")
	t.Setenv("REDIS_TLS_SERVER_NAME", "redis.example")
	t.Setenv("REDIS_DIAL_TIMEOUT", "2s")
	t.Setenv("REDIS_READ_TIMEOUT", "4s")
	t.Setenv("REDIS_WRITE_TIMEOUT", "5s")

	options, err := redisOptionsFromEnv()
	if err != nil {
		t.Fatalf("read Redis options: %v", err)
	}
	if options.Addr != "redis.example:6380" || options.Username != "queue-user" || options.Password != "secret" {
		t.Fatalf("Redis address/auth options = %#v", options)
	}
	if options.TLSConfig == nil || options.TLSConfig.MinVersion != tls.VersionTLS12 || options.TLSConfig.ServerName != "redis.example" {
		t.Fatalf("Redis TLS options = %#v", options.TLSConfig)
	}
	if options.DialTimeout != 2*time.Second || options.ReadTimeout != 4*time.Second || options.WriteTimeout != 5*time.Second {
		t.Fatalf("Redis timeouts = %#v", options)
	}

	t.Setenv("REDIS_TLS", "not-a-bool")
	if _, err := redisOptionsFromEnv(); err == nil {
		t.Fatal("invalid TLS setting should be rejected")
	}
	t.Setenv("REDIS_TLS", "false")
	if _, err := redisOptionsFromEnv(); err == nil {
		t.Fatal("TLS server name without TLS should be rejected")
	}
	t.Setenv("REDIS_TLS_SERVER_NAME", "")
	t.Setenv("REDIS_DIAL_TIMEOUT", "-1s")
	if _, err := redisOptionsFromEnv(); err == nil {
		t.Fatal("invalid dial timeout should be rejected")
	}
}

func TestNewRedisQueueFailsWhenRedisIsUnavailable(t *testing.T) {
	t.Setenv("REDIS_ADDR", "127.0.0.1:0")
	t.Setenv("REDIS_DIAL_TIMEOUT", "50ms")
	t.Setenv("REDIS_READ_TIMEOUT", "50ms")

	if q, err := NewRedisQueue("jobs"); err == nil {
		_ = q.Close()
		t.Fatal("queue initialization should fail when Redis is unavailable")
	}
}

func newTestQueue(t *testing.T, server *miniredis.Miniredis, name, consumer string, claimIdle time.Duration) *RedisQueue {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	q := newRedisQueue(name, client, consumer, claimIdle)
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})
	return q
}

func idempotencyKeyHash(key string) string {
	hash := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hash[:])
}

func failTestJob(t *testing.T, q *RedisQueue, ctx context.Context, job model.Job, retries int) model.Job {
	t.Helper()
	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("push job %s: %v", job.ID, err)
	}
	delivery, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("pop job %s: %v", job.ID, err)
	}
	job = delivery.Job
	job.Retries = retries
	if err := q.Fail(ctx, *delivery, job, "final failure"); err != nil {
		t.Fatalf("fail job %s: %v", job.ID, err)
	}
	return job
}
