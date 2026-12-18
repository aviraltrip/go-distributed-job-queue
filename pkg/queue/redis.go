package queue

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	defaultClaimIdle = time.Minute
	statusRetention  = 7 * 24 * time.Hour
	idempotencyTTL   = 24 * time.Hour
)

var ErrJobNotFound = errors.New("job not found")
var ErrIdempotencyConflict = errors.New("idempotency key was already used with a different job")
var ErrDeadLetterNotFound = errors.New("dead-letter entry not found")
var ErrDeadLetterConflict = errors.New("dead-letter job is no longer failed")
var ErrInvalidDeadLetterID = errors.New("invalid dead-letter entry ID")

type Delivery struct {
	Job       model.Job
	MessageID string
}

type DeadLetter struct {
	EntryID string
	Job     model.Job
}

type RedisQueue struct {
	client     *redis.Client
	name       string
	stream     string
	group      string
	delayed    string
	deadLetter string
	consumer   string
	claimIdle  time.Duration
	claimStart string
	ready      bool
	readyMu    sync.Mutex
}

func NewRedisQueue(queueName string) (*RedisQueue, error) {
	options, err := redisOptionsFromEnv()
	if err != nil {
		return nil, err
	}
	client := redis.NewClient(options)
	pingTimeout := options.DialTimeout + options.ReadTimeout
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect to Redis at %s: %w", options.Addr, err)
	}
	return newRedisQueue(queueName, client, uuid.NewString(), defaultClaimIdle), nil
}

func redisOptionsFromEnv() (*redis.Options, error) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	dialTimeout, err := durationFromEnv("REDIS_DIAL_TIMEOUT", 5*time.Second)
	if err != nil {
		return nil, err
	}
	readTimeout, err := durationFromEnv("REDIS_READ_TIMEOUT", 3*time.Second)
	if err != nil {
		return nil, err
	}
	writeTimeout, err := durationFromEnv("REDIS_WRITE_TIMEOUT", 3*time.Second)
	if err != nil {
		return nil, err
	}

	options := &redis.Options{
		Addr:         addr,
		Username:     os.Getenv("REDIS_USERNAME"),
		Password:     os.Getenv("REDIS_PASSWORD"),
		DialTimeout:  dialTimeout,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
	}
	if value := os.Getenv("REDIS_TLS"); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("REDIS_TLS must be true or false")
		}
		if enabled {
			options.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
			options.TLSConfig.ServerName = os.Getenv("REDIS_TLS_SERVER_NAME")
		} else if os.Getenv("REDIS_TLS_SERVER_NAME") != "" {
			return nil, errors.New("REDIS_TLS_SERVER_NAME requires REDIS_TLS=true")
		}
	} else if os.Getenv("REDIS_TLS_SERVER_NAME") != "" {
		return nil, errors.New("REDIS_TLS_SERVER_NAME requires REDIS_TLS=true")
	}
	return options, nil
}

func durationFromEnv(name string, defaultValue time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultValue, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return duration, nil
}

func newRedisQueue(queueName string, client *redis.Client, consumer string, claimIdle time.Duration) *RedisQueue {
	return &RedisQueue{
		client:     client,
		name:       queueName,
		stream:     queueName + ":stream",
		group:      queueName + ":workers",
		delayed:    queueName + ":delayed",
		deadLetter: queueName + ":dead",
		consumer:   consumer,
		claimIdle:  claimIdle,
		claimStart: "0-0",
	}
}

func (q *RedisQueue) Close() error {
	return q.client.Close()
}

func (q *RedisQueue) Push(ctx context.Context, job model.Job) error {
	if job.ID == "" {
		return errors.New("job ID is required")
	}
	if err := q.ensureReady(ctx); err != nil {
		return err
	}

	job.Status = model.JobStatusQueued
	job.UpdatedAt = time.Now().UTC()
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}

	_, err = pushJobScript.Run(ctx, q.client, []string{q.stream, q.statusKey(job.ID)}, string(data), string(job.Status)).Result()
	return err
}

func (q *RedisQueue) PushWithIdempotencyKey(ctx context.Context, job model.Job, key string) (string, error) {
	if job.ID == "" {
		return "", errors.New("job ID is required")
	}
	if key == "" {
		return "", errors.New("idempotency key is required")
	}
	if err := q.ensureReady(ctx); err != nil {
		return "", err
	}

	job.Status = model.JobStatusQueued
	job.UpdatedAt = time.Now().UTC()
	data, err := json.Marshal(job)
	if err != nil {
		return "", err
	}

	keyHash := sha256.Sum256([]byte(key))
	fingerprintHash := sha256.Sum256([]byte(job.Type + "\x00" + job.Payload))
	result, err := pushIdempotentJobScript.Run(
		ctx,
		q.client,
		[]string{q.stream, q.statusKey(job.ID), q.name + ":idem:" + hex.EncodeToString(keyHash[:])},
		string(data),
		string(job.Status),
		hex.EncodeToString(fingerprintHash[:]),
		job.ID+"|"+hex.EncodeToString(fingerprintHash[:]),
		int(idempotencyTTL.Seconds()),
		job.ID,
	).Result()
	if err != nil {
		return "", err
	}

	values, ok := result.([]interface{})
	if !ok || len(values) != 2 {
		return "", fmt.Errorf("unexpected idempotent enqueue result %T", result)
	}
	code, ok := values[0].(int64)
	if !ok {
		return "", fmt.Errorf("unexpected idempotent enqueue status %T", values[0])
	}
	jobID, ok := values[1].(string)
	if !ok {
		return "", fmt.Errorf("unexpected idempotent enqueue job ID %T", values[1])
	}
	if code == -1 {
		return "", ErrIdempotencyConflict
	}
	return jobID, nil
}

func (q *RedisQueue) Pop(ctx context.Context) (*Delivery, error) {
	if err := q.ensureReady(ctx); err != nil {
		return nil, err
	}

	for {
		if err := q.promoteDueRetries(ctx); err != nil {
			return nil, err
		}
		messages, next, err := q.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   q.stream,
			Group:    q.group,
			Consumer: q.consumer,
			MinIdle:  q.claimIdle,
			Start:    q.claimStart,
			Count:    1,
		}).Result()
		if err != nil {
			return nil, err
		}
		q.claimStart = next
		if len(messages) > 0 {
			delivery, err := q.prepareDelivery(ctx, messages[0])
			if errors.Is(err, errAlreadyFinished) {
				continue
			}
			return delivery, err
		}

		streams, err := q.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    q.group,
			Consumer: q.consumer,
			Streams:  []string{q.stream, ">"},
			Count:    1,
			Block:    time.Second,
		}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if len(streams) == 0 || len(streams[0].Messages) == 0 {
			continue
		}

		delivery, err := q.prepareDelivery(ctx, streams[0].Messages[0])
		if errors.Is(err, errAlreadyFinished) {
			continue
		}
		return delivery, err
	}
}

func (q *RedisQueue) ScheduleRetry(ctx context.Context, delivery Delivery, job model.Job, reason string, nextAttemptAt time.Time) error {
	if err := validateDelivery(delivery, job); err != nil {
		return err
	}
	if nextAttemptAt.IsZero() {
		return errors.New("next attempt time is required")
	}
	job.Status = model.JobStatusRetryScheduled
	job.Error = reason
	job.UpdatedAt = time.Now().UTC()
	nextAttemptAt = nextAttemptAt.UTC()
	job.NextAttemptAt = &nextAttemptAt
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}

	_, err = scheduleRetryScript.Run(
		ctx,
		q.client,
		[]string{q.stream, q.statusKey(job.ID), q.delayed},
		q.group,
		delivery.MessageID,
		q.consumer,
		string(data),
		string(job.Status),
		job.ID,
		nextAttemptAt.UnixMilli(),
	).Result()
	return err
}

func (q *RedisQueue) Complete(ctx context.Context, delivery Delivery) error {
	if err := validateDelivery(delivery, delivery.Job); err != nil {
		return err
	}
	job := delivery.Job
	job.Status = model.JobStatusSucceeded
	job.Error = ""
	job.UpdatedAt = time.Now().UTC()
	job.NextAttemptAt = nil
	completedAt := job.UpdatedAt
	job.CompletedAt = &completedAt
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}

	_, err = finishJobScript.Run(ctx, q.client, []string{q.stream, q.statusKey(job.ID)}, q.group, delivery.MessageID, q.consumer, string(data), string(job.Status), int(statusRetention.Seconds())).Result()
	return err
}

func (q *RedisQueue) Fail(ctx context.Context, delivery Delivery, job model.Job, reason string) error {
	if err := validateDelivery(delivery, job); err != nil {
		return err
	}
	job.Status = model.JobStatusFailed
	job.Error = reason
	job.UpdatedAt = time.Now().UTC()
	job.NextAttemptAt = nil
	completedAt := job.UpdatedAt
	job.CompletedAt = &completedAt
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}

	_, err = failJobScript.Run(
		ctx,
		q.client,
		[]string{q.stream, q.statusKey(job.ID), q.deadLetter},
		q.group,
		delivery.MessageID,
		q.consumer,
		string(data),
		string(job.Status),
		int(statusRetention.Seconds()),
	).Result()
	return err
}

func (q *RedisQueue) promoteDueRetries(ctx context.Context) error {
	_, err := promoteRetriesScript.Run(
		ctx,
		q.client,
		[]string{q.delayed, q.stream, q.name + ":job:"},
		time.Now().UTC().Format(time.RFC3339Nano),
		100,
	).Result()
	return err
}

func (q *RedisQueue) GetJob(ctx context.Context, id string) (*model.Job, error) {
	data, err := q.client.HGet(ctx, q.statusKey(id), "job").Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, err
	}

	var job model.Job
	if err := json.Unmarshal([]byte(data), &job); err != nil {
		return nil, fmt.Errorf("decode job %s: %w", id, err)
	}
	return &job, nil
}

func (q *RedisQueue) ListDeadLetters(ctx context.Context, cursor string, limit int) ([]DeadLetter, error) {
	if limit <= 0 {
		return nil, errors.New("dead-letter limit must be positive")
	}
	start := "-"
	if cursor != "" {
		if err := validateDeadLetterID(cursor); err != nil {
			return nil, err
		}
		start = "(" + cursor
	}
	messages, err := q.client.XRangeN(ctx, q.deadLetter, start, "+", int64(limit)).Result()
	if err != nil {
		return nil, err
	}

	deadLetters := make([]DeadLetter, 0, len(messages))
	for _, message := range messages {
		payload, ok := message.Values["job"]
		if !ok {
			return nil, fmt.Errorf("dead-letter entry %s has no job", message.ID)
		}
		var job model.Job
		if err := json.Unmarshal(fmt.Appendf(nil, "%v", payload), &job); err != nil {
			return nil, fmt.Errorf("decode dead-letter entry %s: %w", message.ID, err)
		}
		if job.ID == "" {
			return nil, fmt.Errorf("dead-letter entry %s has no job ID", message.ID)
		}
		deadLetters = append(deadLetters, DeadLetter{EntryID: message.ID, Job: job})
	}
	return deadLetters, nil
}

func (q *RedisQueue) ReplayDeadLetter(ctx context.Context, entryID string) (string, error) {
	if err := validateDeadLetterID(entryID); err != nil {
		return "", err
	}
	messages, err := q.client.XRangeN(ctx, q.deadLetter, entryID, entryID, 1).Result()
	if err != nil {
		return "", err
	}
	if len(messages) == 0 {
		return "", ErrDeadLetterNotFound
	}
	payload, ok := messages[0].Values["job"]
	if !ok {
		return "", fmt.Errorf("dead-letter entry %s has no job", entryID)
	}
	var job model.Job
	if err := json.Unmarshal(fmt.Appendf(nil, "%v", payload), &job); err != nil {
		return "", fmt.Errorf("decode dead-letter entry %s: %w", entryID, err)
	}
	if job.ID == "" || job.Status != model.JobStatusFailed {
		return "", ErrDeadLetterConflict
	}

	job.Status = model.JobStatusQueued
	job.Retries = 0
	job.Error = ""
	job.StartedAt = nil
	job.CompletedAt = nil
	job.NextAttemptAt = nil
	job.UpdatedAt = time.Now().UTC()
	data, err := json.Marshal(job)
	if err != nil {
		return "", err
	}

	result, err := replayDeadLetterScript.Run(
		ctx,
		q.client,
		[]string{q.deadLetter, q.stream, q.statusKey(job.ID)},
		entryID,
		job.ID,
		string(data),
		string(model.JobStatusQueued),
		int(statusRetention.Seconds()),
	).Int64()
	if err != nil {
		return "", err
	}
	switch result {
	case 0:
		return "", ErrDeadLetterNotFound
	case -1:
		return "", ErrDeadLetterConflict
	default:
		return job.ID, nil
	}
}

func validateDeadLetterID(id string) error {
	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return ErrInvalidDeadLetterID
	}
	for _, part := range parts {
		if _, err := strconv.ParseUint(part, 10, 64); err != nil {
			return ErrInvalidDeadLetterID
		}
	}
	return nil
}

func (q *RedisQueue) ensureReady(ctx context.Context) error {
	q.readyMu.Lock()
	defer q.readyMu.Unlock()

	if q.ready {
		return nil
	}
	if err := migrateListScript.Run(ctx, q.client, []string{q.name, q.stream, q.name + ":job:"}).Err(); err != nil {
		return err
	}
	err := q.client.XGroupCreateMkStream(ctx, q.stream, q.group, "0").Err()
	if err != nil && !redis.HasErrorPrefix(err, "BUSYGROUP") {
		return err
	}
	q.ready = true
	return nil
}

func (q *RedisQueue) prepareDelivery(ctx context.Context, message redis.XMessage) (*Delivery, error) {
	payload, ok := message.Values["job"]
	if !ok {
		return nil, fmt.Errorf("stream message %s has no job", message.ID)
	}
	var job model.Job
	if err := json.Unmarshal(fmt.Appendf(nil, "%v", payload), &job); err != nil {
		return nil, fmt.Errorf("decode stream message %s: %w", message.ID, err)
	}
	result, err := prepareDeliveryScript.Run(
		ctx,
		q.client,
		[]string{q.stream, q.statusKey(job.ID)},
		q.group,
		message.ID,
		q.consumer,
		time.Now().UTC().Format(time.RFC3339Nano),
	).Result()
	if err != nil {
		return nil, err
	}
	if result == int64(0) {
		return nil, errAlreadyFinished
	}
	data, ok := result.(string)
	if !ok {
		return nil, fmt.Errorf("unexpected delivery result %T", result)
	}
	if err := json.Unmarshal([]byte(data), &job); err != nil {
		return nil, fmt.Errorf("decode job status for %s: %w", job.ID, err)
	}
	return &Delivery{Job: job, MessageID: message.ID}, nil
}

func (q *RedisQueue) statusKey(id string) string {
	return q.name + ":job:" + id
}

func validateDelivery(delivery Delivery, job model.Job) error {
	if delivery.MessageID == "" {
		return errors.New("delivery message ID is required")
	}
	if delivery.Job.ID == "" || delivery.Job.ID != job.ID {
		return errors.New("delivery and job IDs do not match")
	}
	return nil
}

var errAlreadyFinished = errors.New("job already finished")

var pushJobScript = redis.NewScript(`
local streamType = redis.call("TYPE", KEYS[1]).ok
local statusType = redis.call("TYPE", KEYS[2]).ok
if streamType ~= "none" and streamType ~= "stream" then
  return redis.error_reply("job stream key has the wrong type")
end
if statusType ~= "none" and statusType ~= "hash" then
  return redis.error_reply("job status key has the wrong type")
end
local existing = redis.call("HGET", KEYS[2], "job")
if existing then
  local oldJob = cjson.decode(existing)
  local newJob = cjson.decode(ARGV[1])
  if oldJob.id == newJob.id and oldJob.type == newJob.type and oldJob.payload == newJob.payload then
    return 0
  end
  return redis.error_reply("job ID already exists with different data")
end
redis.call("HSET", KEYS[2], "job", ARGV[1], "status", ARGV[2])
redis.call("XADD", KEYS[1], "*", "job", ARGV[1])
return 1
`)

var pushIdempotentJobScript = redis.NewScript(`
local streamType = redis.call("TYPE", KEYS[1]).ok
local statusType = redis.call("TYPE", KEYS[2]).ok
local idempotencyType = redis.call("TYPE", KEYS[3]).ok
if streamType ~= "none" and streamType ~= "stream" then
  return redis.error_reply("job stream key has the wrong type")
end
if statusType ~= "none" and statusType ~= "hash" then
  return redis.error_reply("job status key has the wrong type")
end
if idempotencyType ~= "none" and idempotencyType ~= "string" then
  return redis.error_reply("idempotency key has the wrong type")
end
local existing = redis.call("GET", KEYS[3])
if existing then
  local separator = string.find(existing, "|", 1, true)
  if not separator then
    return redis.error_reply("idempotency record is invalid")
  end
  local existingID = string.sub(existing, 1, separator - 1)
  local existingFingerprint = string.sub(existing, separator + 1)
  if existingFingerprint ~= ARGV[3] then
    return {-1, existingID}
  end
  return {0, existingID}
end
if redis.call("HGET", KEYS[2], "job") then
  return redis.error_reply("job ID already exists")
end
redis.call("HSET", KEYS[2], "job", ARGV[1], "status", ARGV[2])
redis.call("XADD", KEYS[1], "*", "job", ARGV[1])
redis.call("SET", KEYS[3], ARGV[4], "EX", ARGV[5])
return {1, ARGV[6]}
`)

var scheduleRetryScript = redis.NewScript(`
local pending = redis.call("XPENDING", KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then
  local status = redis.call("HGET", KEYS[2], "status")
  if status == "retry_scheduled" then
    return 0
  end
  return redis.error_reply("job delivery is not owned by this worker")
end
local status = redis.call("HGET", KEYS[2], "status")
if status == "retry_scheduled" then
  return 0
end
if status ~= "running" then
  return redis.error_reply("job is not running")
end
local delayedType = redis.call("TYPE", KEYS[3]).ok
if delayedType ~= "none" and delayedType ~= "zset" then
  return redis.error_reply("delayed retry key is not a sorted set")
end
redis.call("HSET", KEYS[2], "job", ARGV[4], "status", ARGV[5])
redis.call("ZADD", KEYS[3], ARGV[7], ARGV[6])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("XDEL", KEYS[1], ARGV[2])
return 1
`)

var finishJobScript = redis.NewScript(`
local pending = redis.call("XPENDING", KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then
  local status = redis.call("HGET", KEYS[2], "status")
  if status == ARGV[5] then
    return 0
  end
  return redis.error_reply("job delivery is not pending")
end
redis.call("HSET", KEYS[2], "job", ARGV[4], "status", ARGV[5])
redis.call("EXPIRE", KEYS[2], ARGV[6])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("XDEL", KEYS[1], ARGV[2])
return 1
`)

var failJobScript = redis.NewScript(`
local pending = redis.call("XPENDING", KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then
  local status = redis.call("HGET", KEYS[2], "status")
  if status == "failed" then
    return 0
  end
  return redis.error_reply("job delivery is not owned by this worker")
end
local statusType = redis.call("TYPE", KEYS[2]).ok
local deadLetterType = redis.call("TYPE", KEYS[3]).ok
if statusType ~= "hash" then
  return redis.error_reply("job status key has the wrong type")
end
if deadLetterType ~= "none" and deadLetterType ~= "stream" then
  return redis.error_reply("dead-letter key has the wrong type")
end
redis.call("XADD", KEYS[3], "*", "job", ARGV[4])
redis.call("HSET", KEYS[2], "job", ARGV[4], "status", ARGV[5])
redis.call("EXPIRE", KEYS[2], ARGV[6])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("XDEL", KEYS[1], ARGV[2])
return 1
`)

var replayDeadLetterScript = redis.NewScript(`
local deadLetterType = redis.call("TYPE", KEYS[1]).ok
local streamType = redis.call("TYPE", KEYS[2]).ok
local statusType = redis.call("TYPE", KEYS[3]).ok
if deadLetterType == "none" then
  return 0
end
if deadLetterType ~= "stream" then
  return redis.error_reply("dead-letter key is not a stream")
end
if streamType ~= "none" and streamType ~= "stream" then
  return redis.error_reply("job stream key has the wrong type")
end
if statusType ~= "none" and statusType ~= "hash" then
  return redis.error_reply("job status key has the wrong type")
end
local entries = redis.call("XRANGE", KEYS[1], ARGV[1], ARGV[1])
if #entries == 0 then
  return 0
end
local entryJob
local fields = entries[1][2]
for i = 1, #fields, 2 do
  if fields[i] == "job" then
    entryJob = cjson.decode(fields[i + 1])
    break
  end
end
if not entryJob or entryJob.id ~= ARGV[2] or entryJob.status ~= "failed" then
  return -1
end
local currentStatus = redis.call("HGET", KEYS[3], "status")
if currentStatus and currentStatus ~= "failed" then
  return -1
end
local currentJob = redis.call("HGET", KEYS[3], "job")
if currentJob then
  local decodedJob = cjson.decode(currentJob)
  if decodedJob.id ~= ARGV[2] or decodedJob.status ~= "failed" then
    return -1
  end
end
redis.call("XADD", KEYS[2], "*", "job", ARGV[3])
redis.call("HSET", KEYS[3], "job", ARGV[3], "status", ARGV[4])
redis.call("EXPIRE", KEYS[3], ARGV[5])
redis.call("XDEL", KEYS[1], ARGV[1])
return 1
`)

var prepareDeliveryScript = redis.NewScript(`
local pending = redis.call("XPENDING", KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then
  return redis.error_reply("job delivery is not owned by this worker")
end
local data = redis.call("HGET", KEYS[2], "job")
if not data then
  return redis.error_reply("job status was not found")
end
local job = cjson.decode(data)
if job.status == "succeeded" or job.status == "failed" then
  redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
  redis.call("XDEL", KEYS[1], ARGV[2])
  return 0
end
job.status = "running"
job.updated_at = ARGV[4]
if not job.started_at then
  job.started_at = ARGV[4]
end
data = cjson.encode(job)
redis.call("HSET", KEYS[2], "job", data, "status", job.status)
return data
`)

var promoteRetriesScript = redis.NewScript(`
local redisTime = redis.call("TIME")
local now = redisTime[1] * 1000 + math.floor(redisTime[2] / 1000)
local streamType = redis.call("TYPE", KEYS[2]).ok
if streamType ~= "none" and streamType ~= "stream" then
  return redis.error_reply("job stream key has the wrong type")
end
local ids = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", now, "LIMIT", 0, ARGV[2])
local entries = {}
for i = 1, #ids do
  local data = redis.call("HGET", KEYS[3] .. ids[i], "job")
  if not data then
    return redis.error_reply("scheduled job status was not found")
  end
  local job = cjson.decode(data)
  if job.status ~= "retry_scheduled" then
    return redis.error_reply("scheduled job has an invalid status")
  end
  table.insert(entries, {id = ids[i], job = job})
end
for i = 1, #entries do
  local entry = entries[i]
  entry.job.status = "queued"
  entry.job.updated_at = ARGV[1]
  entry.job.next_attempt_at = nil
  local data = cjson.encode(entry.job)
  redis.call("HSET", KEYS[3] .. entry.id, "job", data, "status", entry.job.status)
  redis.call("XADD", KEYS[2], "*", "job", data)
  redis.call("ZREM", KEYS[1], entry.id)
end
return #entries
`)
var migrateListScript = redis.NewScript(`
local keyType = redis.call("TYPE", KEYS[1]).ok
if keyType ~= "list" then
  return 0
end
local jobs = redis.call("LRANGE", KEYS[1], 0, -1)
local decoded = {}
local streamType = redis.call("TYPE", KEYS[2]).ok
if streamType ~= "none" and streamType ~= "stream" then
  return redis.error_reply("job stream key has the wrong type")
end
for i = #jobs, 1, -1 do
  local job = cjson.decode(jobs[i])
  if not job.id or job.id == "" then
    return redis.error_reply("legacy job has no ID")
  end
  local statusType = redis.call("TYPE", KEYS[3] .. job.id).ok
  if statusType ~= "none" and statusType ~= "hash" then
    return redis.error_reply("legacy job status key has the wrong type")
  end
  job.status = "queued"
  if not job.updated_at then
    job.updated_at = job.created_at
  end
  table.insert(decoded, cjson.encode(job))
end
for i = 1, #decoded do
  local data = decoded[i]
  local job = cjson.decode(data)
  redis.call("XADD", KEYS[2], "*", "job", data)
  redis.call("HSET", KEYS[3] .. job.id, "job", data, "status", job.status)
end
redis.call("DEL", KEYS[1])
return #jobs
`)
