package queue

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/redis/go-redis/v9"
)

type RedisQueue struct {
	client *redis.Client
	name   string
}

func NewRedisQueue(queueName string) *RedisQueue {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})
	return &RedisQueue{
		client: rdb,
		name:   queueName,
	}
}

func (q *RedisQueue) Push(ctx context.Context, job model.Job) error {
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return q.client.LPush(ctx, q.name, data).Err()
}

func (q *RedisQueue) Pop(ctx context.Context) (*model.Job, error) {
	res, err := q.client.BRPop(ctx, 0*time.Second, q.name).Result()
	if err != nil {
		return nil, err
	}
	var job model.Job
	if err := json.Unmarshal([]byte(res[1]), &job); err != nil {
		return nil, err
	}
	return &job, nil
}
