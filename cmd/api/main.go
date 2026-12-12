package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
	"github.com/google/uuid"
)

type JobRequest struct {
	Type    string `json:"type"`
	Payload string `json:"payload"`
}

type jobQueue interface {
	Push(ctx context.Context, job model.Job) error
}

func main() {
	q := queue.NewRedisQueue("jobs")
	http.Handle("/jobs", newJobHandler(q))
	log.Println("Job API listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func newJobHandler(q jobQueue) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req JobRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}
		job := model.Job{
			ID:        uuid.NewString(),
			Type:      req.Type,
			Payload:   req.Payload,
			Retries:   0,
			CreatedAt: time.Now(),
		}
		if err := q.Push(r.Context(), job); err != nil {
			http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
			return
		}
		resp := map[string]string{
			"id":     job.ID,
			"status": "queued",
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
}
