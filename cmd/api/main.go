package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
	"github.com/google/uuid"
)

const maxJobRequestBytes = 1 << 20

type JobRequest struct {
	Type    string `json:"type"`
	Payload string `json:"payload"`
}

type jobStore interface {
	Push(ctx context.Context, job model.Job) error
	GetJob(ctx context.Context, id string) (*model.Job, error)
}

type jobStatusResponse struct {
	ID            string          `json:"id"`
	Type          string          `json:"type"`
	Status        model.JobStatus `json:"status"`
	Attempts      int             `json:"attempts"`
	Error         string          `json:"error,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
	StartedAt     *time.Time      `json:"started_at,omitempty"`
	CompletedAt   *time.Time      `json:"completed_at,omitempty"`
	NextAttemptAt *time.Time      `json:"next_attempt_at,omitempty"`
}

func main() {
	q := queue.NewRedisQueue("jobs")
	log.Println("Job API listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", newJobHandler(q)))
}

func newJobHandler(store jobStore) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		submitJob(w, r, store)
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		getJob(w, r, store)
	})
	return mux
}

func submitJob(w http.ResponseWriter, r *http.Request, store jobStore) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		http.Error(w, "content type must be application/json", http.StatusUnsupportedMediaType)
		return
	}

	req, statusCode, err := decodeJobRequest(w, r)
	if err != nil {
		http.Error(w, err.Error(), statusCode)
		return
	}
	req.Type = strings.TrimSpace(req.Type)
	if req.Type == "" || strings.TrimSpace(req.Payload) == "" {
		http.Error(w, "type and payload are required", http.StatusBadRequest)
		return
	}

	job := model.Job{
		ID:        uuid.NewString(),
		Type:      req.Type,
		Payload:   req.Payload,
		CreatedAt: time.Now().UTC(),
	}
	if err := store.Push(r.Context(), job); err != nil {
		log.Printf("failed to enqueue job %s: %v", job.ID, err)
		http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"id":     job.ID,
		"status": string(model.JobStatusQueued),
	})
}

func decodeJobRequest(w http.ResponseWriter, r *http.Request) (JobRequest, int, error) {
	var req JobRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJobRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return req, http.StatusRequestEntityTooLarge, errors.New("request body is too large")
		}
		return req, http.StatusBadRequest, errors.New("invalid request body")
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return req, http.StatusRequestEntityTooLarge, errors.New("request body is too large")
		}
		return req, http.StatusBadRequest, errors.New("request body must contain one JSON object")
	}
	return req, http.StatusOK, nil
}

func getJob(w http.ResponseWriter, r *http.Request, store jobStore) {
	job, err := store.GetJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, queue.ErrJobNotFound) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	if err != nil {
		log.Printf("failed to get job %s: %v", r.PathValue("id"), err)
		http.Error(w, "failed to get job", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, jobStatusResponse{
		ID:            job.ID,
		Type:          job.Type,
		Status:        job.Status,
		Attempts:      jobAttempts(*job),
		Error:         job.Error,
		CreatedAt:     job.CreatedAt,
		UpdatedAt:     job.UpdatedAt,
		StartedAt:     job.StartedAt,
		CompletedAt:   job.CompletedAt,
		NextAttemptAt: job.NextAttemptAt,
	})
}

func jobAttempts(job model.Job) int {
	if job.Status == model.JobStatusRunning || job.Status == model.JobStatusSucceeded {
		return job.Retries + 1
	}
	return job.Retries
}

func writeJSON(w http.ResponseWriter, statusCode int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("failed to write JSON response: %v", err)
	}
}
