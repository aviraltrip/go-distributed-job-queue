package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
	"github.com/google/uuid"
)

const maxJobRequestBytes = 1 << 20
const maxIdempotencyKeyBytes = 255
const defaultDeadLetterPageSize = 50
const maxDeadLetterPageSize = 100
const apiShutdownTimeout = 10 * time.Second

type JobRequest struct {
	Type    string `json:"type"`
	Payload string `json:"payload"`
}

type jobStore interface {
	Push(ctx context.Context, job model.Job) error
	PushWithIdempotencyKey(ctx context.Context, job model.Job, key string) (string, error)
	GetJob(ctx context.Context, id string) (*model.Job, error)
	ListDeadLetters(ctx context.Context, cursor string, limit int) ([]queue.DeadLetter, error)
	ReplayDeadLetter(ctx context.Context, entryID string) (string, error)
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

type deadLetterResponse struct {
	ID        string          `json:"id"`
	JobID     string          `json:"job_id"`
	Type      string          `json:"type"`
	Status    model.JobStatus `json:"status"`
	Attempts  int             `json:"attempts"`
	Error     string          `json:"error"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
}

type deadLetterListResponse struct {
	Items      []deadLetterResponse `json:"items"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

func main() {
	if err := runAPI(); err != nil {
		log.Fatal(err)
	}
}

func runAPI() error {
	shutdownTimeout, err := apiGracefulShutdownTimeout()
	if err != nil {
		return err
	}
	q, err := queue.NewRedisQueue("jobs")
	if err != nil {
		return fmt.Errorf("initialize job queue: %w", err)
	}
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		return errors.Join(fmt.Errorf("listen on :8080: %w", err), q.Close())
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	server := &http.Server{
		Handler:           newJobHandler(q),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Println("Job API listening on :8080")
	return serveAPI(ctx, server, listener, shutdownTimeout, q.Close)
}

func apiGracefulShutdownTimeout() (time.Duration, error) {
	value := os.Getenv("API_SHUTDOWN_TIMEOUT")
	if value == "" {
		return apiShutdownTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, errors.New("API_SHUTDOWN_TIMEOUT must be a positive duration")
	}
	return timeout, nil
}

func serveAPI(ctx context.Context, server *http.Server, listener net.Listener, shutdownTimeout time.Duration, closeQueue func() error) error {
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(listener)
	}()

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.Join(fmt.Errorf("serve API: %w", err), closeQueue())
		}
		return closeQueue()
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		if closeErr := server.Close(); closeErr != nil {
			shutdownErr = errors.Join(shutdownErr, closeErr)
		}
	}

	serveErr := <-serverErr
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	if serveErr != nil {
		serveErr = fmt.Errorf("serve API: %w", serveErr)
	}
	if shutdownErr != nil {
		shutdownErr = fmt.Errorf("shutdown API: %w", shutdownErr)
	}
	return errors.Join(serveErr, shutdownErr, closeQueue())
}

func newJobHandler(store jobStore) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		submitJob(w, r, store)
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		getJob(w, r, store)
	})
	mux.HandleFunc("GET /dlq", func(w http.ResponseWriter, r *http.Request) {
		listDeadLetters(w, r, store)
	})
	mux.HandleFunc("POST /dlq/{id}/replay", func(w http.ResponseWriter, r *http.Request) {
		replayDeadLetter(w, r, store)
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
	idempotencyKey := r.Header.Get("Idempotency-Key")
	if strings.TrimSpace(idempotencyKey) == "" {
		if idempotencyKey != "" {
			http.Error(w, "Idempotency-Key must not be blank", http.StatusBadRequest)
			return
		}
		if err := store.Push(r.Context(), job); err != nil {
			log.Printf("failed to enqueue job %s: %v", job.ID, err)
			http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
			return
		}
	} else {
		idempotencyKey = strings.TrimSpace(idempotencyKey)
		if len(idempotencyKey) > maxIdempotencyKeyBytes {
			http.Error(w, "Idempotency-Key is too long", http.StatusBadRequest)
			return
		}
		jobID, err := store.PushWithIdempotencyKey(r.Context(), job, idempotencyKey)
		if errors.Is(err, queue.ErrIdempotencyConflict) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err != nil {
			log.Printf("failed to enqueue job %s: %v", job.ID, err)
			http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
			return
		}
		job.ID = jobID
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

func listDeadLetters(w http.ResponseWriter, r *http.Request, store jobStore) {
	cursor, limit, err := parseDeadLetterQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	entries, err := store.ListDeadLetters(r.Context(), cursor, limit+1)
	if err != nil {
		log.Printf("failed to list dead-letter jobs: %v", err)
		http.Error(w, "failed to list dead-letter jobs", http.StatusInternalServerError)
		return
	}

	nextCursor := ""
	if len(entries) > limit {
		entries = entries[:limit]
		nextCursor = entries[len(entries)-1].EntryID
	}
	items := make([]deadLetterResponse, 0, len(entries))
	for _, entry := range entries {
		items = append(items, deadLetterResponse{
			ID:        entry.EntryID,
			JobID:     entry.Job.ID,
			Type:      entry.Job.Type,
			Status:    entry.Job.Status,
			Attempts:  jobAttempts(entry.Job),
			Error:     entry.Job.Error,
			CreatedAt: entry.Job.CreatedAt,
			UpdatedAt: entry.Job.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, deadLetterListResponse{Items: items, NextCursor: nextCursor})
}

func parseDeadLetterQuery(r *http.Request) (string, int, error) {
	query := r.URL.Query()
	cursor := ""
	if values, ok := query["cursor"]; ok {
		if len(values) != 1 {
			return "", 0, errors.New("cursor must be provided once")
		}
		cursor = values[0]
		if cursor != "" && !validStreamID(cursor) {
			return "", 0, errors.New("cursor must be a Redis stream entry ID")
		}
	}

	limit := defaultDeadLetterPageSize
	if values, ok := query["limit"]; ok {
		if len(values) != 1 {
			return "", 0, errors.New("limit must be provided once")
		}
		parsed, err := strconv.Atoi(values[0])
		if err != nil || parsed <= 0 || parsed > maxDeadLetterPageSize {
			return "", 0, fmt.Errorf("limit must be between 1 and %d", maxDeadLetterPageSize)
		}
		limit = parsed
	}
	return cursor, limit, nil
}

func validStreamID(id string) bool {
	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return false
	}
	for _, part := range parts {
		if _, err := strconv.ParseUint(part, 10, 64); err != nil {
			return false
		}
	}
	return true
}

func replayDeadLetter(w http.ResponseWriter, r *http.Request, store jobStore) {
	entryID := r.PathValue("id")
	if !validStreamID(entryID) {
		http.Error(w, "dead-letter entry ID must be a Redis stream entry ID", http.StatusBadRequest)
		return
	}
	jobID, err := store.ReplayDeadLetter(r.Context(), entryID)
	if errors.Is(err, queue.ErrDeadLetterNotFound) {
		http.Error(w, "dead-letter entry not found", http.StatusNotFound)
		return
	}
	if errors.Is(err, queue.ErrDeadLetterConflict) {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if err != nil {
		log.Printf("failed to replay dead-letter entry %s: %v", entryID, err)
		http.Error(w, "failed to replay dead-letter job", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{
		"id":     jobID,
		"status": string(model.JobStatusQueued),
	})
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
