package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
	"github.com/aviraltrip/go-distributed-job-queue/pkg/queue"
)

type testJobStore struct {
	job             model.Job
	jobs            map[string]model.Job
	idempotencyJobs map[string]model.Job
	deadLetters     []queue.DeadLetter
	pushErr         error
	getErr          error
	listErr         error
	replayErr       error
	pushed          bool
	pushCount       int
}

func (s *testJobStore) Push(_ context.Context, job model.Job) error {
	s.pushed = true
	s.pushCount++
	s.job = job
	if s.pushErr != nil {
		return s.pushErr
	}
	if s.jobs == nil {
		s.jobs = make(map[string]model.Job)
	}
	s.jobs[job.ID] = job
	return nil
}

func (s *testJobStore) PushWithIdempotencyKey(_ context.Context, job model.Job, key string) (string, error) {
	s.pushed = true
	if s.pushErr != nil {
		return "", s.pushErr
	}
	if s.idempotencyJobs == nil {
		s.idempotencyJobs = make(map[string]model.Job)
	}
	if existing, ok := s.idempotencyJobs[key]; ok {
		if existing.Type != job.Type || existing.Payload != job.Payload {
			return "", queue.ErrIdempotencyConflict
		}
		return existing.ID, nil
	}
	s.pushCount++
	s.job = job
	s.idempotencyJobs[key] = job
	if s.jobs == nil {
		s.jobs = make(map[string]model.Job)
	}
	s.jobs[job.ID] = job
	return job.ID, nil
}

func (s *testJobStore) GetJob(_ context.Context, id string) (*model.Job, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	job, ok := s.jobs[id]
	if !ok {
		return nil, queue.ErrJobNotFound
	}
	return &job, nil
}

func (s *testJobStore) ListDeadLetters(_ context.Context, cursor string, limit int) ([]queue.DeadLetter, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	start := 0
	if cursor != "" {
		for i, entry := range s.deadLetters {
			if entry.EntryID == cursor {
				start = i + 1
				break
			}
		}
	}
	end := start + limit
	if end > len(s.deadLetters) {
		end = len(s.deadLetters)
	}
	return append([]queue.DeadLetter(nil), s.deadLetters[start:end]...), nil
}

func (s *testJobStore) ReplayDeadLetter(_ context.Context, entryID string) (string, error) {
	if s.replayErr != nil {
		return "", s.replayErr
	}
	for i, entry := range s.deadLetters {
		if entry.EntryID != entryID {
			continue
		}
		if entry.Job.Status != model.JobStatusFailed {
			return "", queue.ErrDeadLetterConflict
		}
		s.deadLetters = append(s.deadLetters[:i], s.deadLetters[i+1:]...)
		return entry.Job.ID, nil
	}
	return "", queue.ErrDeadLetterNotFound
}

func TestSubmitJob(t *testing.T) {
	tests := []struct {
		name        string
		method      string
		body        string
		contentType string
		pushErr     error
		wantStatus  int
		wantPush    bool
		oversized   bool
	}{
		{
			name:        "accepts a valid job",
			method:      http.MethodPost,
			body:        `{"type":" email ","payload":"hello world"}`,
			contentType: "application/json; charset=utf-8",
			wantStatus:  http.StatusAccepted,
			wantPush:    true,
		},
		{
			name:        "rejects other methods",
			method:      http.MethodGet,
			body:        `{}`,
			contentType: "application/json",
			wantStatus:  http.StatusMethodNotAllowed,
		},
		{
			name:        "rejects malformed JSON",
			method:      http.MethodPost,
			body:        `{"type":`,
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "rejects missing fields",
			method:      http.MethodPost,
			body:        `{"type":"email","payload":"  "}`,
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "rejects missing type",
			method:      http.MethodPost,
			body:        `{"payload":"hello"}`,
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "rejects unknown fields",
			method:      http.MethodPost,
			body:        `{"type":"email","payload":"hello","other":true}`,
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "rejects multiple JSON values",
			method:      http.MethodPost,
			body:        `{"type":"email","payload":"hello"} {}`,
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:       "requires JSON content type",
			method:     http.MethodPost,
			body:       `{"type":"email","payload":"hello"}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:        "reports enqueue failures",
			method:      http.MethodPost,
			body:        `{"type":"email","payload":"hello world"}`,
			contentType: "application/json",
			pushErr:     errors.New("redis unavailable"),
			wantStatus:  http.StatusInternalServerError,
			wantPush:    true,
		},
		{
			name:        "rejects oversized body",
			method:      http.MethodPost,
			contentType: "application/json",
			wantStatus:  http.StatusRequestEntityTooLarge,
			oversized:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &testJobStore{pushErr: tt.pushErr}
			body := tt.body
			if tt.oversized {
				body = `{"type":"email","payload":"hello"}` + strings.Repeat(" ", maxJobRequestBytes)
			}
			req := httptest.NewRequest(tt.method, "/jobs", strings.NewReader(body))
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			rec := httptest.NewRecorder()

			newJobHandler(store).ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body: %s", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if store.pushed != tt.wantPush {
				t.Fatalf("job pushed = %t, want %t", store.pushed, tt.wantPush)
			}
			if !tt.wantPush || tt.pushErr != nil {
				return
			}
			if store.job.Type != "email" || store.job.Payload != "hello world" {
				t.Fatalf("queued job = %#v", store.job)
			}

			var response struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			}
			if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.ID != store.job.ID || response.Status != "queued" {
				t.Fatalf("response = %#v", response)
			}
		})
	}
}

func TestSubmitJobWithIdempotencyKey(t *testing.T) {
	store := &testJobStore{}
	handler := newJobHandler(store)
	submit := func(payload string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "request-1")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var response struct {
			ID string `json:"id"`
		}
		if rec.Code == http.StatusAccepted {
			if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
		}
		return rec.Code, response.ID
	}

	firstStatus, firstID := submit(`{"type":"http","payload":"request"}`)
	secondStatus, secondID := submit(`{"type":"http","payload":"request"}`)
	if firstStatus != http.StatusAccepted || secondStatus != http.StatusAccepted {
		t.Fatalf("statuses = %d, %d; want %d, %d", firstStatus, secondStatus, http.StatusAccepted, http.StatusAccepted)
	}
	if firstID == "" || secondID != firstID {
		t.Fatalf("job IDs = %q, %q; want the same non-empty ID", firstID, secondID)
	}
	if store.pushCount != 1 {
		t.Fatalf("enqueue count = %d, want 1", store.pushCount)
	}

	conflictStatus, _ := submit(`{"type":"http","payload":"different"}`)
	if conflictStatus != http.StatusConflict {
		t.Fatalf("conflicting request status = %d, want %d", conflictStatus, http.StatusConflict)
	}
	if store.pushCount != 1 {
		t.Fatalf("enqueue count after conflict = %d, want 1", store.pushCount)
	}
}

func TestSubmitJobRejectsInvalidIdempotencyKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
	}{
		{name: "blank", key: "  "},
		{name: "too long", key: strings.Repeat("x", maxIdempotencyKeyBytes+1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &testJobStore{}
			req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"type":"http","payload":"request"}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", tt.key)
			rec := httptest.NewRecorder()
			newJobHandler(store).ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
			if store.pushed {
				t.Fatal("job was enqueued with an invalid idempotency key")
			}
		})
	}
}

func TestGetJobStatus(t *testing.T) {
	tests := []struct {
		name         string
		status       model.JobStatus
		retries      int
		wantAttempts int
	}{
		{name: "queued before first attempt", status: model.JobStatusQueued, retries: 0, wantAttempts: 0},
		{name: "queued after a failed attempt", status: model.JobStatusQueued, retries: 1, wantAttempts: 1},
		{name: "running after a retry", status: model.JobStatusRunning, retries: 1, wantAttempts: 2},
		{name: "retry scheduled", status: model.JobStatusRetryScheduled, retries: 2, wantAttempts: 2},
		{name: "succeeded after a retry", status: model.JobStatusSucceeded, retries: 1, wantAttempts: 2},
		{name: "failed after retries", status: model.JobStatusFailed, retries: 4, wantAttempts: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			createdAt := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
			startedAt := createdAt.Add(time.Minute)
			completedAt := startedAt.Add(time.Minute)
			job := model.Job{
				ID:          "job-1",
				Type:        "email",
				Status:      tt.status,
				Retries:     tt.retries,
				Error:       "previous failure",
				CreatedAt:   createdAt,
				UpdatedAt:   completedAt,
				StartedAt:   &startedAt,
				CompletedAt: &completedAt,
			}
			if tt.status == model.JobStatusRetryScheduled {
				nextAttemptAt := completedAt.Add(time.Minute)
				job.NextAttemptAt = &nextAttemptAt
			}
			store := &testJobStore{jobs: map[string]model.Job{job.ID: job}}
			req := httptest.NewRequest(http.MethodGet, "/jobs/"+job.ID, nil)
			rec := httptest.NewRecorder()

			newJobHandler(store).ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
			}
			var response jobStatusResponse
			if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.ID != job.ID || response.Type != job.Type || response.Status != tt.status {
				t.Fatalf("response identity/status = %#v", response)
			}
			if response.Attempts != tt.wantAttempts {
				t.Fatalf("attempts = %d, want %d", response.Attempts, tt.wantAttempts)
			}
			if response.Error != job.Error || response.CreatedAt != job.CreatedAt || response.UpdatedAt != job.UpdatedAt {
				t.Fatalf("response details = %#v", response)
			}
			if response.StartedAt == nil || !response.StartedAt.Equal(startedAt) {
				t.Fatalf("started_at = %v, want %v", response.StartedAt, startedAt)
			}
			if response.CompletedAt == nil || !response.CompletedAt.Equal(completedAt) {
				t.Fatalf("completed_at = %v, want %v", response.CompletedAt, completedAt)
			}
			if tt.status == model.JobStatusRetryScheduled && (response.NextAttemptAt == nil || !response.NextAttemptAt.Equal(*job.NextAttemptAt)) {
				t.Fatalf("next_attempt_at = %v, want %v", response.NextAttemptAt, job.NextAttemptAt)
			}
		})
	}
}

func TestGetJobErrors(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		getErr     error
		wantStatus int
	}{
		{
			name:       "returns not found for unknown job",
			method:     http.MethodGet,
			path:       "/jobs/missing",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "reports storage errors",
			method:     http.MethodGet,
			path:       "/jobs/job-1",
			getErr:     errors.New("redis unavailable"),
			wantStatus: http.StatusInternalServerError,
		},
		{
			name:       "rejects other methods",
			method:     http.MethodPost,
			path:       "/jobs/job-1",
			wantStatus: http.StatusMethodNotAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &testJobStore{getErr: tt.getErr}
			req := httptest.NewRequest(tt.method, tt.path, nil)
			rec := httptest.NewRecorder()

			newJobHandler(store).ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
		})
	}
}

func TestListDeadLettersPaginates(t *testing.T) {
	first := testDeadLetter("100-0", "job-1", 3)
	second := testDeadLetter("200-0", "job-2", 1)
	store := &testJobStore{deadLetters: []queue.DeadLetter{first, second}}
	handler := newJobHandler(store)

	firstRequest := httptest.NewRequest(http.MethodGet, "/dlq?limit=1", nil)
	firstResponse := httptest.NewRecorder()
	handler.ServeHTTP(firstResponse, firstRequest)
	if firstResponse.Code != http.StatusOK {
		t.Fatalf("first page status = %d, want %d", firstResponse.Code, http.StatusOK)
	}
	var firstPage deadLetterListResponse
	if err := json.NewDecoder(firstResponse.Body).Decode(&firstPage); err != nil {
		t.Fatalf("decode first page: %v", err)
	}
	if len(firstPage.Items) != 1 || firstPage.Items[0].ID != first.EntryID || firstPage.Items[0].JobID != first.Job.ID {
		t.Fatalf("first page items = %#v", firstPage.Items)
	}
	if firstPage.Items[0].Attempts != 3 || firstPage.Items[0].Error != first.Job.Error || firstPage.NextCursor != first.EntryID {
		t.Fatalf("first page details = %#v", firstPage)
	}

	secondRequest := httptest.NewRequest(http.MethodGet, "/dlq?limit=1&cursor="+firstPage.NextCursor, nil)
	secondResponse := httptest.NewRecorder()
	handler.ServeHTTP(secondResponse, secondRequest)
	var secondPage deadLetterListResponse
	if err := json.NewDecoder(secondResponse.Body).Decode(&secondPage); err != nil {
		t.Fatalf("decode second page: %v", err)
	}
	if secondResponse.Code != http.StatusOK || len(secondPage.Items) != 1 || secondPage.Items[0].ID != second.EntryID || secondPage.NextCursor != "" {
		t.Fatalf("second page status/items/cursor = %d, %#v, %q", secondResponse.Code, secondPage.Items, secondPage.NextCursor)
	}
}

func TestListDeadLettersRejectsInvalidQuery(t *testing.T) {
	for _, path := range []string{
		"/dlq?limit=0",
		"/dlq?limit=101",
		"/dlq?limit=1&limit=2",
		"/dlq?cursor=invalid",
	} {
		t.Run(path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			newJobHandler(&testJobStore{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
		})
	}
}

func TestReplayDeadLetter(t *testing.T) {
	store := &testJobStore{deadLetters: []queue.DeadLetter{testDeadLetter("100-0", "job-1", 2)}}
	handler := newJobHandler(store)

	req := httptest.NewRequest(http.MethodPost, "/dlq/100-0/replay", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("replay status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	var response struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
		t.Fatalf("decode replay response: %v", err)
	}
	if response.ID != "job-1" || response.Status != string(model.JobStatusQueued) {
		t.Fatalf("replay response = %#v", response)
	}
	if len(store.deadLetters) != 0 {
		t.Fatalf("dead letters after replay = %d, want 0", len(store.deadLetters))
	}

	repeat := httptest.NewRecorder()
	handler.ServeHTTP(repeat, httptest.NewRequest(http.MethodPost, "/dlq/100-0/replay", nil))
	if repeat.Code != http.StatusNotFound {
		t.Fatalf("repeat replay status = %d, want %d", repeat.Code, http.StatusNotFound)
	}

	invalid := httptest.NewRecorder()
	handler.ServeHTTP(invalid, httptest.NewRequest(http.MethodPost, "/dlq/not-an-id/replay", nil))
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid replay ID status = %d, want %d", invalid.Code, http.StatusBadRequest)
	}
}

func TestReplayDeadLetterConflict(t *testing.T) {
	store := &testJobStore{replayErr: queue.ErrDeadLetterConflict}
	rec := httptest.NewRecorder()
	newJobHandler(store).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/dlq/100-0/replay", nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusConflict)
	}
}

func testDeadLetter(entryID, jobID string, retries int) queue.DeadLetter {
	createdAt := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	return queue.DeadLetter{
		EntryID: entryID,
		Job: model.Job{
			ID:        jobID,
			Type:      "flaky",
			Status:    model.JobStatusFailed,
			Retries:   retries,
			Error:     "simulated transient failure",
			CreatedAt: createdAt,
			UpdatedAt: createdAt.Add(time.Minute),
		},
	}
}

func TestHealthCheck(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	newJobHandler(nil).ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("health check status = %d, want %d", rec.Code, http.StatusNoContent)
	}
}

func TestSubmitAndGetJobWithRedis(t *testing.T) {
	server := miniredis.RunT(t)
	t.Setenv("REDIS_ADDR", server.Addr())
	store, err := queue.NewRedisQueue("api-jobs")
	if err != nil {
		t.Fatalf("create Redis queue: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})
	handler := newJobHandler(store)

	submit := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"type":"email","payload":"hello"}`))
	submit.Header.Set("Content-Type", "application/json")
	submitResponse := httptest.NewRecorder()
	handler.ServeHTTP(submitResponse, submit)
	if submitResponse.Code != http.StatusAccepted {
		t.Fatalf("submit status = %d, want %d", submitResponse.Code, http.StatusAccepted)
	}

	var submitted struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(submitResponse.Body).Decode(&submitted); err != nil {
		t.Fatalf("decode submit response: %v", err)
	}
	if submitted.ID == "" {
		t.Fatal("submit response has no job ID")
	}

	statusRequest := httptest.NewRequest(http.MethodGet, "/jobs/"+submitted.ID, nil)
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, statusRequest)
	if statusResponse.Code != http.StatusOK {
		t.Fatalf("status endpoint returned %d, want %d: %s", statusResponse.Code, http.StatusOK, statusResponse.Body.String())
	}

	var status jobStatusResponse
	if err := json.NewDecoder(statusResponse.Body).Decode(&status); err != nil {
		t.Fatalf("decode status response: %v", err)
	}
	if status.ID != submitted.ID || status.Type != "email" || status.Status != model.JobStatusQueued || status.Attempts != 0 {
		t.Fatalf("status response = %#v", status)
	}
}

func TestDeadLetterAPIListsReplaysAndCompletesWithRedis(t *testing.T) {
	server := miniredis.RunT(t)
	t.Setenv("REDIS_ADDR", server.Addr())
	store, err := queue.NewRedisQueue("api-dlq-jobs")
	if err != nil {
		t.Fatalf("create Redis queue: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})
	job := model.Job{
		ID:        "job-dlq-1",
		Type:      "flaky",
		Payload:   `{"duration":"0s","failure_probability":1}`,
		CreatedAt: time.Now().UTC(),
	}
	if err := store.Push(context.Background(), job); err != nil {
		t.Fatalf("push job: %v", err)
	}
	delivery, err := store.Pop(context.Background())
	if err != nil {
		t.Fatalf("pop job: %v", err)
	}
	failedJob := delivery.Job
	failedJob.Retries = 2
	if err := store.Fail(context.Background(), *delivery, failedJob, "final failure"); err != nil {
		t.Fatalf("fail job: %v", err)
	}
	handler := newJobHandler(store)

	listResponse := httptest.NewRecorder()
	handler.ServeHTTP(listResponse, httptest.NewRequest(http.MethodGet, "/dlq?limit=1", nil))
	if listResponse.Code != http.StatusOK {
		t.Fatalf("list status = %d, want %d: %s", listResponse.Code, http.StatusOK, listResponse.Body.String())
	}
	var listed deadLetterListResponse
	if err := json.NewDecoder(listResponse.Body).Decode(&listed); err != nil {
		t.Fatalf("decode DLQ list: %v", err)
	}
	if len(listed.Items) != 1 || listed.Items[0].JobID != job.ID || listed.Items[0].Attempts != 2 || listed.Items[0].Error != "final failure" {
		t.Fatalf("listed DLQ entries = %#v", listed.Items)
	}

	replayResponse := httptest.NewRecorder()
	replayPath := "/dlq/" + listed.Items[0].ID + "/replay"
	handler.ServeHTTP(replayResponse, httptest.NewRequest(http.MethodPost, replayPath, nil))
	if replayResponse.Code != http.StatusAccepted {
		t.Fatalf("replay status = %d, want %d: %s", replayResponse.Code, http.StatusAccepted, replayResponse.Body.String())
	}
	stored, err := store.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get replayed job: %v", err)
	}
	if stored.Status != model.JobStatusQueued || stored.Retries != 0 || stored.Error != "" {
		t.Fatalf("replayed job = %#v", stored)
	}

	replayedDelivery, err := store.Pop(context.Background())
	if err != nil {
		t.Fatalf("pop replayed job: %v", err)
	}
	if err := store.Complete(context.Background(), *replayedDelivery); err != nil {
		t.Fatalf("complete replayed job: %v", err)
	}
	stored, err = store.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get completed job: %v", err)
	}
	if stored.Status != model.JobStatusSucceeded {
		t.Fatalf("completed job status = %q, want %q", stored.Status, model.JobStatusSucceeded)
	}
}

func TestServeAPIWaitsForActiveRequests(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queueClosed := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveAPI(ctx, server, listener, time.Second, func() error {
			close(queueClosed)
			return nil
		})
	}()

	requestDone := make(chan error, 1)
	go func() {
		response, err := http.Get("http://" + listener.Addr().String())
		if err == nil {
			_ = response.Body.Close()
		}
		requestDone <- err
	}()
	<-started
	cancel()

	select {
	case <-queueClosed:
		t.Fatal("Redis connection closed before the active request finished")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-requestDone; err != nil {
		t.Fatalf("request failed: %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("graceful shutdown failed: %v", err)
	}
	select {
	case <-queueClosed:
	default:
		t.Fatal("Redis connection was not closed after server shutdown")
	}
}

func TestServeAPIClosesAfterShutdownTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	server := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queueClosed := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveAPI(ctx, server, listener, 20*time.Millisecond, func() error {
			close(queueClosed)
			return nil
		})
	}()

	go func() {
		response, err := http.Get("http://" + listener.Addr().String())
		if err == nil {
			_ = response.Body.Close()
		}
	}()
	<-started
	cancel()

	if err := <-serveDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v, want deadline exceeded", err)
	}
	select {
	case <-queueClosed:
	default:
		t.Fatal("Redis connection was not closed after shutdown timed out")
	}
}

func TestAPIShutdownTimeoutConfiguration(t *testing.T) {
	t.Setenv("API_SHUTDOWN_TIMEOUT", "3s")
	if got, err := apiGracefulShutdownTimeout(); err != nil || got != 3*time.Second {
		t.Fatalf("configured timeout = %s, error = %v", got, err)
	}
	t.Setenv("API_SHUTDOWN_TIMEOUT", "0")
	if _, err := apiGracefulShutdownTimeout(); err == nil {
		t.Fatal("zero shutdown timeout should be rejected")
	}
}
