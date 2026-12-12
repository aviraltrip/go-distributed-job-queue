package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aviraltrip/go-distributed-job-queue/pkg/model"
)

type testJobQueue struct {
	job     model.Job
	pushErr error
	pushed  bool
}

func (q *testJobQueue) Push(_ context.Context, job model.Job) error {
	q.job = job
	q.pushed = true
	return q.pushErr
}

func TestJobHandler(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		body       string
		pushErr    error
		wantStatus int
		wantPush   bool
	}{
		{
			name:       "queues a valid job",
			method:     http.MethodPost,
			body:       `{"type":"email","payload":"hello world"}`,
			wantStatus: http.StatusOK,
			wantPush:   true,
		},
		{
			name:       "rejects other methods",
			method:     http.MethodGet,
			body:       `{}`,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "rejects malformed JSON",
			method:     http.MethodPost,
			body:       `{"type":`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "reports enqueue failures",
			method:     http.MethodPost,
			body:       `{"type":"email","payload":"hello world"}`,
			pushErr:    errors.New("redis unavailable"),
			wantStatus: http.StatusInternalServerError,
			wantPush:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &testJobQueue{pushErr: tt.pushErr}
			req := httptest.NewRequest(tt.method, "/jobs", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()

			newJobHandler(q).ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if q.pushed != tt.wantPush {
				t.Fatalf("job pushed = %t, want %t", q.pushed, tt.wantPush)
			}
			if !tt.wantPush || tt.pushErr != nil {
				return
			}
			if q.job.Type != "email" || q.job.Payload != "hello world" {
				t.Fatalf("queued job = %#v", q.job)
			}

			var response struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			}
			if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.ID != q.job.ID || response.Status != "queued" {
				t.Fatalf("response = %#v", response)
			}
		})
	}
}
