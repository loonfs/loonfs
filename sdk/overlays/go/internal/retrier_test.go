package internal

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/loonfs/loonfs-sdk-go/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An error response from LoonFS has the error envelope, and it is sent again
// only when it has Retry-After. Any other error response, such as one from a
// proxy or a load balancer, is sent again when its status is 408, 429, 500,
// 502, 503 or 504, with or without a request ID of its own.
func TestRetrierFollowsTheRetryRule(t *testing.T) {
	const (
		loonfsError = `{"code":"server_busy","message":"busy","request_id":"req_test"}`
		otherError  = "upstream unavailable"
	)
	tests := []struct {
		description string
		statusCodes []int
		fromLoonFS  bool
		retryAfter  string
		wantStatus  int
		wantCalls   int32
	}{
		{
			description: "a LoonFS 503 with Retry-After is retried until it succeeds",
			statusCodes: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK},
			fromLoonFS:  true,
			retryAfter:  "1",
			wantStatus:  http.StatusOK,
			wantCalls:   3,
		},
		{
			description: "attempts stop at the cap",
			statusCodes: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK},
			fromLoonFS:  true,
			retryAfter:  "1",
			wantStatus:  http.StatusServiceUnavailable,
			wantCalls:   3,
		},
		{
			description: "a LoonFS 503 without Retry-After is final",
			statusCodes: []int{http.StatusServiceUnavailable, http.StatusOK},
			fromLoonFS:  true,
			wantStatus:  http.StatusServiceUnavailable,
			wantCalls:   1,
		},
		{
			description: "a LoonFS 500 without Retry-After is final",
			statusCodes: []int{http.StatusInternalServerError, http.StatusOK},
			fromLoonFS:  true,
			wantStatus:  http.StatusInternalServerError,
			wantCalls:   1,
		},
		{
			description: "another server's 503 is retried",
			statusCodes: []int{http.StatusServiceUnavailable, http.StatusOK},
			wantStatus:  http.StatusOK,
			wantCalls:   2,
		},
		{
			description: "another server's 429 is retried",
			statusCodes: []int{http.StatusTooManyRequests, http.StatusOK},
			wantStatus:  http.StatusOK,
			wantCalls:   2,
		},
		{
			description: "another server's 501 is final",
			statusCodes: []int{http.StatusNotImplemented, http.StatusOK},
			wantStatus:  http.StatusNotImplemented,
			wantCalls:   1,
		},
		{
			description: "another server's 409 is final",
			statusCodes: []int{http.StatusConflict, http.StatusOK},
			wantStatus:  http.StatusConflict,
			wantCalls:   1,
		},
		{
			description: "a LoonFS 409 with Retry-After is retried",
			statusCodes: []int{http.StatusConflict, http.StatusOK},
			fromLoonFS:  true,
			retryAfter:  "1",
			wantStatus:  http.StatusOK,
			wantCalls:   2,
		},
		{
			description: "another server's 409 with Retry-After is final",
			statusCodes: []int{http.StatusConflict, http.StatusOK},
			retryAfter:  "1",
			wantStatus:  http.StatusConflict,
			wantCalls:   1,
		},
	}

	for _, tc := range tests {
		test := tc
		t.Run(test.description, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				index := int(calls.Add(1)) - 1
				if index >= len(test.statusCodes) {
					index = len(test.statusCodes) - 1
				}
				status := test.statusCodes[index]
				if status != http.StatusOK && test.retryAfter != "" {
					w.Header().Set("Retry-After", test.retryAfter)
				}
				switch {
				case status == http.StatusOK:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					require.NoError(t, json.NewEncoder(w).Encode(&InternalTestResponse{Id: "1"}))
				case test.fromLoonFS:
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("X-Request-Id", "req_test")
					w.WriteHeader(status)
					_, err := w.Write([]byte(loonfsError))
					require.NoError(t, err)
				default:
					w.Header().Set("X-Request-Id", "edge-123")
					w.WriteHeader(status)
					_, err := w.Write([]byte(otherError))
					require.NoError(t, err)
				}
			}))
			defer server.Close()

			caller := NewCaller(&CallerParams{Client: server.Client()})
			var response *InternalTestResponse
			_, err := caller.Call(
				context.Background(),
				&CallParams{
					URL:                server.URL,
					Method:             http.MethodGet,
					Request:            &InternalTestRequest{},
					Response:           &response,
					MaxAttempts:        3,
					ResponseIsOptional: true,
				},
			)

			assert.Equal(t, test.wantCalls, calls.Load())
			if test.wantStatus == http.StatusOK {
				require.NoError(t, err)
				assert.Equal(t, &InternalTestResponse{Id: "1"}, response)
				return
			}
			require.IsType(t, &core.APIError{}, err)
			assert.Equal(t, test.wantStatus, err.(*core.APIError).StatusCode)
			// The retry rule read the body, and the error still has all of it.
			wantBody := otherError
			if test.fromLoonFS {
				wantBody = loonfsError
			}
			assert.ErrorContains(t, err, wantBody)
		})
	}
}

// countedBody counts the reads of a response body.
type countedBody struct {
	io.Reader
	reads int
}

func (b *countedBody) Read(p []byte) (int, error) {
	b.reads++
	return b.Reader.Read(p)
}

func (b *countedBody) Close() error { return nil }

// The rule for a LoonFS error and the rule for another server's error decide
// the same way when a response has both Retry-After and a retried status, or
// neither, so the retrier reads no body for them.
func TestRetrierReadsTheBodyOnlyWhenTheRulesDiffer(t *testing.T) {
	tests := []struct {
		description string
		status      int
		retryAfter  string
		wantRetry   bool
		wantRead    bool
	}{
		{description: "a 503 with Retry-After", status: http.StatusServiceUnavailable, retryAfter: "1", wantRetry: true},
		{description: "a 404 without Retry-After", status: http.StatusNotFound},
		{description: "a 503 without Retry-After", status: http.StatusServiceUnavailable, wantRetry: true, wantRead: true},
		{description: "a 404 with Retry-After", status: http.StatusNotFound, retryAfter: "1", wantRead: true},
	}
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			body := &countedBody{Reader: strings.NewReader("upstream unavailable")}
			response := &http.Response{StatusCode: test.status, Header: http.Header{}, Body: body}
			if test.retryAfter != "" {
				response.Header.Set("Retry-After", test.retryAfter)
			}
			assert.Equal(t, test.wantRetry, NewRetrier().shouldRetry(response))
			assert.Equal(t, test.wantRead, body.reads > 0)
		})
	}
}
