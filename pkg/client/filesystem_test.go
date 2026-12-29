package client

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// chownMock answers filesystem.chown with job 7, and core.get_jobs with states in
// turn, repeating the last.
func chownMock(t *testing.T, states ...map[string]any) (*MockTrueNASServer, *atomic.Int32) {
	t.Helper()
	mock := NewMockTrueNASServer()
	t.Cleanup(mock.Close)
	var polls atomic.Int32
	mock.SetResponseFunc(func(method string, params json.RawMessage) MockResponse {
		switch method {
		case methodFilesystemChown:
			return MockResponse{Result: 7}
		case methodCoreGetJobs:
			n := int(polls.Add(1))
			state := states[min(n, len(states))-1]
			return MockResponse{Result: []map[string]any{state}}
		}
		return MockResponse{Result: nil}
	})
	return mock, &polls
}

// filesystem.chown returns as soon as its job starts, so Chown has to wait for the
// job to know the owner changed.
func TestChown_WaitsForTheJob(t *testing.T) {
	mock, polls := chownMock(t,
		map[string]any{"id": 7, "state": "RUNNING"},
		map[string]any{"id": 7, "state": "SUCCESS"},
	)
	client := connectTestClient(t, mock)

	assertNoError(t, client.Chown(testContext(t), "/mnt/tank/vol", "apps", "apps"))
	assertEqual(t, int(polls.Load()), 2)

	requests := mock.GetRequestsByMethod(methodFilesystemChown)
	assertLen(t, requests, 1)
	var params []map[string]any
	assertNoError(t, json.Unmarshal(requests[0].Params, &params))
	assertLen(t, params, 1)
	// Only the volume root: no options, so no recursion.
	want := map[string]any{"path": "/mnt/tank/vol", "user": "apps", "group": "apps"}
	if len(params[0]) != len(want) {
		t.Fatalf("chown params = %v, want %v", params[0], want)
	}
	for k, v := range want {
		if params[0][k] != v {
			t.Errorf("chown params = %v, want %v", params[0], want)
		}
	}
}

func TestChown_JobFails(t *testing.T) {
	mock, _ := chownMock(t, map[string]any{
		"id": 7, "state": "FAILED", "error": "[EINVAL] filesystem.chown.user: nobody-here: user does not exist",
	})
	client := connectTestClient(t, mock)

	err := client.Chown(testContext(t), "/mnt/tank/vol", "nobody-here", "apps")
	if err == nil || !strings.Contains(err.Error(), "user does not exist") {
		t.Fatalf("Chown() = %v, want the job's reason", err)
	}
}

func TestChown_StopsWaitingWhenTheContextEnds(t *testing.T) {
	mock, _ := chownMock(t, map[string]any{"id": 7, "state": "RUNNING"})
	client := connectTestClient(t, mock)

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	if err := client.Chown(ctx, "/mnt/tank/vol", "apps", "apps"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Chown() = %v, want the context's deadline", err)
	}
}
