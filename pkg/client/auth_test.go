package client

import (
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newLoginExTestClient(mock *MockTrueNASServer, username, apiKey string) *Client {
	return New(Config{
		URL:          mock.URL,
		APIKey:       apiKey,
		Username:     username,
		CallTimeout:  testTimeout,
		PingInterval: testTimeout,
	})
}

func TestConnect_LoginEx(t *testing.T) {
	mock := NewMockTrueNASServer()
	defer mock.Close()

	client := newLoginExTestClient(mock, "csi-user", "test-api-key")
	defer client.Close()

	assertNoError(t, client.Connect(testContext(t)))
	assertTrue(t, client.Connected())

	auth := mock.AuthRequests()
	assertEqual(t, len(auth), 1)
	assertEqual(t, auth[0].Method, "auth.login_ex")

	var params []map[string]any
	assertNoError(t, json.Unmarshal(auth[0].Params, &params))
	assertEqual(t, len(params), 1)
	assertEqual(t, params[0]["mechanism"], "API_KEY_PLAIN")
	assertEqual(t, params[0]["username"], "csi-user")
	assertEqual(t, params[0]["api_key"], "test-api-key")
	options, ok := params[0]["login_options"].(map[string]any)
	assertTrue(t, ok)
	assertEqual(t, options["user_info"], false)
}

func TestConnect_LoginExRejected(t *testing.T) {
	tests := []struct {
		name, username, apiKey string
	}{
		{"wrong API key", "csi-user", "wrong-key"},
		{"wrong username", "someone-else", "test-api-key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := NewMockTrueNASServer()
			defer mock.Close()

			client := newLoginExTestClient(mock, tt.username, tt.apiKey)
			defer client.Close()

			err := client.Connect(testContext(t))
			assertTrue(t, errors.Is(err, ErrAuthFailed))
			assertTrue(t, strings.Contains(err.Error(), "AUTH_ERR"))
			assertTrue(t, !client.Connected())
		})
	}
}

func TestConnect_LoginExResponseTypes(t *testing.T) {
	tests := []struct {
		responseType string
		wantInError  string
	}{
		{"DENIED", "DENIED"},
		{"EXPIRED", "API key expired"},
		{"OTP_REQUIRED", "one-time password required"},
		{"REDIRECT", "redirected"},
		{"SOMETHING_NEW", `unexpected response type "SOMETHING_NEW"`},
	}
	for _, tt := range tests {
		t.Run(tt.responseType, func(t *testing.T) {
			mock := NewMockTrueNASServer()
			defer mock.Close()
			mock.SetLoginExResponseType(tt.responseType)

			client := newLoginExTestClient(mock, "csi-user", "test-api-key")
			defer client.Close()

			err := client.Connect(testContext(t))
			assertTrue(t, errors.Is(err, ErrAuthFailed))
			assertTrue(t, strings.Contains(err.Error(), tt.wantInError))
		})
	}
}

func TestConnect_LoginExRPCError(t *testing.T) {
	mock := NewMockTrueNASServer()
	defer mock.Close()
	mock.SetAuthFailure(true)

	client := newLoginExTestClient(mock, "csi-user", "test-api-key")
	defer client.Close()

	err := client.Connect(testContext(t))
	var rpcErr *RPCError
	assertTrue(t, errors.As(err, &rpcErr))
}

func TestConnect_WithoutUsernameUsesLegacyLogin(t *testing.T) {
	mock := NewMockTrueNASServer()
	defer mock.Close()

	connectTestClient(t, mock)

	auth := mock.AuthRequests()
	assertEqual(t, len(auth), 1)
	assertEqual(t, auth[0].Method, "auth.login_with_api_key")
}

// After an expired session, the reconnect must log in with auth.login_ex again.
func TestCall_ReconnectUsesLoginEx(t *testing.T) {
	mock := NewMockTrueNASServer()
	defer mock.Close()

	var calls atomic.Int32
	mock.SetResponseFunc(func(method string, _ json.RawMessage) MockResponse {
		if method != "pool.dataset.query" {
			return MockResponse{Result: nil}
		}
		if calls.Add(1) == 1 {
			return MockResponse{Error: notAuthenticatedError()}
		}
		return MockResponse{Result: []string{"tank"}}
	})

	client := New(Config{
		URL:          mock.URL,
		APIKey:       "test-api-key",
		Username:     "csi-user",
		CallTimeout:  testTimeout,
		PingInterval: 1 * time.Hour,
		ReconnectMin: 10 * time.Millisecond,
		ReconnectMax: 50 * time.Millisecond,
	})
	defer client.Close()
	assertNoError(t, client.Connect(testContext(t)))

	var result []string
	assertNoError(t, client.Call(testContext(t), "pool.dataset.query", []any{}, &result))

	auth := mock.AuthRequests()
	assertTrue(t, len(auth) >= 2)
	for _, req := range auth {
		assertEqual(t, req.Method, "auth.login_ex")
	}
}
