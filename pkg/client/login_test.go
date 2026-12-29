package client

import (
	"context"
	"errors"
	"testing"
	"time"
)

const (
	loginTestUser = "csi"
	loginTestKey  = "7-secretpart"
)

// loginMock serves the given API versions, with the API key owned by loginTestUser.
func loginMock(t *testing.T, versions ...string) *MockTrueNASServer {
	t.Helper()
	mock := NewMockTrueNASServer()
	t.Cleanup(mock.Close)
	mock.SetAPIKey(loginTestKey)
	mock.SetUsername(loginTestUser)
	mock.SetAPIVersions(versions...)
	return mock
}

func loginClient(mock *MockTrueNASServer, username, key string) *Client {
	return New(Config{
		URL:          mock.URL,
		APIKey:       key,
		Username:     username,
		CallTimeout:  testTimeout,
		PingInterval: time.Hour,
		ReconnectMin: 20 * time.Millisecond,
	})
}

func connectLogin(t *testing.T, mock *MockTrueNASServer, username, key string) (*Client, error) {
	t.Helper()
	c := loginClient(mock, username, key)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c, c.Connect(ctx)
}

// Existing installs configure no username, and keep working where TrueNAS still
// accepts the API key alone.
func TestLogin_WithoutUsernameUsesTheAPIKeyAlone(t *testing.T) {
	for _, versions := range [][]string{{"v25.10.0"}, {"v25.10.0", "v27.0.0"}} {
		mock := loginMock(t, versions...)
		if _, err := connectLogin(t, mock, "", loginTestKey); err != nil {
			t.Fatalf("%v: Connect() = %v", versions, err)
		}
		if mock.LoginCalls(methodAuthLoginWithAPIKey) != 1 || mock.LoginCalls(methodAuthLoginEx) != 0 {
			t.Errorf("%v: logged in with %d legacy and %d login_ex calls, want 1 legacy", versions,
				mock.LoginCalls(methodAuthLoginWithAPIKey), mock.LoginCalls(methodAuthLoginEx))
		}
	}
}

// API v28 has no login with the API key alone, and waiting will not change that.
func TestLogin_WithoutUsernameFailsAtOnceOnV28(t *testing.T) {
	mock := loginMock(t, "v27.0.0", "v28.0.0")
	start := time.Now()
	_, err := connectLogin(t, mock, "", loginTestKey)
	if !errors.Is(err, ErrUsernameRequired) {
		t.Fatalf("Connect() = %v, want ErrUsernameRequired", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Connect() took %s, want it to fail at once rather than retry", took)
	}
}

func TestLogin_APIKeyPlainBeforeV27(t *testing.T) {
	mock := loginMock(t, "v25.10.0")
	if _, err := connectLogin(t, mock, loginTestUser, loginTestKey); err != nil {
		t.Fatalf("Connect() = %v", err)
	}
	if n := mock.LoginCalls(methodAuthLoginEx); n != 1 {
		t.Errorf("auth.login_ex calls = %d, want 1 with the plain key, as API v25.10 has no SCRAM", n)
	}
}

func TestLogin_SCRAMFromV27(t *testing.T) {
	mock := loginMock(t, "v25.10.0", "v27.0.0")
	c, err := connectLogin(t, mock, loginTestUser, loginTestKey)
	if err != nil {
		t.Fatalf("Connect() = %v", err)
	}
	if n := mock.LoginCalls(methodAuthLoginEx); n != 2 {
		t.Errorf("auth.login_ex calls = %d, want the 2 steps of SCRAM", n)
	}
	if err := c.Ping(testContext(t)); err != nil {
		t.Errorf("Ping() after a SCRAM login = %v", err)
	}
}

// A server may not offer SCRAM, an administrator's choice for instance.
func TestLogin_APIKeyPlainWhenSCRAMIsNotOffered(t *testing.T) {
	mock := loginMock(t, "v27.0.0")
	mock.SetMechanisms(loginMechanismAPIKeyPlain)
	if _, err := connectLogin(t, mock, loginTestUser, loginTestKey); err != nil {
		t.Fatalf("Connect() = %v", err)
	}
	if n := mock.LoginCalls(methodAuthLoginEx); n != 1 {
		t.Errorf("auth.login_ex calls = %d, want 1 with the plain key", n)
	}
}

// SCRAM has TrueNAS prove it holds the key: a server that cannot is not TrueNAS.
func TestLogin_RejectsAServerThatFailsSCRAM(t *testing.T) {
	mock := loginMock(t, "v27.0.0")
	mock.SetForgeSCRAM(true)
	c, err := connectLogin(t, mock, loginTestUser, loginTestKey)
	if !errors.Is(err, ErrSCRAMServerUnverified) {
		t.Fatalf("Connect() = %v, want ErrSCRAMServerUnverified", err)
	}
	if c.Connected() {
		t.Error("the client kept the connection to a server that failed SCRAM")
	}
}

func TestLogin_WrongKeyFailsAtOnce(t *testing.T) {
	for _, versions := range [][]string{{"v25.10.0"}, {"v27.0.0"}} {
		mock := loginMock(t, versions...)
		start := time.Now()
		_, err := connectLogin(t, mock, loginTestUser, "7-wrong")
		if !errors.Is(err, ErrAuthFailed) || time.Since(start) > 2*time.Second {
			t.Errorf("%v: Connect() with a wrong key = %v after %s, want ErrAuthFailed at once",
				versions, err, time.Since(start).Round(time.Millisecond))
		}
	}
}

// TrueNAS rate-limits logins from one address. That passes, unlike a wrong key.
func TestLogin_RateLimitIsRetried(t *testing.T) {
	mock := loginMock(t, "v25.10.0")
	mock.SetLoginBusy(2)
	if _, err := connectLogin(t, mock, "", loginTestKey); err != nil {
		t.Fatalf("Connect() = %v, want the rate-limited login retried", err)
	}
	if n := mock.LoginCalls(methodAuthLoginWithAPIKey); n != 3 {
		t.Errorf("login calls = %d, want 2 refused and 1 accepted", n)
	}
}

// The salted password takes a large part of a second to derive; a reconnect reuses it.
func TestLogin_SCRAMReconnectReusesTheSaltedPassword(t *testing.T) {
	mock := loginMock(t, "v27.0.0")
	c, err := connectLogin(t, mock, loginTestUser, loginTestKey)
	if err != nil {
		t.Fatalf("Connect() = %v", err)
	}
	salted := &c.scramSalted[0]

	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()
	c.handleDisconnect(conn)
	if err := c.waitForConnection(testContext(t)); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if n := mock.LoginCalls(methodAuthLoginEx); n != 4 {
		t.Fatalf("auth.login_ex calls = %d, want 2 SCRAM logins", n)
	}
	if &c.scramSalted[0] != salted {
		t.Error("the reconnect derived the salted password again")
	}
}
