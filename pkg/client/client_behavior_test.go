package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// scriptedServer is a TrueNAS stand-in for the connection behavior tests. Unlike
// MockTrueNASServer it answers each request on its own goroutine, so a slow call
// does not hold up the others, and a hook decides per call how long to wait,
// whether to answer at all, and whether to drop the connection instead.
type scriptedServer struct {
	srv *httptest.Server
	url string

	mu       sync.Mutex
	counts   map[string]int
	connects []time.Time
	conns    map[*websocket.Conn]struct{}
	hook     func(method string, n int) scriptedAction
}

// scriptedAction is what scriptedServer does with a call.
type scriptedAction struct {
	delay  time.Duration // wait this long first
	drop   bool          // then drop the connection instead of answering
	silent bool          // or never answer
}

func newScriptedServer(t testing.TB) *scriptedServer {
	t.Helper()
	s := &scriptedServer{counts: map[string]int{}, conns: map[*websocket.Conn]struct{}{}}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serve))
	s.url = "ws" + strings.TrimPrefix(s.srv.URL, "http")
	t.Cleanup(s.srv.Close)
	return s
}

func (s *scriptedServer) setHook(hook func(method string, n int) scriptedAction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = hook
}

func (s *scriptedServer) count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[method]
}

func (s *scriptedServer) connectTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.connects)
}

// dropAll drops every open connection, as a TrueNAS restart would.
func (s *scriptedServer) dropAll() {
	s.mu.Lock()
	conns := make([]*websocket.Conn, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	s.mu.Unlock()
	for _, conn := range conns {
		conn.CloseNow()
	}
}

func (s *scriptedServer) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == apiVersionsPath {
		_ = json.NewEncoder(w).Encode([]string{MinAPIVersion})
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.connects = append(s.connects, time.Now())
	s.conns[conn] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		conn.CloseNow()
	}()

	ctx := r.Context()
	for {
		var req request
		if err := wsjson.Read(ctx, conn, &req); err != nil {
			return
		}
		s.mu.Lock()
		s.counts[req.Method]++
		n := s.counts[req.Method]
		hook := s.hook
		s.mu.Unlock()

		var result any = "ok"
		var action scriptedAction
		switch req.Method {
		case "auth.login_with_api_key":
			result = true
		case "auth.mechanism_choices":
			result = []string{"API_KEY_PLAIN"}
		case "auth.login_ex":
			result = map[string]any{"response_type": "SUCCESS"}
		default:
			if hook != nil {
				action = hook(req.Method, n)
			}
		}

		go func(id uint64) {
			if action.delay > 0 {
				time.Sleep(action.delay)
			}
			switch {
			case action.drop:
				conn.CloseNow()
			case action.silent:
			default:
				raw, _ := json.Marshal(result)
				_ = wsjson.Write(ctx, conn, response{ID: id, Result: raw, JSONRPC: jsonRPCVersion})
			}
		}(req.ID)
	}
}

// connectScripted connects a client with the given settings to s.
func connectScripted(t testing.TB, s *scriptedServer, cfg Config) *Client {
	t.Helper()
	cfg.URL = s.url
	cfg.APIKey = "1-key"
	if cfg.PingInterval == 0 {
		cfg.PingInterval = time.Hour
	}
	c := New(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect() = %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// A call that runs out of time waiting for one of the client's call slots was
// reported as "not connected", while the connection was fine.
func TestBehavior_SlotTimeoutIsNotReportedAsDisconnected(t *testing.T) {
	s := newScriptedServer(t)
	s.setHook(func(method string, _ int) scriptedAction {
		if method == "slow.call" {
			return scriptedAction{delay: 2 * time.Second}
		}
		return scriptedAction{}
	})
	c := connectScripted(t, s, Config{MaxConcurrentCalls: 1})

	go func() { _ = c.Call(context.Background(), "slow.call", nil, nil) }()
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err := c.Call(ctx, "fast.call", nil, nil)
	if errors.Is(err, ErrNotConnected) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Call() waiting for a call slot = %v, want the deadline, not \"not connected\"", err)
	}
}

// A call that changes something must not be sent again after the connection drops
// before the answer: TrueNAS may already have done it.
func TestBehavior_WritesAreNotResentAfterConnectionLoss(t *testing.T) {
	s := newScriptedServer(t)
	s.setHook(func(method string, n int) scriptedAction {
		return scriptedAction{drop: method == "pool.dataset.create" && n == 1}
	})
	c := connectScripted(t, s, Config{ReconnectMin: 100 * time.Millisecond})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := c.Call(ctx, "pool.dataset.create", []any{map[string]any{"name": "tank/v"}}, nil)
	time.Sleep(500 * time.Millisecond)
	if n := s.count("pool.dataset.create"); n != 1 {
		t.Errorf("pool.dataset.create was sent %d times, want once", n)
	}
	if err == nil {
		t.Error("Call() = nil, want an error saying the outcome is unknown")
	}
}

// A call that only reads is safe to send again, and still is.
func TestBehavior_ReadsAreRetriedAfterConnectionLoss(t *testing.T) {
	s := newScriptedServer(t)
	s.setHook(func(method string, n int) scriptedAction {
		return scriptedAction{drop: method == "pool.dataset.query" && n == 1}
	})
	c := connectScripted(t, s, Config{ReconnectMin: 100 * time.Millisecond})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Call(ctx, "pool.dataset.query", []any{}, nil); err != nil {
		t.Errorf("Call() = %v, want the retried query to succeed", err)
	}
	if n := s.count("pool.dataset.query"); n != 2 {
		t.Errorf("pool.dataset.query was sent %d times, want twice", n)
	}
}

// One ping that a busy TrueNAS answers late dropped a working connection, failing
// every call in flight on it.
func TestBehavior_OneSlowPingDoesNotDropTheConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the ping timeout")
	}
	s := newScriptedServer(t)
	s.setHook(func(method string, n int) scriptedAction {
		if method == methodCorePing && n == 1 {
			return scriptedAction{delay: defaultPingTimeout + time.Second}
		}
		return scriptedAction{}
	})
	c := connectScripted(t, s, Config{PingInterval: 300 * time.Millisecond, ReconnectMin: 100 * time.Millisecond})

	time.Sleep(defaultPingTimeout + 2*time.Second)
	if n := len(s.connectTimes()); n != 1 || c.Reconnects() != 0 {
		t.Errorf("connections = %d, reconnects = %d after one slow ping, want 1 and 0", n, c.Reconnects())
	}
}

// After TrueNAS drops every connection at once, the clients reconnected in
// lockstep. Reports the spread of their reconnects.
func TestBehavior_ReconnectsAreSpreadOut(t *testing.T) {
	const clients = 20
	s := newScriptedServer(t)
	for range clients {
		connectScripted(t, s, Config{ReconnectMin: 500 * time.Millisecond, ReconnectMax: 4 * time.Second})
	}

	dropped := time.Now()
	s.dropAll()
	deadline := time.Now().Add(5 * time.Second)
	for len(s.connectTimes()) < 2*clients && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	reconnects := s.connectTimes()[clients:]
	if len(reconnects) != clients {
		t.Fatalf("%d of %d clients reconnected", len(reconnects), clients)
	}

	first, last := slices.MinFunc(reconnects, time.Time.Compare), slices.MaxFunc(reconnects, time.Time.Compare)
	busiest := 0
	for _, start := range reconnects {
		n := 0
		for _, at := range reconnects {
			if !at.Before(start) && at.Sub(start) < 100*time.Millisecond {
				n++
			}
		}
		busiest = max(busiest, n)
	}
	t.Logf("%d reconnects from %s to %s after the drop: spread %s, at most %d in any 100ms",
		clients, first.Sub(dropped).Round(time.Millisecond), last.Sub(dropped).Round(time.Millisecond),
		last.Sub(first).Round(time.Millisecond), busiest)
	if last.Sub(first) < 100*time.Millisecond {
		t.Errorf("reconnects spread over %s, want them spread out", last.Sub(first).Round(time.Millisecond))
	}
}

// Closing the client left a call in flight waiting for its own deadline.
func TestBehavior_CloseFailsCallsInFlight(t *testing.T) {
	s := newScriptedServer(t)
	s.setHook(func(method string, _ int) scriptedAction {
		return scriptedAction{silent: method == "never.answered"}
	})
	c := connectScripted(t, s, Config{})

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		done <- c.Call(ctx, "never.answered", nil, nil)
	}()
	time.Sleep(200 * time.Millisecond)
	_ = c.Close()

	err := <-done
	took := time.Since(start)
	t.Logf("call in flight returned %s after Close: %v", (took - 200*time.Millisecond).Round(time.Millisecond), err)
	if !errors.Is(err, ErrClosed) || took > 2*time.Second {
		t.Errorf("call in flight returned %v after %s, want ErrClosed at once", err, took.Round(time.Millisecond))
	}
}

func BenchmarkCall(b *testing.B) {
	s := newScriptedServer(b)
	c := connectScripted(b, s, Config{})
	ctx := context.Background()
	b.ResetTimer()
	for b.Loop() {
		if err := c.Call(ctx, "pool.dataset.query", []any{}, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCallParallel(b *testing.B) {
	s := newScriptedServer(b)
	c := connectScripted(b, s, Config{})
	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := c.Call(ctx, "pool.dataset.query", []any{}, nil); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkConnect covers the version check, the dial and the login.
func BenchmarkConnect(b *testing.B) {
	s := newScriptedServer(b)
	ctx := context.Background()
	for b.Loop() {
		c := New(Config{URL: s.url, APIKey: "1-key", PingInterval: time.Hour})
		if err := c.Connect(ctx); err != nil {
			b.Fatal(err)
		}
		_ = c.Close()
	}
}
