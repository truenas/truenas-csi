package client

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/go-logr/logr"
	"golang.org/x/sync/semaphore"
)

// Default configuration values
const (
	defaultCallTimeout           = 30 * time.Second
	defaultPingInterval          = 30 * time.Second
	defaultPingTimeout           = 10 * time.Second
	defaultDialTimeout           = 30 * time.Second
	defaultTLSHandshakeTimeout   = 10 * time.Second
	defaultReconnectMin          = 1 * time.Second
	defaultReconnectMax          = 60 * time.Second
	defaultReconnectFactor       = 2.0
	defaultReconnectPollInterval = 100 * time.Millisecond
	defaultMaxConcurrentCalls    = 4
	jsonRPCVersion               = "2.0"

	// WebSocket read limit - TrueNAS can return large JSON responses for list operations
	// Default is 32KB which is too small for datasets/snapshots with many entries
	defaultReadLimit = 16 * 1024 * 1024 // 16 MB

	// TrueNAS RPC error codes
	rpcErrCodeNotFound       = -6 // ENOENT - resource not found
	rpcErrCodeConnectionLost = -1 // Internal error for connection loss

	// TrueNAS reports method call errors with a generic JSON-RPC code and carries the
	// real errno in the error's data, so an expired session is identified by these
	// rather than by the RPC code.
	truenasErrnoNotAuthenticated = 207 // middlewared ErrnoMixin.ENOTAUTHENTICATED
	errnameNotAuthenticated      = "ENOTAUTHENTICATED"

	// API methods called directly by the client
	methodCorePing            = "core.ping"
	methodAuthLoginEx         = "auth.login_ex"
	methodAuthLoginWithAPIKey = "auth.login_with_api_key" // deprecated since TrueNAS 26

	// auth.login_ex mechanism and response types
	authMechanismAPIKeyPlain = "API_KEY_PLAIN"
	authRespSuccess          = "SUCCESS"
	authRespAuthErr          = "AUTH_ERR"
	authRespDenied           = "DENIED"
	authRespExpired          = "EXPIRED"
	authRespOTPRequired      = "OTP_REQUIRED"
	authRespRedirect         = "REDIRECT"

	// Logging verbosity levels (for logr.Logger.V())
	// V(0) - Always logged (critical errors, startup/shutdown)
	// V(1) - General operational info (connection events, reconnection)
	// V(2) - Detailed diagnostics (ping success, dropped responses)
	logLevelInfo  = 1
	logLevelDebug = 2
)

// Sentinel errors
var (
	ErrNotConnected          = errors.New("truenas: not connected")
	ErrAuthFailed            = errors.New("truenas: authentication failed")
	ErrClosed                = errors.New("truenas: client closed")
	ErrNotFound              = errors.New("truenas: resource not found")
	ErrUnsupportedAPIVersion = errors.New("truenas: required API version not supported by server")
)

// Config holds configuration for the TrueNAS client.
type Config struct {
	URL                string
	APIKey             string
	Username           string // API key owner; if set, log in with auth.login_ex
	TLSConfig          *tls.Config
	InsecureSkipVerify bool
	CallTimeout        time.Duration
	PingInterval       time.Duration
	ReconnectMin       time.Duration
	ReconnectMax       time.Duration
	ReconnectFactor    float64
	// MaxReconnectAttempts limits reconnection attempts. 0 means unlimited.
	MaxReconnectAttempts int
	// MaxConcurrentCalls limits the number of concurrent WebSocket API calls.
	// This prevents overwhelming TrueNAS when many operations happen simultaneously.
	// 0 means use the default (4).
	MaxConcurrentCalls int
	// Logger is an optional structured logger. If not provided, logging is disabled.
	Logger logr.Logger
	// CallObserver is notified after every API call completes. Optional.
	CallObserver CallObserver
	// Proxy picks the HTTP proxy for connections to TrueNAS, as http.Transport's
	// Proxy does. Nil means the standard HTTP_PROXY, HTTPS_PROXY and NO_PROXY
	// environment variables.
	Proxy func(*http.Request) (*url.URL, error)
}

// CallObserver reports a finished API call: the JSON-RPC method, how long the
// call took including any reconnect and retry, and whether it failed. It keeps
// instrumentation out of this package, which knows nothing about metrics.
type CallObserver func(method string, duration time.Duration, err error)

// ConnectionError wraps connection-related errors.
type ConnectionError struct {
	Op  string // "dial", "read", "write"
	Err error
}

func (e *ConnectionError) Error() string {
	return fmt.Sprintf("truenas: %s: %v", e.Op, e.Err)
}

func (e *ConnectionError) Unwrap() error {
	return e.Err
}

// IsConnectionError reports whether err is a connection-related error.
func IsConnectionError(err error) bool {
	var connErr *ConnectionError
	return errors.As(err, &connErr)
}

// RPCError represents a JSON-RPC error from TrueNAS.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	if len(e.Data) > 0 {
		return fmt.Sprintf("truenas: rpc error %d: %s (data: %s)", e.Code, e.Message, e.Data)
	}
	return fmt.Sprintf("truenas: rpc error %d: %s", e.Code, e.Message)
}

// IsNotFoundError checks if an error indicates a resource was not found.
// TrueNAS returns validation errors for get_instance when resource doesn't exist.
func IsNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNotFound) {
		return true
	}
	var rpcErr *RPCError
	if errors.As(err, &rpcErr) {
		// TrueNAS returns ENOENT or validation errors for not found
		if rpcErr.Code == rpcErrCodeNotFound {
			return true
		}
		// Check for validation error messages indicating not found
		msg := strings.ToLower(rpcErr.Message)
		if strings.Contains(msg, "not found") ||
			strings.Contains(msg, "does not exist") ||
			strings.Contains(msg, "no such") {
			return true
		}
		// Also check the Data field - TrueNAS often puts error details there
		if len(rpcErr.Data) > 0 {
			data := strings.ToLower(string(rpcErr.Data))
			if strings.Contains(data, "not found") ||
				strings.Contains(data, "does not exist") ||
				strings.Contains(data, "instancenotfound") ||
				strings.Contains(data, "enoent") {
				return true
			}
		}
	}
	return false
}

// IsNotAuthenticatedError reports whether err indicates the TrueNAS session is no
// longer authenticated. The appliance can expire a session while the WebSocket stays
// open, in which case every call fails this way until the client re-authenticates.
func IsNotAuthenticatedError(err error) bool {
	if err == nil {
		return false
	}
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		return false
	}

	// TrueNAS nests the errno and its name in the error's data.
	if len(rpcErr.Data) > 0 {
		var data struct {
			Error   int    `json:"error"`
			Errname string `json:"errname"`
		}
		if err := json.Unmarshal(rpcErr.Data, &data); err == nil {
			if data.Error == truenasErrnoNotAuthenticated || data.Errname == errnameNotAuthenticated {
				return true
			}
		}
	}

	// Fall back to the message for API shapes that do not populate data.
	return strings.Contains(strings.ToUpper(rpcErr.Message), errnameNotAuthenticated)
}

// request represents a JSON-RPC request.
type request struct {
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
	JSONRPC string `json:"jsonrpc"`
}

// response represents a JSON-RPC response.
type response struct {
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
	JSONRPC string          `json:"jsonrpc"`
}

// Client is a TrueNAS WebSocket API client with automatic reconnection.
type Client struct {
	config Config
	log    logr.Logger

	// Connection state (protected by connMu)
	connMu   sync.RWMutex
	conn     *websocket.Conn
	connDone chan struct{} // closed when current connection should stop

	// Request tracking
	nextID  atomic.Uint64
	pending sync.Map // map[uint64]chan response

	// Client lifecycle
	done   chan struct{} // closed on Close()
	closed atomic.Bool

	// Reconnection guard
	reconnecting atomic.Bool

	// reconnects counts successful reconnections, for the driver's metrics.
	reconnects atomic.Uint64

	// legacyAuthWarned makes the deprecated login warning appear once, not on
	// every reconnect.
	legacyAuthWarned atomic.Bool

	// apiVersionPinned ensures the API version is resolved/verified only once.
	apiVersionPinned atomic.Bool

	// supportedVersions is the list /api/versions advertised at preflight, e.g.
	// ["v25.10.0","v27.0.0"]. Nil when the preflight fetch failed.
	supportedVersions []string

	// Concurrency limiter for WebSocket calls
	callSem *semaphore.Weighted
}

// New creates a new TrueNAS client with the given configuration.
func New(cfg Config) *Client {
	// Apply defaults for zero values
	if cfg.CallTimeout == 0 {
		cfg.CallTimeout = defaultCallTimeout
	}
	if cfg.PingInterval == 0 {
		cfg.PingInterval = defaultPingInterval
	}
	if cfg.ReconnectMin == 0 {
		cfg.ReconnectMin = defaultReconnectMin
	}
	if cfg.ReconnectMax == 0 {
		cfg.ReconnectMax = defaultReconnectMax
	}
	if cfg.ReconnectFactor == 0 {
		cfg.ReconnectFactor = defaultReconnectFactor
	}
	if cfg.TLSConfig == nil && cfg.InsecureSkipVerify {
		cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true}
	}
	if cfg.Proxy == nil {
		cfg.Proxy = http.ProxyFromEnvironment
	}

	if cfg.MaxConcurrentCalls == 0 {
		cfg.MaxConcurrentCalls = defaultMaxConcurrentCalls
	}

	// Use discard logger if none provided
	log := cfg.Logger
	if log.GetSink() == nil {
		log = logr.Discard()
	}

	return &Client{
		config:  cfg,
		log:     log,
		done:    make(chan struct{}),
		callSem: semaphore.NewWeighted(int64(cfg.MaxConcurrentCalls)),
	}
}

// Connect establishes the initial connection to TrueNAS.
// If the initial dial fails, it starts the reconnection loop and waits for
// a successful connection. This prevents CrashLoopBackOff when TrueNAS is
// temporarily unavailable (e.g., during a reboot).
// The context controls how long to wait; use context.Background() for unlimited retry.
// It is safe to call multiple times; subsequent calls return nil if already connected.
func (c *Client) Connect(ctx context.Context) error {
	if c.Connected() {
		return nil
	}

	// Resolve and verify the pinned API version once, before the initial dial.
	// A genuinely unsupported version fails fast (not a transient error); a failed
	// preflight falls through to the pinned version so reconnect logic can retry.
	if c.apiVersionPinned.CompareAndSwap(false, true) {
		if err := c.verifyAndPinAPIVersion(ctx); err != nil {
			c.apiVersionPinned.Store(false)
			return err
		}
	}

	err := c.dial(ctx)
	if err == nil {
		return nil
	}

	// A certificate that fails verification fails the same way on every retry, so
	// the first connection gives up at once instead of waiting forever. Once
	// connected, reconnects keep retrying, so a running driver never exits over it.
	if IsCertificateError(err) {
		return fmt.Errorf("%w: %w", ErrCertificateVerification, err)
	}

	// Only retry on transient connection errors (e.g., TrueNAS unreachable during reboot).
	// Authentication failures and other errors are returned immediately.
	if !IsConnectionError(err) {
		return err
	}

	// Connection error — start reconnection loop and wait
	c.log.V(logLevelInfo).Info("Initial connection failed, starting reconnection", "error", err)
	if c.reconnecting.CompareAndSwap(false, true) {
		go c.reconnectLoop()
	}
	return c.waitForConnection(ctx)
}

// dial establishes a WebSocket connection to TrueNAS and authenticates.
func (c *Client) dial(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClosed
	}

	// Add timeout if context has no deadline
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultDialTimeout)
		defer cancel()
	}

	c.log.Info("Connecting to TrueNAS", "url", c.config.URL, "proxy", c.proxyFor(c.config.URL), "timeout", defaultDialTimeout)

	conn, _, err := websocket.Dial(ctx, c.config.URL, &websocket.DialOptions{
		HTTPClient: &http.Client{
			Transport: &http.Transport{
				Proxy:               c.config.Proxy,
				TLSClientConfig:     c.config.TLSConfig,
				TLSHandshakeTimeout: defaultTLSHandshakeTimeout,
			},
		},
	})
	if err != nil {
		c.log.Error(err, "Failed to connect to TrueNAS")
		return &ConnectionError{Op: "dial", Err: err}
	}

	// Set read limit for large JSON responses (dataset/snapshot lists can be large)
	conn.SetReadLimit(defaultReadLimit)

	c.log.V(logLevelInfo).Info("WebSocket connected, authenticating")

	// Authenticate before storing connection (direct read/write, no readLoop yet)
	authCtx, authCancel := context.WithTimeout(ctx, c.config.CallTimeout)
	defer authCancel()

	if err = c.authenticate(authCtx, conn); err != nil {
		conn.Close(websocket.StatusNormalClosure, "")
		return err
	}

	connDone := make(chan struct{})

	c.connMu.Lock()
	c.conn = conn
	c.connDone = connDone
	c.connMu.Unlock()

	go c.readLoop(conn, connDone)
	go c.pingLoop(conn, connDone)

	c.log.Info("Connected to TrueNAS")
	return nil
}

// authenticate logs in on a freshly dialed connection, before readLoop starts.
// It uses auth.login_ex when a username is configured and the deprecated
// auth.login_with_api_key otherwise.
func (c *Client) authenticate(ctx context.Context, conn *websocket.Conn) error {
	if c.config.Username == "" {
		if c.legacyAuthWarned.CompareAndSwap(false, true) {
			c.log.Info("Logging in with auth.login_with_api_key, which is deprecated since TrueNAS 26; set TRUENAS_USERNAME to the API key owner to use auth.login_ex")
		}
		var ok bool
		if err := c.authCall(ctx, conn, methodAuthLoginWithAPIKey, []string{c.config.APIKey}, &ok); err != nil {
			return err
		}
		if !ok {
			c.log.Error(nil, "TrueNAS authentication rejected")
			return ErrAuthFailed
		}
		return nil
	}

	params := []any{map[string]any{
		"mechanism":     authMechanismAPIKeyPlain,
		"username":      c.config.Username,
		"api_key":       c.config.APIKey,
		"login_options": map[string]any{"user_info": false},
	}}
	var result struct {
		ResponseType string `json:"response_type"`
	}
	if err := c.authCall(ctx, conn, methodAuthLoginEx, params, &result); err != nil {
		return err
	}
	switch result.ResponseType {
	case authRespSuccess:
		return nil
	case authRespAuthErr, authRespDenied:
		c.log.Error(nil, "TrueNAS authentication rejected", "responseType", result.ResponseType, "username", c.config.Username)
		return fmt.Errorf("%w: %s", ErrAuthFailed, result.ResponseType)
	case authRespExpired:
		c.log.Error(nil, "TrueNAS API key has expired", "username", c.config.Username)
		return fmt.Errorf("%w: API key expired", ErrAuthFailed)
	case authRespOTPRequired:
		c.log.Error(nil, "TrueNAS requires a one-time password for this login, which the driver cannot provide", "username", c.config.Username)
		return fmt.Errorf("%w: one-time password required", ErrAuthFailed)
	case authRespRedirect:
		c.log.Error(nil, "TrueNAS redirected the login to another controller; point the driver at the active controller", "url", c.config.URL)
		return fmt.Errorf("%w: login redirected to another controller", ErrAuthFailed)
	default:
		c.log.Error(nil, "Unexpected TrueNAS authentication response", "responseType", result.ResponseType)
		return fmt.Errorf("%w: unexpected response type %q", ErrAuthFailed, result.ResponseType)
	}
}

// authCall sends one authentication request and decodes its result. It reads
// and writes the connection directly, as no readLoop is running yet.
func (c *Client) authCall(ctx context.Context, conn *websocket.Conn, method string, params, result any) error {
	req := request{
		ID:      c.nextID.Add(1),
		Method:  method,
		Params:  params,
		JSONRPC: jsonRPCVersion,
	}
	if err := wsjson.Write(ctx, conn, req); err != nil {
		c.log.Error(err, "TrueNAS auth write error")
		return &ConnectionError{Op: "write", Err: err}
	}

	var resp response
	if err := wsjson.Read(ctx, conn, &resp); err != nil {
		c.log.Error(err, "TrueNAS auth read error")
		return &ConnectionError{Op: "read", Err: err}
	}
	if resp.Error != nil {
		c.log.Error(nil, "TrueNAS authentication error", "method", method, "error", resp.Error)
		return resp.Error
	}
	if err := json.Unmarshal(resp.Result, result); err != nil {
		c.log.Error(err, "Malformed TrueNAS authentication response", "method", method)
		return fmt.Errorf("%w: malformed %s response", ErrAuthFailed, method)
	}
	return nil
}

// readLoop reads responses from the WebSocket and dispatches to waiting callers.
func (c *Client) readLoop(conn *websocket.Conn, done chan struct{}) {
	defer func() {
		if r := recover(); r != nil {
			c.log.V(logLevelInfo).Info("Recovered from panic in readLoop", "panic", r)
		}
	}()

	for {
		select {
		case <-done:
			return
		default:
		}

		var resp response
		if err := wsjson.Read(context.Background(), conn, &resp); err != nil {
			select {
			case <-done:
				return // Clean shutdown
			default:
				c.log.V(logLevelInfo).Info("TrueNAS read error - connection lost", "error", err)
				c.handleDisconnect(conn)
				return
			}
		}

		if ch, ok := c.pending.LoadAndDelete(resp.ID); ok {
			select {
			case ch.(chan response) <- resp:
			default:
				c.log.V(logLevelDebug).Info("Dropped response for request, no receiver", "requestId", resp.ID)
			}
		}
	}
}

// pingLoop sends periodic pings to keep the connection alive.
func (c *Client) pingLoop(conn *websocket.Conn, done chan struct{}) {
	defer func() {
		if r := recover(); r != nil {
			c.log.V(logLevelInfo).Info("Recovered from panic in pingLoop", "panic", r)
		}
	}()

	ticker := time.NewTicker(c.config.PingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			// Ping with an API call rather than a WebSocket protocol ping: a protocol
			// ping keeps the socket alive but never exercises the session, so an
			// expired session would go unnoticed until a user request failed. This
			// both keeps the session active and detects an expired one.
			pingCtx, cancel := context.WithTimeout(context.Background(), defaultPingTimeout)
			err := c.callOn(pingCtx, conn, methodCorePing, nil, nil)
			cancel()

			if err == nil {
				c.log.V(logLevelDebug).Info("TrueNAS ping successful")
				continue
			}

			select {
			case <-done:
				return
			default:
			}

			if IsNotAuthenticatedError(err) {
				c.log.Info("TrueNAS session is no longer authenticated, reconnecting to re-authenticate")
			} else {
				c.log.V(logLevelInfo).Info("TrueNAS ping failed - connection lost", "error", err)
			}
			c.handleDisconnect(conn)
			return
		}
	}
}

// handleDisconnect closes the connection and initiates reconnection.
func (c *Client) handleDisconnect(conn *websocket.Conn) {
	c.connMu.Lock()
	// Check if this is still the active connection
	if c.conn != conn {
		c.connMu.Unlock()
		return
	}

	// Signal connection goroutines to stop
	if c.connDone != nil {
		close(c.connDone)
		c.connDone = nil
	}
	c.conn = nil
	c.connMu.Unlock()

	conn.Close(websocket.StatusNormalClosure, "")

	// Fail pending requests
	c.pending.Range(func(key, value any) bool {
		select {
		case value.(chan response) <- response{Error: &RPCError{Code: rpcErrCodeConnectionLost, Message: "connection lost"}}:
		default:
		}
		c.pending.Delete(key)
		return true
	})

	c.log.Info("Disconnected from TrueNAS")

	// Start reconnection if not already reconnecting and not closed
	if !c.closed.Load() && c.reconnecting.CompareAndSwap(false, true) {
		go c.reconnectLoop()
	}
}

// reconnectLoop attempts to reconnect with exponential backoff.
func (c *Client) reconnectLoop() {
	defer func() {
		if r := recover(); r != nil {
			c.log.V(logLevelInfo).Info("Recovered from panic in reconnectLoop", "panic", r)
		}
		c.reconnecting.Store(false)
	}()

	delay := c.config.ReconnectMin
	attempt := 0
	maxAttempts := c.config.MaxReconnectAttempts

	for {
		select {
		case <-c.done:
			return
		case <-time.After(delay):
		}

		if c.closed.Load() || c.Connected() {
			return
		}

		attempt++

		// Check max attempts (0 means unlimited)
		if maxAttempts > 0 && attempt > maxAttempts {
			c.log.Error(nil, "TrueNAS reconnection failed, giving up", "attempts", maxAttempts)
			return
		}

		if maxAttempts > 0 {
			c.log.V(logLevelInfo).Info("TrueNAS reconnect attempt", "attempt", attempt, "maxAttempts", maxAttempts)
		} else {
			c.log.V(logLevelInfo).Info("TrueNAS reconnect attempt", "attempt", attempt)
		}

		dialCtx, cancel := context.WithTimeout(context.Background(), defaultDialTimeout)
		err := c.dial(dialCtx)
		cancel()

		if err == nil {
			c.reconnects.Add(1)
			c.log.Info("Reconnected to TrueNAS", "attempts", attempt)
			return
		}

		c.log.V(logLevelInfo).Info("TrueNAS reconnect failed", "error", err)

		// Exponential backoff
		delay = time.Duration(float64(delay) * c.config.ReconnectFactor)
		delay = min(delay, c.config.ReconnectMax)
	}
}

// proxyFor returns the proxy a connection to rawURL goes through, with any
// credentials in it redacted, or "direct" when it goes through none.
func (c *Client) proxyFor(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	// The WebSocket handshake is an HTTP request, proxied by its HTTP scheme.
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	}
	proxy, err := c.config.Proxy(&http.Request{URL: u})
	if err != nil || proxy == nil {
		return "direct"
	}
	return proxy.Redacted()
}

// Connected reports whether the client has an active connection.
func (c *Client) Connected() bool {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	return c.conn != nil
}

// Reconnects reports how many times the client has reconnected successfully. The
// reconnect loop also runs when the very first dial fails, so a driver that started
// while TrueNAS was unreachable counts that recovery too.
func (c *Client) Reconnects() uint64 {
	return c.reconnects.Load()
}

// Closed reports whether the client has been permanently closed.
func (c *Client) Closed() bool {
	return c.closed.Load()
}

// Call invokes a JSON-RPC method and reports the outcome to the configured
// observer. The observation covers the whole logical call, including time spent
// waiting for a reconnect, which is what makes a slow call slow.
func (c *Client) Call(ctx context.Context, method string, params, result any) error {
	start := time.Now()
	err := c.call(ctx, method, params, result)
	if c.config.CallObserver != nil {
		c.config.CallObserver(method, time.Since(start), err)
	}
	return err
}

// call invokes a JSON-RPC method with automatic retry on connection loss.
// Concurrent calls are limited by MaxConcurrentCalls to prevent overwhelming TrueNAS.
// If the connection drops during a call, it waits for reconnection and retries.
// The caller's context deadline bounds the total time including retries.
func (c *Client) call(ctx context.Context, method string, params, result any) error {
	if err := c.callSem.Acquire(ctx, 1); err != nil {
		return ErrNotConnected
	}
	defer c.callSem.Release(1)

	reauthenticated := false

	for {
		c.connMu.RLock()
		conn := c.conn
		c.connMu.RUnlock()

		if conn == nil {
			if err := c.waitForConnection(ctx); err != nil {
				return err
			}
			continue
		}

		err := c.callOn(ctx, conn, method, params, result)
		if err == nil {
			return nil
		}

		// Retry on transient connection errors
		if c.isRetryableError(err) {
			c.log.V(logLevelInfo).Info("Retrying after connection loss", "method", method)
			if waitErr := c.waitForConnection(ctx); waitErr != nil {
				return err // Return original error if we can't reconnect in time
			}
			continue
		}

		// The appliance can expire the session while the socket stays healthy, which
		// leaves every subsequent call failing. Dropping the connection makes the
		// reconnect loop dial again, and dial re-authenticates. Retry only once so a
		// genuinely rejected API key surfaces instead of looping.
		if !reauthenticated && IsNotAuthenticatedError(err) {
			reauthenticated = true
			c.log.Info("TrueNAS session is no longer authenticated, reconnecting", "method", method)
			c.handleDisconnect(conn)
			if waitErr := c.waitForConnection(ctx); waitErr != nil {
				return err // Return original error if we can't re-authenticate in time
			}
			continue
		}

		return err
	}
}

// waitForConnection blocks until the client has an active connection,
// the context is cancelled, or the client is closed.
func (c *Client) waitForConnection(ctx context.Context) error {
	// Fast path: already connected
	if c.Connected() {
		return nil
	}

	ticker := time.NewTicker(defaultReconnectPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ErrNotConnected
		case <-c.done:
			return ErrClosed
		case <-ticker.C:
			if c.Connected() {
				return nil
			}
		}
	}
}

// isRetryableError returns true for transient connection errors that should be retried.
// It only considers an error retryable if the connection is actually down,
// distinguishing real disconnects from TrueNAS RPC errors that happen to use code -1.
func (c *Client) isRetryableError(err error) bool {
	if !c.Connected() {
		if IsConnectionError(err) {
			return true
		}
		var rpcErr *RPCError
		if errors.As(err, &rpcErr) && rpcErr.Code == rpcErrCodeConnectionLost {
			return true
		}
	}
	return false
}

// callOn sends a JSON-RPC request and waits for the response.
func (c *Client) callOn(ctx context.Context, conn *websocket.Conn, method string, params, result any) error {
	// Apply default timeout if context has no deadline
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.config.CallTimeout)
		defer cancel()
	}

	id := c.nextID.Add(1)
	req := request{
		ID:      id,
		Method:  method,
		Params:  params,
		JSONRPC: jsonRPCVersion,
	}

	respCh := make(chan response, 1)
	c.pending.Store(id, respCh)
	defer c.pending.Delete(id)

	if err := wsjson.Write(ctx, conn, req); err != nil {
		return &ConnectionError{Op: "write", Err: err}
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case resp := <-respCh:
		if resp.Error != nil {
			return resp.Error
		}
		if result != nil && len(resp.Result) > 0 {
			if err := json.Unmarshal(resp.Result, result); err != nil {
				return fmt.Errorf("unmarshal result: %w", err)
			}
		}
		return nil
	}
}

// Close closes the client permanently.
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil // Already closed
	}

	c.log.V(logLevelInfo).Info("Closing TrueNAS client")

	close(c.done)

	c.connMu.Lock()
	conn := c.conn
	if c.connDone != nil {
		close(c.connDone)
	}
	c.conn = nil
	c.connMu.Unlock()

	if conn != nil {
		return conn.Close(websocket.StatusNormalClosure, "")
	}
	return nil
}

// Ping checks if the server is responsive by calling core.ping.
func (c *Client) Ping(ctx context.Context) error {
	return c.Call(ctx, methodCorePing, nil, nil)
}
