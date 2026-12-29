package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// API methods used to log in
const (
	methodAuthLoginWithAPIKey   = "auth.login_with_api_key"
	methodAuthLoginEx           = "auth.login_ex"
	methodAuthMechanismChoices  = "auth.mechanism_choices"
	loginMechanismAPIKeyPlain   = "API_KEY_PLAIN"
	loginMechanismSCRAM         = "SCRAM"
	loginMechanismLegacyAPIKey  = "login_with_api_key"
	loginResponseSuccess        = "SUCCESS"
	loginResponseSCRAM          = "SCRAM_RESPONSE"
	scramClientFirstMessage     = "CLIENT_FIRST_MESSAGE"
	scramClientFinalMessage     = "CLIENT_FINAL_MESSAGE"
	scramServerFirstResponse    = "SERVER_FIRST_RESPONSE"
	scramServerFinalResponse    = "SERVER_FINAL_RESPONSE"
	truenasErrnoBusy            = 16 // EBUSY: a login rate-limited, or one already under way
	errnameBusy                 = "EBUSY"
	legacyLoginUsernameRequired = "TrueNAS 28 no longer allows a login with the API key alone"
)

// ErrUsernameRequired means the TrueNAS API logs in only with the username that
// owns the API key, and none was configured.
var ErrUsernameRequired = errors.New("truenas: the TrueNAS API requires the username that owns the API key")

// loginExResponse is what auth.login_ex answers.
type loginExResponse struct {
	ResponseType string `json:"response_type"`
	SCRAMType    string `json:"scram_type"`
	RFCStr       string `json:"rfc_str"`
}

// loginRefusals explains the auth.login_ex answers that refuse a login.
var loginRefusals = map[string]string{
	"AUTH_ERR":     "the username or API key is wrong, or the key was revoked",
	"EXPIRED":      "the API key has expired",
	"DENIED":       "the user is not allowed to use the API",
	"OTP_REQUIRED": "the user requires a one-time password, which an API key login cannot give",
	"REDIRECT":     "this TrueNAS is the standby controller",
}

// login authenticates conn with the API key and returns the mechanism it used. It
// uses SCRAM where the connected API version and the server both allow it, else
// the plain API key, both through auth.login_ex, which needs the key's username.
// Without a username it falls back to auth.login_with_api_key, which API v28
// removed. A rate-limited login is a connection error, so it is retried.
func (c *Client) login(ctx context.Context, conn *websocket.Conn, version apiVersion) (string, error) {
	if c.config.Username == "" {
		if version.atLeast(apiV28) {
			return "", fmt.Errorf("%w: TrueNAS API %s has no login with the API key alone", ErrUsernameRequired, version)
		}
		c.usernameWarning.Do(func() {
			c.log.Info("Logging in to TrueNAS with the API key alone; " + legacyLoginUsernameRequired + ", so set the username that owns the key")
		})
		return loginMechanismLegacyAPIKey, loginError(c.loginLegacy(ctx, conn))
	}

	var mechanisms []string
	if err := c.rpcOnConn(ctx, conn, methodAuthMechanismChoices, []any{}, &mechanisms); err != nil {
		return "", loginError(err)
	}
	switch {
	case version.atLeast(apiV27) && slices.Contains(mechanisms, loginMechanismSCRAM):
		return loginMechanismSCRAM, loginError(c.loginSCRAM(ctx, conn))
	case slices.Contains(mechanisms, loginMechanismAPIKeyPlain):
		return loginMechanismAPIKeyPlain, loginError(c.loginAPIKeyPlain(ctx, conn))
	}
	return "", fmt.Errorf("%w: TrueNAS allows no API key login (it offers %v)", ErrAuthFailed, mechanisms)
}

func (c *Client) loginLegacy(ctx context.Context, conn *websocket.Conn) error {
	var ok bool
	if err := c.rpcOnConn(ctx, conn, methodAuthLoginWithAPIKey, []string{c.config.APIKey}, &ok); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: the API key is wrong or was revoked", ErrAuthFailed)
	}
	return nil
}

func (c *Client) loginAPIKeyPlain(ctx context.Context, conn *websocket.Conn) error {
	var resp loginExResponse
	err := c.rpcOnConn(ctx, conn, methodAuthLoginEx, []any{map[string]string{
		"mechanism": loginMechanismAPIKeyPlain,
		"username":  c.config.Username,
		"api_key":   c.config.APIKey,
	}}, &resp)
	if err != nil {
		return err
	}
	if resp.ResponseType != loginResponseSuccess {
		return loginRefused(resp)
	}
	return nil
}

func (c *Client) loginSCRAM(ctx context.Context, conn *websocket.Conn) error {
	keyID, secret, err := splitAPIKey(c.config.APIKey)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrAuthFailed, err)
	}
	s, err := newSCRAMClient(c.config.Username, keyID, nil)
	if err != nil {
		return err
	}

	step := func(scramType, message, wantType string) (string, error) {
		var resp loginExResponse
		err := c.rpcOnConn(ctx, conn, methodAuthLoginEx, []any{map[string]string{
			"mechanism":  loginMechanismSCRAM,
			"scram_type": scramType,
			"rfc_str":    message,
		}}, &resp)
		if err != nil {
			return "", err
		}
		if resp.ResponseType != loginResponseSCRAM || resp.SCRAMType != wantType {
			return "", loginRefused(resp)
		}
		return resp.RFCStr, nil
	}

	serverFirst, err := step(scramClientFirstMessage, s.clientFirst(), scramServerFirstResponse)
	if err != nil {
		return err
	}
	clientFinal, err := s.clientFinal(serverFirst, func(salt []byte, iterations int) ([]byte, error) {
		return c.scramSaltedPassword(secret, salt, iterations)
	})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrAuthFailed, err)
	}
	serverFinal, err := step(scramClientFinalMessage, clientFinal, scramServerFinalResponse)
	if err != nil {
		return err
	}
	return s.verifyServerFinal(serverFinal)
}

// scramSaltedPassword derives the salted password for the API key, once per salt
// and iteration count: the derivation takes a large part of a second by design,
// and every reconnect is answered with the same salt.
func (c *Client) scramSaltedPassword(secret string, salt []byte, iterations int) ([]byte, error) {
	c.scramMu.Lock()
	defer c.scramMu.Unlock()
	if c.scramSalted != nil && c.scramIterations == iterations && bytes.Equal(c.scramSalt, salt) {
		return c.scramSalted, nil
	}
	salted, err := scramSaltedPassword(secret, salt, iterations)
	if err != nil {
		return nil, err
	}
	c.scramSalt, c.scramIterations, c.scramSalted = bytes.Clone(salt), iterations, salted
	return salted, nil
}

// loginRefused turns an auth.login_ex answer that is not a success into an error.
func loginRefused(resp loginExResponse) error {
	if reason, ok := loginRefusals[resp.ResponseType]; ok {
		return fmt.Errorf("%w: %s (%s)", ErrAuthFailed, reason, resp.ResponseType)
	}
	return fmt.Errorf("%w: unexpected login answer %q", ErrAuthFailed, strings.TrimSpace(resp.ResponseType+" "+resp.SCRAMType))
}

// loginError makes a rate-limited login a connection error, so that it is retried
// with backoff rather than taken for a wrong API key. TrueNAS limits each address
// to 20 unauthenticated calls a minute to each login method.
func loginError(err error) error {
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || len(rpcErr.Data) == 0 {
		return err
	}
	var data struct {
		Error   int    `json:"error"`
		Errname string `json:"errname"`
	}
	if json.Unmarshal(rpcErr.Data, &data) == nil && (data.Error == truenasErrnoBusy || data.Errname == errnameBusy) {
		return &ConnectionError{Op: "login", Err: err}
	}
	return err
}

// rpcOnConn makes one call on a connection that has no read loop yet, during login.
func (c *Client) rpcOnConn(ctx context.Context, conn *websocket.Conn, method string, params, result any) error {
	req := request{ID: c.nextID.Add(1), Method: method, Params: params, JSONRPC: jsonRPCVersion}
	if err := wsjson.Write(ctx, conn, req); err != nil {
		return &ConnectionError{Op: "write", Err: err}
	}
	for {
		var resp response
		if err := wsjson.Read(ctx, conn, &resp); err != nil {
			return &ConnectionError{Op: "read", Err: err}
		}
		if resp.ID != req.ID {
			continue // not the answer, an event for instance
		}
		if resp.Error != nil {
			return resp.Error
		}
		if result != nil && len(resp.Result) > 0 {
			if err := json.Unmarshal(resp.Result, result); err != nil {
				return fmt.Errorf("unmarshal %s result: %w", method, err)
			}
		}
		return nil
	}
}
