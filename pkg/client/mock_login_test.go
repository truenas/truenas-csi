package client

import (
	"crypto/hmac"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// mockLogin is what MockTrueNASServer's login methods do.
type mockLogin struct {
	// versions the server lists at /api/versions; MinAPIVersion alone if nil.
	versions []string
	// paths each WebSocket connection was made to, in order.
	paths []string
	// username the API key belongs to, for auth.login_ex.
	username string
	// mechanisms auth.mechanism_choices offers; both API key ones if nil.
	mechanisms []string
	// forgeSCRAM answers a SCRAM login with a server signature the key cannot
	// have produced, as a server impersonating TrueNAS would.
	forgeSCRAM bool
	// busy rejects this many more logins as TrueNAS's rate limit does.
	busy int
	// calls counts the calls to each login method.
	calls map[string]int
}

// mockSCRAMIterations is the fewest iterations the client accepts, to keep tests
// fast.
const mockSCRAMIterations = scramMinIterations

var mockSCRAMSalt = []byte("0123456789abcdef")

// mockSCRAMExchange is a connection's SCRAM exchange so far.
type mockSCRAMExchange struct {
	clientFirstBare string
	serverFirst     string
	nonce           string
}

// SetAPIVersions sets the API versions the server lists.
func (m *MockTrueNASServer) SetAPIVersions(versions ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.login.versions = versions
}

// SetUsername sets the user the API key belongs to.
func (m *MockTrueNASServer) SetUsername(username string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.login.username = username
}

// SetMechanisms sets the login mechanisms the server offers.
func (m *MockTrueNASServer) SetMechanisms(mechanisms ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.login.mechanisms = mechanisms
}

// SetForgeSCRAM makes SCRAM logins end with a forged server signature.
func (m *MockTrueNASServer) SetForgeSCRAM(forge bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.login.forgeSCRAM = forge
}

// SetLoginBusy rate-limits the next n logins.
func (m *MockTrueNASServer) SetLoginBusy(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.login.busy = n
}

// LoginCalls returns how many times a login method was called.
func (m *MockTrueNASServer) LoginCalls(method string) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.login.calls[method]
}

// ConnectionPaths returns the paths the WebSocket connections were made to.
func (m *MockTrueNASServer) ConnectionPaths() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.login.paths)
}

// handleLogin answers the login methods, as TrueNAS does.
func (m *MockTrueNASServer) handleLogin(req request, scram *mockSCRAMExchange) (response, bool) {
	if !strings.HasPrefix(req.Method, "auth.") {
		return response{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.login.calls == nil {
		m.login.calls = map[string]int{}
	}
	m.login.calls[req.Method]++
	resp := response{ID: req.ID, JSONRPC: jsonRPCVersion}
	answer := func(result any) (response, bool) {
		resp.Result, _ = json.Marshal(result)
		return resp, true
	}

	if req.Method != methodAuthMechanismChoices && m.login.busy > 0 {
		m.login.busy--
		resp.Error = &RPCError{Code: -32001, Message: "Method call error", Data: json.RawMessage(`{"error": 16, "errname": "EBUSY", "reason": "[EBUSY] Rate Limit Exceeded"}`)}
		return resp, true
	}

	var params []map[string]string
	raw, _ := json.Marshal(req.Params)
	switch req.Method {
	case methodAuthLoginWithAPIKey:
		if m.authFailure {
			resp.Error = &RPCError{Code: -1, Message: "Authentication failed"}
			return resp, true
		}
		var key []string
		_ = json.Unmarshal(raw, &key)
		return answer(len(key) == 1 && key[0] == m.apiKey)

	case methodAuthMechanismChoices:
		if m.login.mechanisms == nil {
			return answer([]string{loginMechanismAPIKeyPlain, "TOKEN_PLAIN", "PASSWORD_PLAIN", loginMechanismSCRAM})
		}
		return answer(m.login.mechanisms)

	case methodAuthLoginEx:
		if json.Unmarshal(raw, &params) != nil || len(params) != 1 {
			resp.Error = &RPCError{Code: -32602, Message: "Invalid params"}
			return resp, true
		}
		p := params[0]
		switch {
		case m.authFailure:
		case p["mechanism"] == loginMechanismAPIKeyPlain:
			if p["username"] == m.login.username && p["api_key"] == m.apiKey {
				return answer(loginExResponse{ResponseType: loginResponseSuccess})
			}
		case p["mechanism"] == loginMechanismSCRAM && p["scram_type"] == scramClientFirstMessage:
			if result, ok := m.scramServerFirst(p["rfc_str"], scram); ok {
				return answer(result)
			}
		case p["mechanism"] == loginMechanismSCRAM && p["scram_type"] == scramClientFinalMessage:
			if result, ok := m.scramServerFinal(p["rfc_str"], scram); ok {
				return answer(result)
			}
		}
		return answer(loginExResponse{ResponseType: "AUTH_ERR"})
	}
	resp.Error = &RPCError{Code: -32601, Message: "Method not found"}
	return resp, true
}

func (m *MockTrueNASServer) scramServerFirst(clientFirst string, scram *mockSCRAMExchange) (loginExResponse, bool) {
	keyID, _, err := splitAPIKey(m.apiKey)
	bare, found := strings.CutPrefix(clientFirst, scramGS2Header)
	if err != nil || !found {
		return loginExResponse{}, false
	}
	attrs, err := scramAttributes(bare)
	if err != nil || attrs["n"] != fmt.Sprintf("%s:%d", scramSaslName(m.login.username), keyID) || attrs["r"] == "" {
		return loginExResponse{}, false
	}
	clientNonce, err := base64.StdEncoding.DecodeString(attrs["r"])
	if err != nil {
		return loginExResponse{}, false
	}
	scram.clientFirstBare = bare
	// Like TrueNAS's reference implementation: one base64 string of both nonces' bytes.
	scram.nonce = base64.StdEncoding.EncodeToString(append(clientNonce, "server nonce"...))
	scram.serverFirst = fmt.Sprintf("r=%s,s=%s,i=%d", scram.nonce, base64.StdEncoding.EncodeToString(mockSCRAMSalt), mockSCRAMIterations)
	return loginExResponse{ResponseType: loginResponseSCRAM, SCRAMType: scramServerFirstResponse, RFCStr: scram.serverFirst}, true
}

// scramServerFinal checks the client's proof as TrueNAS does, from the stored key
// alone, and signs the exchange with the server key.
func (m *MockTrueNASServer) scramServerFinal(clientFinal string, scram *mockSCRAMExchange) (loginExResponse, bool) {
	_, secret, err := splitAPIKey(m.apiKey)
	if err != nil || scram.serverFirst == "" {
		return loginExResponse{}, false
	}
	withoutProof, encodedProof, found := strings.Cut(clientFinal, ",p=")
	if !found || withoutProof != "c=biws,r="+scram.nonce {
		return loginExResponse{}, false
	}
	proof, err := base64.StdEncoding.DecodeString(encodedProof)
	if err != nil {
		return loginExResponse{}, false
	}
	salted, _ := scramSaltedPassword(secret, mockSCRAMSalt, mockSCRAMIterations)
	storedKey := sha512.Sum512(scramHMAC(salted, "Client Key"))
	authMessage := scram.clientFirstBare + "," + scram.serverFirst + "," + withoutProof
	signature := scramHMAC(storedKey[:], authMessage)
	if len(proof) != len(signature) {
		return loginExResponse{}, false
	}
	for i := range proof {
		proof[i] ^= signature[i]
	}
	if recovered := sha512.Sum512(proof); !hmac.Equal(recovered[:], storedKey[:]) {
		return loginExResponse{}, false
	}

	serverSignature := scramHMAC(scramHMAC(salted, "Server Key"), authMessage)
	if m.login.forgeSCRAM {
		serverSignature[0] ^= 1
	}
	return loginExResponse{
		ResponseType: loginResponseSCRAM,
		SCRAMType:    scramServerFinalResponse,
		RFCStr:       "v=" + base64.StdEncoding.EncodeToString(serverSignature),
	}, true
}
