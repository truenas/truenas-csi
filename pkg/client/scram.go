package client

import (
	"bytes"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// SCRAM-SHA-512 (RFC 5802) as TrueNAS implements it for API keys. The SCRAM user
// is "<username>:<key id>", which tells TrueNAS which of the user's keys to check,
// and the password is the key without its "<id>-" prefix. The key never crosses
// the wire, and the server proves it holds the key too.
const (
	scramNonceBytes = 32

	// TrueNAS's bounds on the PBKDF2 iteration count a server may ask for. Outside
	// them a server is either misconfigured or trying to make the client do too
	// little or too much work.
	scramMinIterations = 50000
	scramMaxIterations = 5000000

	// scramGS2Header asks for no channel binding.
	scramGS2Header = "n,,"
)

// ErrSCRAMServerUnverified means TrueNAS answered a SCRAM login without proving it
// holds the API key, which a server impersonating it could not do.
var ErrSCRAMServerUnverified = errors.New("truenas: the server failed SCRAM verification")

// splitAPIKey splits a TrueNAS API key, "<id>-<secret>", at its first dash.
func splitAPIKey(key string) (id int, secret string, err error) {
	idPart, secret, found := strings.Cut(key, "-")
	if !found || secret == "" {
		return 0, "", errors.New("the API key is not in the <id>-<key> form TrueNAS issues")
	}
	id, err = strconv.Atoi(idPart)
	if err != nil || id < 0 {
		return 0, "", errors.New("the API key does not start with the numeric ID TrueNAS issues")
	}
	return id, secret, nil
}

// scramClient runs one SCRAM exchange.
type scramClient struct {
	rawNonce        []byte
	nonce           string
	clientFirstBare string
	authMessage     string
	serverKey       []byte
}

// newSCRAMClient starts an exchange for the API key keyID of username, with a
// random nonce, or with nonce if given.
func newSCRAMClient(username string, keyID int, nonce []byte) (*scramClient, error) {
	if nonce == nil {
		nonce = make([]byte, scramNonceBytes)
		if _, err := rand.Read(nonce); err != nil {
			return nil, fmt.Errorf("failed to generate a SCRAM nonce: %w", err)
		}
	}
	s := &scramClient{rawNonce: nonce, nonce: base64.StdEncoding.EncodeToString(nonce)}
	s.clientFirstBare = fmt.Sprintf("n=%s:%d,r=%s", scramSaslName(username), keyID, s.nonce)
	return s, nil
}

// scramSaslName escapes the characters RFC 5802 reserves in a user name.
func scramSaslName(name string) string {
	return strings.NewReplacer("=", "=3D", ",", "=2C").Replace(name)
}

func (s *scramClient) clientFirst() string {
	return scramGS2Header + s.clientFirstBare
}

// clientFinal answers the server's first message with the proof that the client
// holds the key. saltedPassword derives the salted password from the salt and
// iteration count the server sent.
func (s *scramClient) clientFinal(serverFirst string, saltedPassword func(salt []byte, iterations int) ([]byte, error)) (string, error) {
	attrs, err := scramAttributes(serverFirst)
	if err != nil {
		return "", err
	}
	nonce, encodedSalt, iterCount := attrs["r"], attrs["s"], attrs["i"]
	if !s.extendedBy(nonce) {
		return "", errors.New("the SCRAM server nonce does not extend the client's")
	}
	salt, err := base64.StdEncoding.DecodeString(encodedSalt)
	if err != nil || len(salt) == 0 {
		return "", fmt.Errorf("invalid SCRAM salt %q", encodedSalt)
	}
	iterations, err := strconv.Atoi(iterCount)
	if err != nil || iterations < scramMinIterations || iterations > scramMaxIterations {
		return "", fmt.Errorf("SCRAM iteration count %q is outside %d to %d", iterCount, scramMinIterations, scramMaxIterations)
	}

	salted, err := saltedPassword(salt, iterations)
	if err != nil {
		return "", err
	}
	clientKey := scramHMAC(salted, "Client Key")
	storedKey := sha512.Sum512(clientKey)
	withoutProof := "c=" + base64.StdEncoding.EncodeToString([]byte(scramGS2Header)) + ",r=" + nonce
	s.authMessage = s.clientFirstBare + "," + serverFirst + "," + withoutProof
	s.serverKey = scramHMAC(salted, "Server Key")

	proof := scramHMAC(storedKey[:], s.authMessage)
	for i := range proof {
		proof[i] ^= clientKey[i]
	}
	return withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof), nil
}

// extendedBy reports whether the server's nonce extends the client's. RFC 5802
// appends the server's part to the client's nonce as sent; TrueNAS's reference
// implementation sends both parts as one base64 string of their raw bytes.
func (s *scramClient) extendedBy(serverNonce string) bool {
	if len(serverNonce) > len(s.nonce) && strings.HasPrefix(serverNonce, s.nonce) {
		return true
	}
	raw, err := base64.StdEncoding.DecodeString(serverNonce)
	return err == nil && len(raw) > len(s.rawNonce) && bytes.HasPrefix(raw, s.rawNonce)
}

// verifyServerFinal checks that the server's signature proves it holds the key.
func (s *scramClient) verifyServerFinal(serverFinal string) error {
	attrs, err := scramAttributes(serverFinal)
	if err != nil {
		return err
	}
	if reason, failed := attrs["e"]; failed {
		return fmt.Errorf("SCRAM login refused: %s", reason)
	}
	signature, err := base64.StdEncoding.DecodeString(attrs["v"])
	if err != nil || len(signature) == 0 || s.serverKey == nil {
		return fmt.Errorf("%w: no valid server signature", ErrSCRAMServerUnverified)
	}
	if !hmac.Equal(signature, scramHMAC(s.serverKey, s.authMessage)) {
		return fmt.Errorf("%w: wrong server signature", ErrSCRAMServerUnverified)
	}
	return nil
}

// scramSaltedPassword is Hi(password, salt, i) from RFC 5802, with SHA-512.
func scramSaltedPassword(secret string, salt []byte, iterations int) ([]byte, error) {
	return pbkdf2.Key(sha512.New, secret, salt, iterations, sha512.Size)
}

func scramHMAC(key []byte, message string) []byte {
	mac := hmac.New(sha512.New, key)
	mac.Write([]byte(message))
	return mac.Sum(nil)
}

// scramAttributes parses a SCRAM message's comma-separated attribute=value pairs.
// An attribute RFC 5802 marks as a mandatory extension, which this client does not
// support, fails it.
func scramAttributes(message string) (map[string]string, error) {
	attrs := map[string]string{}
	for _, part := range strings.Split(message, ",") {
		key, value, found := strings.Cut(part, "=")
		if !found || len(key) != 1 {
			return nil, fmt.Errorf("malformed SCRAM message %q", message)
		}
		if key == "m" {
			return nil, errors.New("the SCRAM server requires an extension this client does not support")
		}
		attrs[key] = value
	}
	return attrs, nil
}
