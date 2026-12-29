package client

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func TestSplitAPIKey(t *testing.T) {
	for key, want := range map[string]struct {
		id     int
		secret string
	}{
		"17-abcdef1234567890xyz": {17, "abcdef1234567890xyz"},
		"17-abc-def":             {17, "abc-def"}, // only the first dash separates
	} {
		id, secret, err := splitAPIKey(key)
		if err != nil || id != want.id || secret != want.secret {
			t.Errorf("splitAPIKey(%q) = %d, %q, %v; want %d, %q", key, id, secret, err, want.id, want.secret)
		}
	}
	for _, key := range []string{"nodash", "notanumber-xyz", "17-", "-xyz"} {
		if _, _, err := splitAPIKey(key); err == nil {
			t.Errorf("splitAPIKey(%q) = nil error, want one", key)
		}
	}
}

// A known-answer exchange computed independently with Python's hashlib and hmac,
// published with TrueNAS's Proxmox plugin.
func TestSCRAM_KnownAnswer(t *testing.T) {
	const (
		serverFirst = "r=QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQg==,s=MDEyMzQ1Njc4OWFiY2RlZg==,i=50000"
		clientFinal = "c=biws,r=QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQg==,p=RajK7VTkIwW2jqC+BVVMmNSiw6h7boEx1SVd1HaFsW1doVh3vP1Yumdaht3Iq7fiv62e/0db/40VmRmpSmmQmw=="
		serverFinal = "v=100k8G7PP/AmrdBCfvOEgpU6vwmMpY3JpeN5eVtJMFi3iOC+qIBrwgfIoiBSTqU+vlwcH/Va3YprRcpwitFuoQ=="
	)
	s, err := newSCRAMClient("testuser", 1, bytes.Repeat([]byte("A"), scramNonceBytes))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := s.clientFirst(), "n,,n=testuser:1,r=QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE="; got != want {
		t.Errorf("clientFirst() = %s, want %s", got, want)
	}

	got, err := s.clientFinal(serverFirst, func(salt []byte, iterations int) ([]byte, error) {
		return scramSaltedPassword("testsecret_for_vector_01", salt, iterations)
	})
	if err != nil {
		t.Fatalf("clientFinal() = %v", err)
	}
	if got != clientFinal {
		t.Errorf("clientFinal() = %s, want %s", got, clientFinal)
	}
	if err := s.verifyServerFinal(serverFinal); err != nil {
		t.Errorf("verifyServerFinal() = %v", err)
	}

	// A server that does not hold the key cannot produce the signature.
	signature, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(serverFinal, "v="))
	signature[10] ^= 1
	if err := s.verifyServerFinal("v=" + base64.StdEncoding.EncodeToString(signature)); !errors.Is(err, ErrSCRAMServerUnverified) {
		t.Errorf("verifyServerFinal() with a wrong signature = %v, want ErrSCRAMServerUnverified", err)
	}
	if err := s.verifyServerFinal("e=invalid-proof"); err == nil || !strings.Contains(err.Error(), "invalid-proof") {
		t.Errorf("verifyServerFinal() of a refusal = %v, want the server's reason", err)
	}
}

func TestSCRAM_RejectsBadServerFirst(t *testing.T) {
	never := func([]byte, int) ([]byte, error) {
		t.Error("derived the salted password for a server-first message that should be refused")
		return make([]byte, 64), nil
	}
	salt := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	s, err := newSCRAMClient("bob", 7, nil)
	if err != nil {
		t.Fatal(err)
	}
	ours := s.nonce + "server"
	for name, serverFirst := range map[string]string{
		"foreign nonce":        "r=c29tZW9uZWVsc2U=,s=" + salt + ",i=50000",
		"nonce not extended":   "r=" + s.nonce + ",s=" + salt + ",i=50000",
		"too few iterations":   "r=" + ours + ",s=" + salt + ",i=49999",
		"too many iterations":  "r=" + ours + ",s=" + salt + ",i=5000001",
		"bad salt":             "r=" + ours + ",s=!!!,i=50000",
		"mandatory extension":  "m=ext,r=" + ours + ",s=" + salt + ",i=50000",
		"malformed attributes": "r" + ours,
	} {
		if _, err := s.clientFinal(serverFirst, never); err == nil {
			t.Errorf("%s: clientFinal(%q) = nil error, want one", name, serverFirst)
		}
	}
}

func TestSCRAMSaslName(t *testing.T) {
	if got := scramSaslName("a=b,c"); got != "a=3Db=2Cc" {
		t.Errorf("scramSaslName() = %s, want a=3Db=2Cc", got)
	}
}

// BenchmarkSCRAMSaltedPassword is the client's share of a SCRAM login: deriving the
// salted password at the iteration count TrueNAS uses by default.
func BenchmarkSCRAMSaltedPassword(b *testing.B) {
	const trueNASIterations = 500000
	salt := []byte("0123456789abcdef")
	for b.Loop() {
		if _, err := scramSaltedPassword("secret", salt, trueNASIterations); err != nil {
			b.Fatal(err)
		}
	}
}
