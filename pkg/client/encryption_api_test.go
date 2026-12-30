package client

import (
	"encoding/json"
	"errors"
	"testing"
)

// From API v27 on, TrueNAS has no encryption algorithm option and rejects one, and
// takes PBKDF2 iterations from 1,300,000 up: the default algorithm is left out,
// another one and too few iterations are refused before anything is created.
// Earlier APIs get the options as they are.
func TestCreateDataset_EncryptionOptionsForTheAPI(t *testing.T) {
	passphrase := "a passphrase"
	tests := []struct {
		name, version string
		opts          EncryptionOptions
		wantErr       bool
		wantAlgorithm any
		wantIters     any
	}{
		{"27 default algorithm", "v27.0.0", EncryptionOptions{Algorithm: EncryptionAlgorithmAES256GCM, GenerateKey: true}, false, nil, nil},
		{"27 other algorithm", "v27.0.0", EncryptionOptions{Algorithm: "AES-128-CCM", GenerateKey: true}, true, nil, nil},
		{"27 too few iterations", "v27.0.0", EncryptionOptions{Passphrase: &passphrase, Pbkdf2iters: 350000}, true, nil, nil},
		{"27 enough iterations", "v27.0.0", EncryptionOptions{Passphrase: &passphrase, Pbkdf2iters: encryptionPBKDF2ItersMinV27}, false, nil, float64(encryptionPBKDF2ItersMinV27)},
		{"25.10 as they are", "v25.10.0", EncryptionOptions{Algorithm: "AES-128-CCM", GenerateKey: true, Pbkdf2iters: 350000}, false, "AES-128-CCM", float64(350000)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := loginMock(t, tt.version)
			sent := make(chan map[string]any, 1)
			mock.SetResponseFunc(func(method string, params json.RawMessage) MockResponse {
				if method != methodDatasetCreate {
					return MockResponse{Result: nil}
				}
				var args []map[string]any
				_ = json.Unmarshal(params, &args)
				sent <- args[0]
				return MockResponse{Result: map[string]any{"name": "tank/pvc-x"}}
			})
			c, err := connectLogin(t, mock, loginTestUser, loginTestKey)
			if err != nil {
				t.Fatalf("connect: %v", err)
			}

			opts := tt.opts
			_, err = c.CreateDataset(testContext(t), &DatasetCreateOptions{Name: "tank/pvc-x", EncryptionOptions: &opts})
			if tt.wantErr {
				if !errors.Is(err, ErrUnsupportedEncryption) {
					t.Fatalf("CreateDataset() = %v, want ErrUnsupportedEncryption", err)
				}
				if len(sent) != 0 {
					t.Error("dataset created despite the refusal")
				}
				return
			}
			if err != nil {
				t.Fatalf("CreateDataset() = %v", err)
			}
			enc, _ := (<-sent)["encryption_options"].(map[string]any)
			if enc["algorithm"] != tt.wantAlgorithm || enc["pbkdf2iters"] != tt.wantIters {
				t.Errorf("sent algorithm %v, pbkdf2iters %v, want %v, %v", enc["algorithm"], enc["pbkdf2iters"], tt.wantAlgorithm, tt.wantIters)
			}
			if opts.Algorithm != tt.opts.Algorithm {
				t.Error("CreateDataset changed the caller's options")
			}
		})
	}
}
