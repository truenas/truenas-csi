package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestResolveAPIURL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		version string
		want    string
		wantErr bool
	}{
		{"replaces current", "wss://10.0.0.1/api/current", "v25.10.0", "wss://10.0.0.1/api/v25.10.0", false},
		{"replaces older version", "wss://host/api/v25.04.0", "v25.10.0", "wss://host/api/v25.10.0", false},
		{"appends to bare host", "wss://host", "v25.10.0", "wss://host/api/v25.10.0", false},
		{"preserves port", "wss://host:8443/api/current", "v25.10.0", "wss://host:8443/api/v25.10.0", false},
		{"drops query/fragment", "wss://host/api/current?x=1#y", "v25.10.0", "wss://host/api/v25.10.0", false},
		{"missing host", "/api/current", "v25.10.0", "", true},
		{"empty", "", "v25.10.0", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveAPIURL(tt.raw, tt.version)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %q", tt.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("resolveAPIURL(%q) = %q, want %q", tt.raw, got, tt.want)
			}
		})
	}
}

// newVersionsServer returns an httptest server that serves the given versions
// list at /api/versions, plus the ws:// URL pointing at it.
func newVersionsServer(t *testing.T, versions []string, status int) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != apiVersionsPath {
			http.NotFound(w, r)
			return
		}
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(versions)
	}))
	t.Cleanup(srv.Close)
	// srv.URL is http://127.0.0.1:port; convert to ws:// so the client maps it back to http.
	wsURL := "ws://" + strings.TrimPrefix(srv.URL, "http://")
	return srv, wsURL
}

func TestFetchSupportedAPIVersions(t *testing.T) {
	want := []string{"v25.04.0", "v25.04.1", "v25.04.2", "v25.10.0"}
	_, wsURL := newVersionsServer(t, want, http.StatusOK)

	got, err := fetchSupportedAPIVersions(context.Background(), wsURL, nil, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestFetchSupportedAPIVersions_HTTPError(t *testing.T) {
	_, wsURL := newVersionsServer(t, nil, http.StatusInternalServerError)
	if _, err := fetchSupportedAPIVersions(context.Background(), wsURL, nil, nil); err == nil {
		t.Fatal("expected error on HTTP 500")
	}
}

func TestFetchSupportedAPIVersions_NotFound(t *testing.T) {
	_, wsURL := newVersionsServer(t, nil, http.StatusNotFound)
	if _, err := fetchSupportedAPIVersions(context.Background(), wsURL, nil, nil); !errors.Is(err, errNoAPIVersions) {
		t.Fatalf("got %v, want errNoAPIVersions on HTTP 404", err)
	}
}

func TestParseAPIVersion(t *testing.T) {
	if v, ok := parseAPIVersion("v25.10.3"); !ok || v != (apiVersion{25, 10, 3}) || v.String() != "v25.10.3" {
		t.Errorf("parseAPIVersion(v25.10.3) = %v, %v", v, ok)
	}
	for _, bad := range []string{"25.10.0", "v25.10", "v25.10.x", "current", "", "v1.2.3.4", "v-1.0.0"} {
		if _, ok := parseAPIVersion(bad); ok {
			t.Errorf("parseAPIVersion(%q) succeeded, want it refused", bad)
		}
	}
}

func TestSelectAPIVersion(t *testing.T) {
	truenas27 := []string{"v25.04.0", "v25.04.1", "v25.04.2", "v25.10.0", "v25.10.1", "v25.10.2", "v25.10.3", "v25.10.4", "v25.10.5", "v27.0.0"}
	for name, tc := range map[string]struct {
		advertised []string
		want       string
	}{
		"25.10.0":                          {[]string{"v25.04.0", "v25.10.0"}, "v25.10.0"},
		"a later 25.10 speaks its own API": {[]string{"v25.04.0", "v25.10.0", "v25.10.1", "v25.10.2"}, "v25.10.2"},
		"27":                               {truenas27, "v27.0.0"},
		"28":                               {append(truenas27, "v28.0.0", "v28.0.3"), "v28.0.3"},
		"an unknown family between":        {[]string{"v25.10.0", "v25.10.5", "v26.0.0"}, "v25.10.5"},
		"newer than the client":            {append(truenas27, "v28.0.0", "v29.0.0"), "v28.0.0"},
		"newer patches of an older family": {[]string{"v27.0.0", "v27.1.0"}, "v27.0.0"},
		"unparsable entries are ignored":   {[]string{"current", "v25.10.0", "vNext"}, "v25.10.0"},
	} {
		got, err := selectAPIVersion(tc.advertised)
		if err != nil || got.String() != tc.want {
			t.Errorf("%s: selectAPIVersion(%v) = %v, %v; want %s", name, tc.advertised, got, err, tc.want)
		}
	}

	for name, tc := range map[string]struct {
		advertised []string
		hint       string
	}{
		"too old":   {[]string{"v25.04.0", "v25.04.2"}, "upgrade TrueNAS"},
		"none":      {nil, "upgrade TrueNAS"},
		"too new":   {[]string{"v29.0.0", "v30.0.0"}, "upgrade the CSI driver"},
		"unknown 1": {[]string{"v26.0.0"}, "upgrade the CSI driver"},
	} {
		_, err := selectAPIVersion(tc.advertised)
		if !errors.Is(err, ErrUnsupportedAPIVersion) || !strings.Contains(err.Error(), tc.hint) {
			t.Errorf("%s: selectAPIVersion(%v) = %v, want ErrUnsupportedAPIVersion saying %q", name, tc.advertised, err, tc.hint)
		}
	}
}

func TestResolveAPIVersion(t *testing.T) {
	t.Run("picks the endpoint", func(t *testing.T) {
		_, wsURL := newVersionsServer(t, []string{"v25.10.0", "v27.0.0"}, http.StatusOK)
		c := New(Config{URL: wsURL + "/api/current"})
		version, endpoint, err := c.resolveAPIVersion(context.Background())
		if err != nil || version != apiV27 || !strings.HasSuffix(endpoint, "/api/v27.0.0") {
			t.Fatalf("resolveAPIVersion() = %v, %q, %v; want v27.0.0 at /api/v27.0.0", version, endpoint, err)
		}
	})

	t.Run("an unreachable server is retried", func(t *testing.T) {
		srv, wsURL := newVersionsServer(t, nil, http.StatusOK)
		srv.Close()
		_, _, err := New(Config{URL: wsURL}).resolveAPIVersion(context.Background())
		if !IsConnectionError(err) {
			t.Fatalf("resolveAPIVersion() = %v, want a connection error, which the client retries", err)
		}
	})

	t.Run("a server too old to list its versions fails at once", func(t *testing.T) {
		_, wsURL := newVersionsServer(t, nil, http.StatusNotFound)
		_, _, err := New(Config{URL: wsURL}).resolveAPIVersion(context.Background())
		if !errors.Is(err, ErrUnsupportedAPIVersion) || IsConnectionError(err) {
			t.Fatalf("resolveAPIVersion() = %v, want ErrUnsupportedAPIVersion, not retried", err)
		}
	})
}

// The client connects to the versioned endpoint it picked, not /api/current.
func TestConnect_UsesTheSelectedEndpoint(t *testing.T) {
	mock := NewMockTrueNASServer()
	defer mock.Close()
	mock.SetAPIVersions("v25.04.0", "v25.10.0", "v25.10.2")
	c := connectTestClient(t, mock)

	if paths := mock.ConnectionPaths(); len(paths) != 1 || paths[0] != "/api/v25.10.2" {
		t.Errorf("connected to %v, want /api/v25.10.2", paths)
	}
	if v := c.connectedAPIVersion(); v != (apiVersion{25, 10, 2}) {
		t.Errorf("connectedAPIVersion() = %v, want v25.10.2", v)
	}
}
