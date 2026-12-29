package client

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// MinAPIVersion is the oldest TrueNAS API the driver supports.
const MinAPIVersion = "v25.10.0"

const (
	apiPathPrefix   = "/api/"
	apiVersionsPath = "/api/versions"
)

// errNoAPIVersions is a server that does not list its API versions, which TrueNAS
// does from 25.04 on.
var errNoAPIVersions = errors.New("TrueNAS does not list its API versions")

// resolveAPIURL rewrites rawURL's path to /api/<version>, preserving scheme, host,
// and port. Any existing path (e.g. /api/current) is replaced so operators only
// need to supply the host.
func resolveAPIURL(rawURL, version string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("invalid TrueNAS URL %q: %w", rawURL, err)
	}
	if u.Host == "" {
		return "", fmt.Errorf("invalid TrueNAS URL %q: missing scheme/host (expected e.g. wss://host)", rawURL)
	}
	u.Path = apiPathPrefix + version
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

// fetchSupportedAPIVersions issues GET <http(s)>://<host>/api/versions and returns
// the API versions the server supports (e.g. ["v25.04.0","v25.10.0"]).
func fetchSupportedAPIVersions(ctx context.Context, rawURL string, tlsConfig *tls.Config, proxy func(*http.Request) (*url.URL, error)) ([]string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid TrueNAS URL %q: %w", rawURL, err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("invalid TrueNAS URL %q: missing host", rawURL)
	}

	// The JSON-RPC endpoint uses ws/wss; the versions endpoint is plain HTTP(S)
	// on the same host. Map the scheme accordingly.
	scheme := "https"
	if u.Scheme == "ws" || u.Scheme == "http" {
		scheme = "http"
	}
	versionsURL := (&url.URL{Scheme: scheme, Host: u.Host, Path: apiVersionsPath}).String()

	reqCtx, cancel := context.WithTimeout(ctx, defaultDialTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, versionsURL, nil)
	if err != nil {
		return nil, err
	}

	httpClient := &http.Client{
		Transport: &http.Transport{
			Proxy:               proxy,
			TLSClientConfig:     tlsConfig,
			TLSHandshakeTimeout: defaultTLSHandshakeTimeout,
		},
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: GET %s returned HTTP %d", errNoAPIVersions, versionsURL, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s returned HTTP %d", versionsURL, resp.StatusCode)
	}

	var versions []string
	if err := json.NewDecoder(resp.Body).Decode(&versions); err != nil {
		return nil, fmt.Errorf("decoding %s response: %w", apiVersionsPath, err)
	}
	return versions, nil
}

// apiVersion is a TrueNAS API version, vMAJOR.MINOR.PATCH, as /api/versions lists
// them.
type apiVersion struct {
	major, minor, patch int
}

// The API versions whose changes the client handles.
var (
	apiV25_10 = apiVersion{25, 10, 0}
	apiV27    = apiVersion{27, 0, 0}
	apiV28    = apiVersion{28, 0, 0}
)

// apiFamilies are the TrueNAS API versions the client is built for, oldest first,
// by family: the major and minor version. The API changes from one family to the
// next, so the client speaks the newest family here that a server serves, never a
// newer one it does not know.
var apiFamilies = []apiVersion{apiV25_10, apiV27, apiV28}

func parseAPIVersion(s string) (apiVersion, bool) {
	parts := strings.Split(strings.TrimPrefix(s, "v"), ".")
	if len(parts) != 3 || !strings.HasPrefix(s, "v") {
		return apiVersion{}, false
	}
	var n [3]int
	for i, part := range parts {
		v, err := strconv.Atoi(part)
		if err != nil || v < 0 {
			return apiVersion{}, false
		}
		n[i] = v
	}
	return apiVersion{n[0], n[1], n[2]}, true
}

func (v apiVersion) String() string {
	return fmt.Sprintf("v%d.%d.%d", v.major, v.minor, v.patch)
}

func (v apiVersion) compare(o apiVersion) int {
	return cmp.Or(cmp.Compare(v.major, o.major), cmp.Compare(v.minor, o.minor), cmp.Compare(v.patch, o.patch))
}

func (v apiVersion) atLeast(o apiVersion) bool {
	return v.compare(o) >= 0
}

// selectAPIVersion picks the API version to connect with from those a server
// advertises: the newest it serves in the newest family the client knows. For a
// server the client knows, that is the server's own version, so no call goes
// through TrueNAS's adapter for an older version, which has failed calls on some
// 25.10 builds. For a newer server it is the newest API the client was built for.
func selectAPIVersion(advertised []string) (apiVersion, error) {
	var versions []apiVersion
	for _, s := range advertised {
		if v, ok := parseAPIVersion(s); ok {
			versions = append(versions, v)
		}
	}

	for _, family := range slices.Backward(apiFamilies) {
		var best apiVersion
		found := false
		for _, v := range versions {
			if v.major == family.major && v.minor == family.minor && v.atLeast(family) && (!found || v.compare(best) > 0) {
				best, found = v, true
			}
		}
		if found {
			return best, nil
		}
	}

	if newest := slices.MaxFunc(append(versions, apiVersion{}), apiVersion.compare); newest.compare(apiFamilies[0]) < 0 {
		return apiVersion{}, fmt.Errorf("%w: TrueNAS serves API %v and the driver needs %s or later; upgrade TrueNAS",
			ErrUnsupportedAPIVersion, advertised, MinAPIVersion)
	}
	return apiVersion{}, fmt.Errorf("%w: TrueNAS serves API %v, none of which this driver knows; upgrade the CSI driver",
		ErrUnsupportedAPIVersion, advertised)
}

// resolveAPIVersion asks the server which API versions it serves and returns the
// one to connect with and its WebSocket URL. It asks on every connect, so the
// client follows a TrueNAS upgrade. Not reaching the server is a connection error,
// which the client retries; a server without a version the client supports is not.
func (c *Client) resolveAPIVersion(ctx context.Context) (apiVersion, string, error) {
	advertised, err := fetchSupportedAPIVersions(ctx, c.config.URL, c.config.TLSConfig, c.config.Proxy)
	if errors.Is(err, errNoAPIVersions) {
		return apiVersion{}, "", fmt.Errorf("%w: %w; upgrade TrueNAS to %s or later", ErrUnsupportedAPIVersion, err, MinAPIVersion)
	}
	if err != nil {
		return apiVersion{}, "", &ConnectionError{Op: "versions", Err: err}
	}
	version, err := selectAPIVersion(advertised)
	if err != nil {
		return apiVersion{}, "", err
	}
	endpoint, err := resolveAPIURL(c.config.URL, version.String())
	if err != nil {
		return apiVersion{}, "", err
	}
	return version, endpoint, nil
}

// connectedAPIVersion returns the API version of the current or last connection,
// or the zero version before the first.
func (c *Client) connectedAPIVersion() apiVersion {
	if v := c.apiVersion.Load(); v != nil {
		return *v
	}
	return apiVersion{}
}
