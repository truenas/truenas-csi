package driver

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"
)

const ipv6TestPortal = "[fd97:abcd::1000]:3260"

// A portal derived from an IPv6 TrueNAS URL keeps the address in brackets; joined
// with ":" it would read as a longer address with no port.
func TestPortalFromURL(t *testing.T) {
	tests := []struct{ url, want string }{
		{"wss://10.0.0.1", "10.0.0.1:3260"},
		{"wss://10.0.0.1:8443/api/current", "10.0.0.1:3260"},
		{"wss://truenas.example.com", "truenas.example.com:3260"},
		{"wss://[fd97:abcd::1000]", ipv6TestPortal},
		{"wss://[fd97:abcd::1000]:8443/api/current", ipv6TestPortal},
		{"", ""},
	}
	for _, tt := range tests {
		if got := portalFromURL(tt.url, iscsiDefaultPort); got != tt.want {
			t.Errorf("portalFromURL(%q) = %q, want %q", tt.url, got, tt.want)
		}
	}
}

// Staging on an IPv6 portal logs in to it and finds the LUN's disk from the
// session, parsing no portal.
func TestStage_IPv6Portal(t *testing.T) {
	useTempConnectorDir(t)
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
	f.install(t)
	fakeStagedSession(t)

	h := &ISCSIHandler{log: logr.Discard()}
	result, err := h.Stage(context.Background(), &StageRequest{
		VolumeID:    "tank/pvc-abc",
		StagingPath: filepath.Join(t.TempDir(), "staging"),
		PublishContext: map[string]string{
			PublishContextTargetPortal: ipv6TestPortal,
			PublishContextTargetIQN:    connectTestIQN,
			PublishContextLUN:          "0",
		},
		IsBlockVolume: true,
	})
	if err != nil {
		t.Fatalf("Stage() on an IPv6 portal = %v", err)
	}
	if want := filepath.Join(iscsiDevDir, stageTestDisk); result.DevicePath != want {
		t.Errorf("device = %s, want %s", result.DevicePath, want)
	}
	if login := indexOf(f.calls(t), "-p "+ipv6TestPortal+" -l"); login < 0 {
		t.Errorf("no login to %s; calls:\n%s", ipv6TestPortal, strings.Join(f.calls(t), "\n"))
	}
}

// Logout names the portal with its port, as the login did: iscsiadm reads a portal
// without a port as port 3260, not as any port. An IPv6 address keeps its brackets.
func TestLogoutISCSITarget_UsesThePortalsPort(t *testing.T) {
	tests := []struct{ portal, want string }{
		{"10.0.0.1:3261", "10.0.0.1:3261"},
		{"10.0.0.1", "10.0.0.1:3260"},
		{"[fd97:abcd::1000]:3261", "[fd97:abcd::1000]:3261"},
		{ipv6TestPortal, ipv6TestPortal},
	}
	for _, tt := range tests {
		f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
		f.install(t)
		if err := logoutISCSITarget(connectTestIQN, []string{tt.portal}); err != nil {
			t.Fatalf("logoutISCSITarget(%s) = %v", tt.portal, err)
		}
		if indexOf(f.calls(t), "-m node -T "+connectTestIQN+" -p "+tt.want+" -u") < 0 {
			t.Errorf("portal %s: no logout from %s; calls:\n%s", tt.portal, tt.want, strings.Join(f.calls(t), "\n"))
		}
	}
}

// portalMatchingISCSIAdm installs a stand-in iscsiadm with a session to iqn through
// portal 10.0.0.1:3261, which logs out only when asked for that portal: like
// iscsiadm, it reads 10.0.0.1 as port 3260 and finds no session there. Deleting the
// node record fails while the session is up.
func portalMatchingISCSIAdm(t *testing.T, iqn string) (sessionFile string) {
	t.Helper()
	dir := t.TempDir()
	sessionFile = filepath.Join(dir, "session")
	script := `#!/bin/sh
case "$*" in
  "-m node -T ` + iqn + ` -p 10.0.0.1:3261 -u") rm -f "` + sessionFile + `" ;;
  *" -u") echo 'iscsiadm: No matching sessions found' >&2; exit 21 ;;
  *"-o delete")
    if [ -f "` + sessionFile + `" ]; then
      echo 'iscsiadm: Could not execute operation on all records: session exists' >&2; exit 15
    fi ;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(dir, "iscsiadm"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sessionFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return sessionFile
}

// Unstaging a volume on a portal port other than 3260 logs out of its session,
// whether the portal comes from the connector file or, with no file, from the
// session itself. Logging out of port 3260 instead found no session, and deleting
// the node record then failed on every retry, so the volume was never released.
func TestCleanupISCSISession_LogsOutOnThePortalsPort(t *testing.T) {
	t.Run("connector file", func(t *testing.T) {
		dir := useTempConnectorDir(t)
		session := portalMatchingISCSIAdm(t, connectTestIQN)
		connector := `{"volume_name":"pvc-abc","target_iqn":"` + connectTestIQN + `","target_portal":["10.0.0.1:3261"]}`
		if err := os.WriteFile(filepath.Join(dir, sanitizeISCSIVolumeID("tank/pvc-abc")+".connector"), []byte(connector), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := (&ISCSIHandler{log: logr.Discard()}).cleanupISCSISession("tank/pvc-abc"); err != nil {
			t.Fatalf("cleanupISCSISession() = %v", err)
		}
		if _, err := os.Stat(session); err == nil {
			t.Error("still logged in after cleanupISCSISession reported success")
		}
	})
	t.Run("found by name", func(t *testing.T) {
		useTempConnectorDir(t)
		session := portalMatchingISCSIAdm(t, unstageTargetIQN)
		fakeISCSISysfs(t, map[string]fakeISCSISession{"1": {targetIQN: unstageTargetIQN, portals: [][2]string{{"10.0.0.1", "3261"}}}})
		if err := (&ISCSIHandler{log: logr.Discard()}).cleanupISCSISession(unstageVolumeID); err != nil {
			t.Fatalf("cleanupISCSISession() = %v", err)
		}
		if _, err := os.Stat(session); err == nil {
			t.Error("still logged in after cleanupISCSISession reported success")
		}
	})
}
