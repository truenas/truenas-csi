package driver

import (
	"context"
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

// iscsiadm reads a bare IPv6 address as a whole address with no port, so logout
// passes the portal's host without brackets.
func TestLogoutISCSITarget_IPv6Portal(t *testing.T) {
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
	f.install(t)

	if err := logoutISCSITarget(connectTestIQN, []string{ipv6TestPortal}); err != nil {
		t.Fatalf("logoutISCSITarget() = %v", err)
	}
	if indexOf(f.calls(t), "-m node -T "+connectTestIQN+" -p fd97:abcd::1000 -u") < 0 {
		t.Errorf("no logout from fd97:abcd::1000; calls:\n%s", strings.Join(f.calls(t), "\n"))
	}
}
