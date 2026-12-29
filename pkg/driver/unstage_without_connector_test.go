package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"k8s.io/mount-utils"
)

// Volumes staged by driver versions that kept connector files inside the container
// have none after an upgrade. Their sessions are found by the name the controller
// gives every volume's target or subsystem.
const (
	unstageVolumeID  = "tank/k8s/pvc-abc"
	unstageIQNBase   = "iqn.2005-10.org.freenas.ctl"
	unstageTargetIQN = unstageIQNBase + ":csi-tank-k8s-pvc-abc"
	unstageNQNBase   = "nqn.2011-06.com.truenas:uuid:7ac74258-0000-1111-2222-333344445555"
	unstageSubNQN    = unstageNQNBase + ":csi-tank-k8s-pvc-abc"

	// Names of a volume whose ID extends unstageVolumeID, which must not match it.
	unstageLongerTargetIQN = unstageIQNBase + ":csi-tank-k8s-pvc-abcd"
	unstageLongerSubNQN    = unstageNQNBase + ":csi-tank-k8s-pvc-abcd"
)

// The names are a contract with every volume that already exists: nodes find a
// volume's session by them.
func TestVolumeTargetNames_AreStable(t *testing.T) {
	if got := makeISCSITargetSuffix(unstageVolumeID); got != "csi-tank-k8s-pvc-abc" {
		t.Errorf("makeISCSITargetSuffix(%q) = %q", unstageVolumeID, got)
	}
	if got := makeNVMeSubsysName(unstageVolumeID); got != "csi-tank-k8s-pvc-abc" {
		t.Errorf("makeNVMeSubsysName(%q) = %q", unstageVolumeID, got)
	}
}

// fakeISCSISession is a session for fakeISCSISysfs: its target and the portal
// (address, port) of each of its connections.
type fakeISCSISession struct {
	targetIQN string
	portals   [][2]string
}

// fakeISCSISysfs points iscsiSysSessionDir and iscsiSysConnectionDir at temporary
// directories holding the given sessions, keyed by session number. Restored
// automatically at test cleanup.
func fakeISCSISysfs(t *testing.T, sessions map[string]fakeISCSISession) {
	t.Helper()
	sessionDir, connectionDir := t.TempDir(), t.TempDir()
	write := func(path, value string) {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for id, s := range sessions {
		write(filepath.Join(sessionDir, iscsiSysSessionPrefix+id, iscsiSysTargetName), s.targetIQN)
		for i, portal := range s.portals {
			conn := filepath.Join(connectionDir, fmt.Sprintf("%s%s:%d", iscsiSysConnectionPrefix, id, i))
			write(filepath.Join(conn, iscsiSysPersistentAddress), portal[0])
			write(filepath.Join(conn, iscsiSysPersistentPort), portal[1])
		}
	}
	origSessions, origConnections := iscsiSysSessionDir, iscsiSysConnectionDir
	iscsiSysSessionDir, iscsiSysConnectionDir = sessionDir, connectionDir
	t.Cleanup(func() { iscsiSysSessionDir, iscsiSysConnectionDir = origSessions, origConnections })
}

// recordedLogout is a call to logoutISCSITarget.
type recordedLogout struct {
	targetIQN string
	portals   []string
}

// recordISCSILogouts replaces logoutISCSITarget with one that records each call and
// returns err. Restored automatically at test cleanup.
func recordISCSILogouts(t *testing.T, err error) *[]recordedLogout {
	t.Helper()
	var calls []recordedLogout
	orig := logoutISCSITarget
	logoutISCSITarget = func(iqn string, portals []string) error {
		calls = append(calls, recordedLogout{targetIQN: iqn, portals: portals})
		return err
	}
	t.Cleanup(func() { logoutISCSITarget = orig })
	return &calls
}

// The node's sessions for the volume (1 and 2, two paths to its target), beside
// sessions it must leave alone: another volume whose name extends this one, a
// target whose name only ends in the volume's, and an unrelated target numbered 12,
// whose connection12:0 must not be read as session 1's.
func volumeSessionsAmongOthers() map[string]fakeISCSISession {
	return map[string]fakeISCSISession{
		"1":  {targetIQN: unstageTargetIQN, portals: [][2]string{{"10.0.0.1", "3260"}}},
		"2":  {targetIQN: unstageTargetIQN, portals: [][2]string{{"10.0.0.2", "3260"}}},
		"3":  {targetIQN: unstageLongerTargetIQN, portals: [][2]string{{"10.0.0.1", "3260"}}},
		"4":  {targetIQN: unstageIQNBase + ":x-csi-tank-k8s-pvc-abc", portals: [][2]string{{"10.0.0.1", "3260"}}},
		"12": {targetIQN: "iqn.2020-01.com.example:storage", portals: [][2]string{{"192.168.1.5", "3260"}}},
	}
}

func checkLoggedOutOfVolumeTarget(t *testing.T, logouts []recordedLogout) {
	t.Helper()
	want := []recordedLogout{{targetIQN: unstageTargetIQN, portals: []string{"10.0.0.1:3260", "10.0.0.2:3260"}}}
	if len(logouts) != len(want) || logouts[0].targetIQN != want[0].targetIQN || !slices.Equal(logouts[0].portals, want[0].portals) {
		t.Errorf("logouts = %+v, want %+v", logouts, want)
	}
}

func TestCleanupISCSISession_NoConnectorLogsOutTargetNamedForVolume(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, volumeSessionsAmongOthers())
	logouts := recordISCSILogouts(t, nil)

	h := &ISCSIHandler{log: logr.Discard()}
	if err := h.cleanupISCSISession(unstageVolumeID); err != nil {
		t.Fatalf("cleanupISCSISession() = %v", err)
	}
	checkLoggedOutOfVolumeTarget(t, *logouts)
}

// A connector file that names no target is no better than none.
func TestCleanupISCSISession_ConnectorWithoutTargetLogsOutByName(t *testing.T) {
	dir := useTempConnectorDir(t)
	cpath := filepath.Join(dir, sanitizeISCSIVolumeID(unstageVolumeID)+".connector")
	if err := os.WriteFile(cpath, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	fakeISCSISysfs(t, volumeSessionsAmongOthers())
	logouts := recordISCSILogouts(t, nil)

	h := &ISCSIHandler{log: logr.Discard()}
	if err := h.cleanupISCSISession(unstageVolumeID); err != nil {
		t.Fatalf("cleanupISCSISession() = %v", err)
	}
	checkLoggedOutOfVolumeTarget(t, *logouts)
	if _, err := os.Stat(cpath); !os.IsNotExist(err) {
		t.Errorf("connector file should have been removed, stat error: %v", err)
	}
}

// No connector file and no session: nothing is logged in, which is not an error.
func TestCleanupISCSISession_NoConnectorNoSession(t *testing.T) {
	useTempConnectorDir(t)
	logouts := recordISCSILogouts(t, nil)
	h := &ISCSIHandler{log: logr.Discard()}

	sessions := volumeSessionsAmongOthers()
	delete(sessions, "1")
	delete(sessions, "2")
	fakeISCSISysfs(t, sessions)
	if err := h.cleanupISCSISession(unstageVolumeID); err != nil {
		t.Errorf("cleanupISCSISession() with only other sessions = %v, want nil", err)
	}

	// A node without iSCSI sessions at all has no session directory.
	iscsiSysSessionDir = filepath.Join(t.TempDir(), "missing")
	if err := h.cleanupISCSISession(unstageVolumeID); err != nil {
		t.Errorf("cleanupISCSISession() with no session directory = %v, want nil", err)
	}
	if len(*logouts) != 0 {
		t.Errorf("logged out of %+v, want nothing", *logouts)
	}
}

func TestCleanupISCSISession_NoConnectorReportsFailedLogout(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, volumeSessionsAmongOthers())
	recordISCSILogouts(t, syscall.EIO)

	h := &ISCSIHandler{log: logr.Discard()}
	if err := h.cleanupISCSISession(unstageVolumeID); err == nil {
		t.Fatal("cleanupISCSISession() = nil, want the failed logout so the unstage is retried")
	}
}

// Two targets named for the volume (two appliances with the same dataset path, say)
// leave no way to tell which one is the volume's: report it rather than guess.
func TestCleanupISCSISession_NoConnectorTwoTargetsNamedForVolume(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, map[string]fakeISCSISession{
		"1": {targetIQN: unstageTargetIQN, portals: [][2]string{{"10.0.0.1", "3260"}}},
		"2": {targetIQN: "iqn.2000-01.io.truenas:csi-tank-k8s-pvc-abc", portals: [][2]string{{"10.0.0.9", "3260"}}},
	})
	logouts := recordISCSILogouts(t, nil)

	h := &ISCSIHandler{log: logr.Discard()}
	if err := h.cleanupISCSISession(unstageVolumeID); err == nil {
		t.Error("cleanupISCSISession() = nil, want an error naming both targets")
	}
	if len(*logouts) != 0 {
		t.Errorf("logged out of %+v, want nothing", *logouts)
	}
}

// The reported case: a filesystem volume staged before connector files were kept on
// the host. Unstage must unmount it and log out, not just unmount.
func TestNodeUnstageVolume_LogsOutMountedISCSIVolumeWithoutConnector(t *testing.T) {
	useTempConnectorDir(t)
	staging := stagingDir(t)
	fakeISCSISysfs(t, volumeSessionsAmongOthers())
	logouts := recordISCSILogouts(t, nil)

	ns, fake := newTestNodeServer(t, []mount.MountPoint{{Device: "/dev/sda", Path: staging, Type: "ext4"}})
	req := &csi.NodeUnstageVolumeRequest{VolumeId: unstageVolumeID, StagingTargetPath: staging}
	if _, err := ns.NodeUnstageVolume(context.Background(), req); err != nil {
		t.Fatalf("NodeUnstageVolume() = %v", err)
	}

	if !slices.ContainsFunc(fake.GetLog(), func(a mount.FakeAction) bool {
		return a.Action == mount.FakeActionUnmount && a.Target == staging
	}) {
		t.Errorf("staging path was not unmounted, actions: %v", fake.GetLog())
	}
	checkLoggedOutOfVolumeTarget(t, *logouts)
}

// A raw block volume has nothing mounted at its staging path, so without a connector
// file only its session shows it was staged.
func TestNodeUnstageVolume_LogsOutRawBlockISCSIVolumeWithoutConnector(t *testing.T) {
	useTempConnectorDir(t)
	staging := stagingDir(t)
	fakeISCSISysfs(t, volumeSessionsAmongOthers())
	logouts := recordISCSILogouts(t, nil)

	ns, _ := newTestNodeServer(t, nil)
	req := &csi.NodeUnstageVolumeRequest{VolumeId: unstageVolumeID, StagingTargetPath: staging}
	if _, err := ns.NodeUnstageVolume(context.Background(), req); err != nil {
		t.Fatalf("NodeUnstageVolume() = %v", err)
	}
	checkLoggedOutOfVolumeTarget(t, *logouts)
}

func TestHandlerForUnstage_RecoversProtocolFromSession(t *testing.T) {
	const stagingPath = "/var/lib/kubelet/plugins/kubernetes.io/csi/csi.truenas.io/abc/globalmount"

	tests := []struct {
		name          string
		iscsiSessions map[string]fakeISCSISession
		nvmeCtrls     map[string]map[string]string
		want          string
	}{
		{
			name:          "iSCSI session named for the volume",
			iscsiSessions: volumeSessionsAmongOthers(),
			want:          ProtocolISCSI,
		},
		{
			name:      "NVMe-oF controller named for the volume",
			nvmeCtrls: map[string]map[string]string{"nvme1": {nvmeSysSubsysNQN: unstageSubNQN}},
			want:      ProtocolNVMeOF,
		},
		{
			name:          "sessions only for other volumes",
			iscsiSessions: map[string]fakeISCSISession{"2": {targetIQN: unstageLongerTargetIQN, portals: [][2]string{{"10.0.0.1", "3260"}}}},
			nvmeCtrls:     map[string]map[string]string{"nvme2": {nvmeSysSubsysNQN: unstageLongerSubNQN}},
			want:          ProtocolNFS,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			useTempConnectorDir(t)
			fakeISCSISysfs(t, tt.iscsiSessions)
			fakeNVMeSysfs(t, tt.nvmeCtrls)
			ns, _ := newTestNodeServer(t, nil)

			if got := ns.handlerForUnstage(unstageVolumeID, stagingPath).Protocol(); got != tt.want {
				t.Errorf("handlerForUnstage() protocol = %q, want %q", got, tt.want)
			}
			// Expansion keeps the NFS fallback: NVMe-oF's Expand needs a connector file.
			if got := ns.handlerForVolume(unstageVolumeID, stagingPath).Protocol(); got != ProtocolNFS {
				t.Errorf("handlerForVolume() protocol = %q, want %q", got, ProtocolNFS)
			}
		})
	}
}

func TestCleanupNVMeSession_NoConnectorDisconnectsSubsystemNamedForVolume(t *testing.T) {
	useTempConnectorDir(t)
	fakeNVMeSysfs(t, map[string]map[string]string{
		"nvme0": {nvmeSysSubsysNQN: "nqn.2014.08.org.nvmexpress:uuid:local-pcie-drive"},
		"nvme1": {nvmeSysSubsysNQN: unstageSubNQN},
		"nvme2": {nvmeSysSubsysNQN: unstageLongerSubNQN},
	})
	calls := mockNVMeExec(t)

	h := &NVMeOFHandler{log: logr.Discard()}
	if err := h.cleanupNVMeSession(context.Background(), unstageVolumeID); err != nil {
		t.Fatalf("cleanupNVMeSession() = %v", err)
	}
	if len(*calls) != 1 || (*calls)[0].name != "nvme" || !hasArg((*calls)[0].args, "disconnect") || !hasFlag((*calls)[0].args, "-n", unstageSubNQN) {
		t.Errorf("nvme calls = %+v, want one disconnect of %s", *calls, unstageSubNQN)
	}
}

// As with iSCSI, two subsystems named for the volume leave no way to tell which one
// is the volume's.
func TestCleanupNVMeSession_NoConnectorTwoSubsystemsNamedForVolume(t *testing.T) {
	useTempConnectorDir(t)
	fakeNVMeSysfs(t, map[string]map[string]string{
		"nvme1": {nvmeSysSubsysNQN: unstageSubNQN},
		"nvme2": {nvmeSysSubsysNQN: "nqn.2011-06.com.truenas:uuid:other-appliance:csi-tank-k8s-pvc-abc"},
	})
	calls := mockNVMeExec(t)

	h := &NVMeOFHandler{log: logr.Discard()}
	if err := h.cleanupNVMeSession(context.Background(), unstageVolumeID); err == nil {
		t.Error("cleanupNVMeSession() = nil, want an error naming both subsystems")
	}
	if len(*calls) != 0 {
		t.Errorf("nvme calls = %+v, want none", *calls)
	}
}

func TestCleanupNVMeSession_NoConnectorNoSubsystem(t *testing.T) {
	useTempConnectorDir(t)
	fakeNVMeSysfs(t, map[string]map[string]string{"nvme2": {nvmeSysSubsysNQN: unstageLongerSubNQN}})
	calls := mockNVMeExec(t)

	h := &NVMeOFHandler{log: logr.Discard()}
	if err := h.cleanupNVMeSession(context.Background(), unstageVolumeID); err != nil {
		t.Fatalf("cleanupNVMeSession() = %v, want nil", err)
	}
	if len(*calls) != 0 {
		t.Errorf("nvme calls = %+v, want none", *calls)
	}
}

func TestNVMeNQNNamedFor(t *testing.T) {
	name := makeNVMeSubsysName(unstageVolumeID)

	// TrueNAS cuts "<basenqn>:<name>" to the NQN length limit, so a long volume ID
	// loses the end of its name.
	longName := makeNVMeSubsysName("tank/" + strings.Repeat("k8s-volumes/", 13) + "pvc-0f9e8d7c-6b5a-4938-2716-afbecd012345")
	full := unstageNQNBase + ":" + longName
	if len(full) <= nvmeMaxNQNLength {
		t.Fatalf("test NQN is %d bytes, want it over %d", len(full), nvmeMaxNQNLength)
	}
	cut := full[:nvmeMaxNQNLength]
	cutToPrefix := strings.Repeat("x", nvmeMaxNQNLength-len(":"+volumeTargetNamePrefix)) + ":" + volumeTargetNamePrefix

	tests := []struct {
		name   string
		subnqn string
		subsys string
		want   bool
	}{
		{"generated NQN", unstageSubNQN, name, true},
		{"another volume whose name extends this one", unstageLongerSubNQN, name, false},
		{"name only at the end of another name", unstageNQNBase + ":x-" + name, name, false},
		{"unrelated subsystem", "nqn.2014.08.org.nvmexpress:uuid:local-pcie-drive", name, false},
		{"NQN cut to the limit", cut, longName, true},
		{"cut NQN of another volume", cut, name, false},
		{"cut leaving only the prefix", cutToPrefix, name, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := nvmeNQNNamedFor(tt.subnqn, tt.subsys); got != tt.want {
				t.Errorf("nvmeNQNNamedFor(%q, %q) = %v, want %v", tt.subnqn, tt.subsys, got, tt.want)
			}
		})
	}
}
