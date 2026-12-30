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
// have none after an upgrade. Their sessions, and from those their devices, are
// found by the name the controller gives every volume's target or subsystem.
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

// fakeISCSISession is a session for fakeISCSISysfs: its target, the portal
// (address, port) of each of its connections, and the disks of its LUNs, by LUN.
type fakeISCSISession struct {
	targetIQN string
	portals   [][2]string
	disks     map[int]string
}

// fakeDisk is a block device for fakeISCSISysfs: the devices built on it, and its
// device-mapper uuid if it is one.
type fakeDisk struct {
	holders []string
	dmUUID  string
}

// fakeISCSISysfs points the iSCSI sysfs directories at temporary ones holding the
// given sessions, keyed by session number, and block devices, keyed by name, with
// no SCSI hosts. Restored automatically at test cleanup.
func fakeISCSISysfs(t *testing.T, sessions map[string]fakeISCSISession, disks ...map[string]fakeDisk) {
	t.Helper()
	sessionDir, connectionDir, blockDir, hostDir := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	write := func(path, value string) {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mkdir := func(path string) {
		if err := os.MkdirAll(path, 0o755); err != nil {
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
		for lun, disk := range s.disks {
			// <session>/device/target<H:C:T>/<H:C:T:L>/block/<disk>, host 7.
			mkdir(filepath.Join(sessionDir, iscsiSysSessionPrefix+id, "device", "target7:0:0", fmt.Sprintf("7:0:0:%d", lun), "block", disk))
		}
	}
	for _, set := range disks {
		for name, d := range set {
			mkdir(filepath.Join(blockDir, name, sysBlockHolders))
			for _, h := range d.holders {
				mkdir(filepath.Join(blockDir, name, sysBlockHolders, h))
			}
			if d.dmUUID != "" {
				write(filepath.Join(blockDir, name, sysBlockDMUUID), d.dmUUID)
			}
		}
	}
	origSessions, origConnections, origBlock, origHosts := iscsiSysSessionDir, iscsiSysConnectionDir, iscsiSysBlockDir, iscsiSysSCSIHostDir
	iscsiSysSessionDir, iscsiSysConnectionDir, iscsiSysBlockDir, iscsiSysSCSIHostDir = sessionDir, connectionDir, blockDir, hostDir
	t.Cleanup(func() {
		iscsiSysSessionDir, iscsiSysConnectionDir, iscsiSysBlockDir, iscsiSysSCSIHostDir = origSessions, origConnections, origBlock, origHosts
	})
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

// Unstage and expansion both find a raw block volume without a connector file by its
// session; the block handlers then find its device the same way.
func TestHandlerForVolume_RecoversProtocolFromSession(t *testing.T) {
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

			if got := ns.handlerForVolume(unstageVolumeID, stagingPath).Protocol(); got != tt.want {
				t.Errorf("handlerForVolume() protocol = %q, want %q", got, tt.want)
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

// Disk names no machine running the tests has, so nothing reaches a real device.
const (
	unstageDiskA     = "sdzy"
	unstageDiskB     = "sdzx"
	unstageLUN1Disk  = "sdzw"
	unstageMultipath = "dm-990"
)

// Two paths to the volume's target, each with the disk of LUN 0, the first also
// with a LUN 1 disk the volume does not use, beside sessions to other targets.
func volumeSessionsWithDisks() map[string]fakeISCSISession {
	sessions := volumeSessionsAmongOthers()
	one, two := sessions["1"], sessions["2"]
	one.disks = map[int]string{1: unstageLUN1Disk, 0: unstageDiskA}
	two.disks = map[int]string{0: unstageDiskB}
	sessions["1"], sessions["2"] = one, two
	return sessions
}

func readISCSIConnectorFile(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(connectorPath(unstageVolumeID))
	if err != nil {
		t.Fatalf("connector file was not written back: %v", err)
	}
	return string(data)
}

func TestISCSILoadConnector_RecoversFromSession(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, volumeSessionsWithDisks())
	h := &ISCSIHandler{log: logr.Discard()}

	connector, err := h.loadConnector(unstageVolumeID)
	if err != nil || connector == nil {
		t.Fatalf("loadConnector() = %v, %v, want a connector recovered from the session", connector, err)
	}
	if connector.TargetIqn != unstageTargetIQN || !slices.Equal(connector.TargetPortals, []string{"10.0.0.1:3260", "10.0.0.2:3260"}) {
		t.Errorf("target = %s at %v, want %s at both portals", connector.TargetIqn, connector.TargetPortals, unstageTargetIQN)
	}
	if connector.MountTargetDevice == nil || connector.MountTargetDevice.Name != unstageDiskA ||
		len(connector.Devices) != 1 || connector.Devices[0].Name != unstageDiskA {
		t.Errorf("devices = %+v, %+v, want the LUN 0 disk %s", connector.MountTargetDevice, connector.Devices, unstageDiskA)
	}
	if file := readISCSIConnectorFile(t); !strings.Contains(file, unstageTargetIQN) || !strings.Contains(file, unstageDiskA) {
		t.Errorf("connector file %s does not name the target and the disk", file)
	}
}

// Staging mounts the multipath device built on the session disks, so that is the
// volume's device; a device-mapper device of another kind is not.
func TestISCSILoadConnector_RecoversMultipathDevice(t *testing.T) {
	useTempConnectorDir(t)
	h := &ISCSIHandler{log: logr.Discard()}

	fakeISCSISysfs(t, volumeSessionsWithDisks(), map[string]fakeDisk{
		unstageDiskA:     {holders: []string{"dm-991", unstageMultipath}},
		unstageDiskB:     {holders: []string{unstageMultipath}},
		"dm-991":         {dmUUID: "LVM-abcdef"},
		unstageMultipath: {dmUUID: multipathUUIDPrefix + "36589cfc000000"},
	})
	connector, err := h.loadConnector(unstageVolumeID)
	if err != nil || connector == nil || connector.MountTargetDevice == nil || connector.MountTargetDevice.Name != unstageMultipath {
		t.Fatalf("loadConnector() = %+v, %v, want the multipath device %s", connector, err, unstageMultipath)
	}

	useTempConnectorDir(t)
	fakeISCSISysfs(t, volumeSessionsWithDisks(), map[string]fakeDisk{
		unstageDiskA: {holders: []string{"dm-991"}},
		"dm-991":     {dmUUID: "LVM-abcdef"},
	})
	connector, err = h.loadConnector(unstageVolumeID)
	if err != nil || connector == nil || connector.MountTargetDevice == nil || connector.MountTargetDevice.Name != unstageDiskA {
		t.Fatalf("loadConnector() = %+v, %v, want the disk %s", connector, err, unstageDiskA)
	}
}

func TestISCSILoadConnector_NoConnectorNoSession(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, nil)
	h := &ISCSIHandler{log: logr.Discard()}

	if connector, err := h.loadConnector(unstageVolumeID); connector != nil || err != nil {
		t.Errorf("loadConnector() = %+v, %v, want nothing", connector, err)
	}
	// Logged in, but the LUN's disk is not attached: report it rather than guess.
	sessions := volumeSessionsAmongOthers()
	fakeISCSISysfs(t, sessions)
	if _, err := h.loadConnector(unstageVolumeID); err == nil {
		t.Error("loadConnector() with no disk attached = nil error, want one")
	}
	// A disk of another LUN is not the volume's.
	one := sessions["1"]
	one.disks = map[int]string{1: unstageLUN1Disk}
	sessions["1"] = one
	fakeISCSISysfs(t, sessions)
	if connector, err := h.loadConnector(unstageVolumeID); err == nil {
		t.Errorf("loadConnector() with only a LUN 1 disk = %+v, want an error", connector)
	}
}

// A raw block volume published again without being staged again (for a second pod
// on the node) finds its device from its session and gets its connector file back.
func TestISCSIPublishBlockVolume_RecoversConnector(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, volumeSessionsWithDisks())
	ns, _ := newTestNodeServer(t, nil)
	req := &PublishRequest{VolumeID: unstageVolumeID, TargetPath: filepath.Join(t.TempDir(), "block"), IsBlockVolume: true}

	// The fake disk has no device file, so publishing stops there: after the
	// device was found.
	err := ns.iscsiHandler.Publish(context.Background(), req)
	if err == nil || !strings.Contains(err.Error(), "/dev/"+unstageDiskA) {
		t.Fatalf("Publish() = %v, want it to reach the recovered device /dev/%s", err, unstageDiskA)
	}
	readISCSIConnectorFile(t)

	useTempConnectorDir(t)
	fakeISCSISysfs(t, nil)
	if err := ns.iscsiHandler.Publish(context.Background(), req); err == nil || !strings.Contains(err.Error(), "no session") {
		t.Errorf("Publish() without connector or session = %v, want an error saying so", err)
	}
}

// Growing a filesystem needs its device. Reporting success without it left the
// filesystem its old size while the claim showed the new one.
func TestISCSIExpand_FilesystemWithoutDevice(t *testing.T) {
	useTempConnectorDir(t)
	fakeISCSISysfs(t, nil)
	ns, _ := newTestNodeServer(t, nil)

	fsReq := &ExpandRequest{VolumeID: unstageVolumeID, VolumePath: t.TempDir(), CapacityBytes: 2 << 30}
	if _, err := ns.iscsiHandler.Expand(context.Background(), fsReq); err == nil {
		t.Error("Expand() of a filesystem volume with no device = nil, want an error")
	}
	// A raw block volume has no filesystem to grow; the rescans are the whole job.
	blockReq := &ExpandRequest{VolumeID: unstageVolumeID, VolumePath: t.TempDir(), CapacityBytes: 2 << 30, IsBlockVolume: true}
	if _, err := ns.iscsiHandler.Expand(context.Background(), blockReq); err != nil {
		t.Errorf("Expand() of a raw block volume = %v, want nil", err)
	}

	// With the volume's session, Expand finds the device and writes the connector
	// file back.
	fakeISCSISysfs(t, volumeSessionsWithDisks())
	if _, err := ns.iscsiHandler.Expand(context.Background(), blockReq); err != nil {
		t.Errorf("Expand() of a raw block volume with its session = %v, want nil", err)
	}
	readISCSIConnectorFile(t)
}

// fakeNVMeVolume makes the node connected to the volume's subsystem, with namespace
// device nvme1n1 present, plus a controller of another volume and a PCIe drive.
func fakeNVMeVolume(t *testing.T) string {
	t.Helper()
	fakeNVMeSysfs(t, map[string]map[string]string{
		"nvme0": {nvmeSysSubsysNQN: "nqn.2014.08.org.nvmexpress:uuid:local-pcie-drive", "nvme0n1": ""},
		"nvme1": {nvmeSysSubsysNQN: unstageSubNQN, "nvme1n1": ""},
		"nvme2": {nvmeSysSubsysNQN: unstageLongerSubNQN, "nvme2n1": ""},
	})
	dev := t.TempDir()
	for _, name := range []string{"nvme0n1", "nvme1n1", "nvme2n1"} {
		if err := os.WriteFile(filepath.Join(dev, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	orig := nvmeDevDir
	nvmeDevDir = dev
	t.Cleanup(func() { nvmeDevDir = orig })
	return filepath.Join(dev, "nvme1n1")
}

func TestNVMeConnectorInfo_RecoversFromSubsystem(t *testing.T) {
	useTempConnectorDir(t)
	device := fakeNVMeVolume(t)
	h := &NVMeOFHandler{log: logr.Discard()}

	info, err := h.connectorInfo(unstageVolumeID)
	if err != nil || info == nil || info.SubNQN != unstageSubNQN || info.DevicePath != device {
		t.Fatalf("connectorInfo() = %+v, %v, want %s at %s", info, err, unstageSubNQN, device)
	}
	if saved := h.loadConnector(unstageVolumeID); saved == nil || saved.SubNQN != unstageSubNQN || saved.DevicePath != device {
		t.Errorf("connector file = %+v, want it written back", saved)
	}
}

// The case that failed: a raw block volume published again without being staged
// again.
func TestNVMePublishBlockVolume_RecoversConnector(t *testing.T) {
	useTempConnectorDir(t)
	device := fakeNVMeVolume(t)
	ns, fake := newTestNodeServer(t, nil)
	target := filepath.Join(t.TempDir(), "block")

	req := &PublishRequest{VolumeID: unstageVolumeID, TargetPath: target, IsBlockVolume: true}
	if err := ns.nvmeofHandler.Publish(context.Background(), req); err != nil {
		t.Fatalf("Publish() = %v", err)
	}
	if !slices.ContainsFunc(fake.GetLog(), func(a mount.FakeAction) bool {
		return a.Action == mount.FakeActionMount && a.Source == device && a.Target == target
	}) {
		t.Errorf("%s was not bind-mounted at %s, actions: %v", device, target, fake.GetLog())
	}
}

func TestNVMeExpand_RecoversConnector(t *testing.T) {
	useTempConnectorDir(t)
	fakeNVMeVolume(t)
	mockNVMeExec(t)
	ns, _ := newTestNodeServer(t, nil)

	req := &ExpandRequest{VolumeID: unstageVolumeID, CapacityBytes: 2 << 30, IsBlockVolume: true}
	if _, err := ns.nvmeofHandler.Expand(context.Background(), req); err != nil {
		t.Fatalf("Expand() = %v, want the device found from the subsystem", err)
	}

	useTempConnectorDir(t)
	fakeNVMeSysfs(t, nil)
	if _, err := ns.nvmeofHandler.Expand(context.Background(), req); err == nil {
		t.Error("Expand() with no connector file and no subsystem = nil, want an error")
	}
}

func TestNVMeNQNNamesVolume(t *testing.T) {
	tests := map[string]bool{
		unstageSubNQN:                                      true,
		"nqn.2011-06.com.truenas:csi-pvc-a":                true,
		"nqn.2014.08.org.nvmexpress:uuid:local-pcie-drive": false,
		"nqn.2011-06.com.other:data":                       false,
		"nqn.2011-06.com.truenas:x-csi-pvc-a":              false,
		"no-colon-csi-pvc":                                 false,
	}
	for nqn, want := range tests {
		if got := nvmeNQNNamesVolume(nqn); got != want {
			t.Errorf("nvmeNQNNamesVolume(%q) = %v, want %v", nqn, got, want)
		}
	}
}
