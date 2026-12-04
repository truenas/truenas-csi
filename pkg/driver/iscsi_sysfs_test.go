package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	"k8s.io/mount-utils"
	"k8s.io/utils/exec"
)

// fakeSysfs is a scratch sysfs tree laid out the way the kernel lays out iSCSI
// sessions and their SCSI disks.
type fakeSysfs struct {
	t    *testing.T
	root string
}

// useFakeSysfs points sysfsRoot at an empty scratch tree for the duration of a test.
func useFakeSysfs(t *testing.T) *fakeSysfs {
	t.Helper()
	orig := sysfsRoot
	sysfsRoot = t.TempDir()
	t.Cleanup(func() { sysfsRoot = orig })
	return &fakeSysfs{t: t, root: sysfsRoot}
}

func (f *fakeSysfs) write(path, content string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content+"\n"), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fakeSysfs) symlink(target, link string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		f.t.Fatal(err)
	}
}

// session adds iSCSI session n, on SCSI host n, to iqn at address:3260, and
// returns its directory.
func (f *fakeSysfs) session(n int, iqn, address string) string {
	f.t.Helper()
	dir := filepath.Join(f.root, "devices", "platform", fmt.Sprintf("host%d", n), fmt.Sprintf("session%d", n))
	f.write(filepath.Join(dir, "iscsi_session", fmt.Sprintf("session%d", n), "targetname"), iqn)
	conn := filepath.Join(dir, fmt.Sprintf("connection%d:0", n), "iscsi_connection", fmt.Sprintf("connection%d:0", n))
	f.write(filepath.Join(conn, "persistent_address"), address)
	f.write(filepath.Join(conn, "persistent_port"), "3260")
	f.symlink(filepath.Join(dir, "iscsi_session", fmt.Sprintf("session%d", n)),
		filepath.Join(f.root, "class", "iscsi_session", fmt.Sprintf("session%d", n)))
	return dir
}

// disk adds SCSI disk name as LUN 0 of session n.
func (f *fakeSysfs) disk(name string, n int, sessionDir string) {
	f.t.Helper()
	scsi := filepath.Join(sessionDir, fmt.Sprintf("target%d:0:0", n), fmt.Sprintf("%d:0:0:0", n))
	if err := os.MkdirAll(scsi, 0o755); err != nil {
		f.t.Fatal(err)
	}
	f.symlink(scsi, filepath.Join(f.root, "block", name, "device"))
}

// multipath adds device-mapper device name over the given disks.
func (f *fakeSysfs) multipath(name string, disks ...string) {
	f.t.Helper()
	for _, d := range disks {
		f.write(filepath.Join(f.root, "block", name, "slaves", d), "")
	}
}

// stubLogout records every logout instead of running iscsiadm, failing with err.
func stubLogout(t *testing.T, err error) *[]iscsiTarget {
	t.Helper()
	var calls []iscsiTarget
	orig := logoutISCSITarget
	logoutISCSITarget = func(iqn string, portals []string) error {
		calls = append(calls, iscsiTarget{IQN: iqn, Portals: slices.Clone(portals)})
		return err
	}
	t.Cleanup(func() { logoutISCSITarget = orig })
	return &calls
}

const (
	testIQN      = "iqn.2005-10.org.freenas.ctl:csi-tank-pvc-abc"
	testVolumeID = "tank/pvc-abc"
)

func TestISCSITargetForDevice(t *testing.T) {
	t.Run("single disk", func(t *testing.T) {
		fs := useFakeSysfs(t)
		fs.disk("sda", 3, fs.session(3, testIQN, "10.0.0.1"))

		got, err := iscsiTargetForDevice("/dev/sda")
		if err != nil {
			t.Fatalf("iscsiTargetForDevice() error = %v", err)
		}
		if got.IQN != testIQN || !slices.Equal(got.Portals, []string{"10.0.0.1:3260"}) {
			t.Errorf("iscsiTargetForDevice() = %+v, want %s at 10.0.0.1:3260", got, testIQN)
		}
	})

	t.Run("multipath device collects every path's portal", func(t *testing.T) {
		fs := useFakeSysfs(t)
		fs.disk("sda", 3, fs.session(3, testIQN, "10.0.0.1"))
		fs.disk("sdb", 4, fs.session(4, testIQN, "10.0.1.1"))
		fs.multipath("dm-2", "sda", "sdb")

		got, err := iscsiTargetForDevice("/dev/dm-2")
		if err != nil {
			t.Fatalf("iscsiTargetForDevice() error = %v", err)
		}
		slices.Sort(got.Portals)
		if got.IQN != testIQN || !slices.Equal(got.Portals, []string{"10.0.0.1:3260", "10.0.1.1:3260"}) {
			t.Errorf("iscsiTargetForDevice() = %+v, want %s at both portals", got, testIQN)
		}
	})

	t.Run("multipath over two targets is refused", func(t *testing.T) {
		fs := useFakeSysfs(t)
		fs.disk("sda", 3, fs.session(3, testIQN, "10.0.0.1"))
		fs.disk("sdb", 4, fs.session(4, testIQN+"-other", "10.0.0.1"))
		fs.multipath("dm-2", "sda", "sdb")

		if got, err := iscsiTargetForDevice("/dev/dm-2"); err == nil {
			t.Errorf("iscsiTargetForDevice() = %+v, want an error", got)
		}
	})

	t.Run("local disk is not iSCSI", func(t *testing.T) {
		fs := useFakeSysfs(t)
		local := filepath.Join(fs.root, "devices", "pci0000:00", "0000:00:1f.2", "ata1", "host0", "target0:0:0", "0:0:0:0")
		if err := os.MkdirAll(local, 0o755); err != nil {
			t.Fatal(err)
		}
		fs.symlink(local, filepath.Join(fs.root, "block", "sdc", "device"))

		if got, err := iscsiTargetForDevice("/dev/sdc"); err == nil {
			t.Errorf("iscsiTargetForDevice() = %+v, want an error", got)
		}
	})

	t.Run("unknown device", func(t *testing.T) {
		useFakeSysfs(t)
		if got, err := iscsiTargetForDevice("/dev/sdz"); err == nil {
			t.Errorf("iscsiTargetForDevice() = %+v, want an error", got)
		}
	})
}

func TestISCSITargetByName(t *testing.T) {
	name := makeISCSITargetSuffix(testVolumeID)

	t.Run("finds the volume's session and no other", func(t *testing.T) {
		fs := useFakeSysfs(t)
		fs.session(1, testIQN+"d", "10.0.0.1") // pvc-abcd, a different volume
		fs.session(2, testIQN, "10.0.0.1")

		got, err := iscsiTargetByName(name)
		if err != nil {
			t.Fatalf("iscsiTargetByName() error = %v", err)
		}
		if got == nil || got.IQN != testIQN || !slices.Equal(got.Portals, []string{"10.0.0.1:3260"}) {
			t.Errorf("iscsiTargetByName() = %+v, want %s at 10.0.0.1:3260", got, testIQN)
		}
	})

	t.Run("no session to the volume", func(t *testing.T) {
		fs := useFakeSysfs(t)
		fs.session(1, testIQN+"d", "10.0.0.1")

		if got, err := iscsiTargetByName(name); err != nil || got != nil {
			t.Errorf("iscsiTargetByName() = %+v, %v, want nil, nil", got, err)
		}
	})

	t.Run("iSCSI not loaded", func(t *testing.T) {
		useFakeSysfs(t)
		if got, err := iscsiTargetByName(name); err != nil || got != nil {
			t.Errorf("iscsiTargetByName() = %+v, %v, want nil, nil", got, err)
		}
	})

	t.Run("same name on two appliances is refused", func(t *testing.T) {
		fs := useFakeSysfs(t)
		fs.session(1, testIQN, "10.0.0.1")
		fs.session(2, "iqn.2000-01.io.example:"+name, "10.0.0.2")

		if got, err := iscsiTargetByName(name); err == nil {
			t.Errorf("iscsiTargetByName() = %+v, want an error", got)
		}
	})
}

// newTestISCSIHandler returns an ISCSIHandler whose staging path is a real
// directory mounted from device in a fake mount table.
func newTestISCSIHandler(t *testing.T, device string) (*ISCSIHandler, *mount.FakeMounter, string) {
	t.Helper()
	// The fake mounter compares mount paths after resolving symlinks.
	staging, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fake := mount.NewFakeMounter([]mount.MountPoint{{Device: device, Path: staging, Type: "ext4"}})
	handler := &ISCSIHandler{mounter: &mount.SafeFormatAndMount{Interface: fake, Exec: exec.New()}, log: logr.Discard()}
	return handler, fake, staging
}

// The #94 case: a volume staged before connector files were kept on the host is
// unstaged. The staging mount is the only record of its device, so the target must
// be read before the unmount, and logged out after it.
func TestISCSIUnstage_NoConnectorLogsOutTheMountedDevicesTarget(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeSysfs(t)
	fs.disk("sda", 3, fs.session(3, testIQN, "10.0.0.1"))
	handler, fake, staging := newTestISCSIHandler(t, "/dev/sda")

	var unmountedFirst bool
	orig := logoutISCSITarget
	var calls []iscsiTarget
	logoutISCSITarget = func(iqn string, portals []string) error {
		unmountedFirst = len(fake.GetLog()) > 0
		calls = append(calls, iscsiTarget{IQN: iqn, Portals: slices.Clone(portals)})
		return nil
	}
	t.Cleanup(func() { logoutISCSITarget = orig })

	if err := handler.Unstage(context.Background(), &UnstageRequest{VolumeID: testVolumeID, StagingPath: staging}); err != nil {
		t.Fatalf("Unstage() error = %v", err)
	}
	if len(calls) != 1 || calls[0].IQN != testIQN || !slices.Equal(calls[0].Portals, []string{"10.0.0.1:3260"}) {
		t.Fatalf("logouts = %+v, want one from %s at 10.0.0.1:3260", calls, testIQN)
	}
	if !unmountedFirst {
		t.Error("logged out before unmounting the staging path")
	}
	if _, err := os.Stat(connectorPath(testVolumeID)); !os.IsNotExist(err) {
		t.Errorf("recovered connector file should be removed after the logout, stat error: %v", err)
	}
}

// When the logout fails after the unmount, the retry has no mount to read the
// device from. The recovered connector file must carry the target to it.
func TestISCSIUnstage_RetryAfterFailedLogoutStillLogsOut(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeSysfs(t)
	fs.disk("sda", 3, fs.session(3, testIQN, "10.0.0.1"))
	handler, _, staging := newTestISCSIHandler(t, "/dev/sda")
	req := &UnstageRequest{VolumeID: testVolumeID, StagingPath: staging}

	failed := stubLogout(t, syscall.EIO)
	if err := handler.Unstage(context.Background(), req); err == nil {
		t.Fatal("Unstage() should report the failed logout")
	}
	if len(*failed) != 1 {
		t.Fatalf("logouts = %+v, want one attempt", *failed)
	}
	if _, err := os.Stat(connectorPath(testVolumeID)); err != nil {
		t.Fatalf("recovered connector file should be kept after a failed logout: %v", err)
	}

	// The session's sysfs entries are gone from the lookup by name, so only the
	// connector file can supply the target now.
	if err := os.RemoveAll(filepath.Join(fs.root, "class")); err != nil {
		t.Fatal(err)
	}
	retried := stubLogout(t, nil)
	if err := handler.Unstage(context.Background(), req); err != nil {
		t.Fatalf("retried Unstage() error = %v", err)
	}
	if len(*retried) != 1 || (*retried)[0].IQN != testIQN {
		t.Errorf("retried logouts = %+v, want one from %s", *retried, testIQN)
	}
}

// A connector file, when there is one, stays the source of the target: the device
// is not consulted and the file is not rewritten.
func TestISCSIUnstage_ConnectorFileWins(t *testing.T) {
	dir := useTempConnectorDir(t)
	useFakeSysfs(t) // no sessions: reading the device would fail
	handler, _, staging := newTestISCSIHandler(t, "/dev/sda")

	cpath := filepath.Join(dir, sanitizeISCSIVolumeID(testVolumeID)+".connector")
	connector := `{"volume_name":"pvc-abc","target_iqn":"iqn.2000-01.io.truenas:pvc-abc","target_portal":["10.0.0.1:3260"]}`
	if err := os.WriteFile(cpath, []byte(connector), 0o600); err != nil {
		t.Fatal(err)
	}

	calls := stubLogout(t, nil)
	if err := handler.Unstage(context.Background(), &UnstageRequest{VolumeID: testVolumeID, StagingPath: staging}); err != nil {
		t.Fatalf("Unstage() error = %v", err)
	}
	if len(*calls) != 1 || (*calls)[0].IQN != "iqn.2000-01.io.truenas:pvc-abc" {
		t.Errorf("logouts = %+v, want one from the connector file's target", *calls)
	}
}

// A raw block volume has no staging mount, so without a connector file its session
// is found by the target name the controller gave the volume.
func TestCleanupISCSISession_NoConnectorLogsOutByTargetName(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeSysfs(t)
	fs.session(1, testIQN+"d", "10.0.0.1")
	fs.session(2, testIQN, "10.0.0.1")
	calls := stubLogout(t, nil)

	handler := &ISCSIHandler{log: logr.Discard()}
	if err := handler.cleanupISCSISession(testVolumeID); err != nil {
		t.Fatalf("cleanupISCSISession() error = %v", err)
	}
	if len(*calls) != 1 || (*calls)[0].IQN != testIQN {
		t.Errorf("logouts = %+v, want one from %s", *calls, testIQN)
	}
}

func TestCleanupISCSISession_NoConnectorReportsFailedLogout(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeSysfs(t)
	fs.session(2, testIQN, "10.0.0.1")
	stubLogout(t, syscall.EIO)

	handler := &ISCSIHandler{log: logr.Discard()}
	if err := handler.cleanupISCSISession(testVolumeID); err == nil {
		t.Error("cleanupISCSISession() should report the failed logout")
	}
}
