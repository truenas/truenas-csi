package driver

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"
	"k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"
)

// fakeNVMeSysfs is a scratch tree standing in for /sys/class/nvme and
// /sys/class/block.
type fakeNVMeSysfs struct {
	t     *testing.T
	class string
	block string
}

// useFakeNVMeSysfs points the NVMe sysfs directories at an empty scratch tree for
// the duration of a test.
func useFakeNVMeSysfs(t *testing.T) *fakeNVMeSysfs {
	t.Helper()
	root := t.TempDir()
	origClass, origBlock := nvmeSysClassDir, nvmeSysBlockDir
	nvmeSysClassDir = filepath.Join(root, "class", "nvme")
	nvmeSysBlockDir = filepath.Join(root, "class", "block")
	t.Cleanup(func() { nvmeSysClassDir, nvmeSysBlockDir = origClass, origBlock })
	return &fakeNVMeSysfs{t: t, class: nvmeSysClassDir, block: nvmeSysBlockDir}
}

func (f *fakeNVMeSysfs) write(path, content string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content+"\n"), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

// controller adds controller name, reached over transport, to subsystem nqn.
func (f *fakeNVMeSysfs) controller(name, transport, nqn string) {
	f.write(filepath.Join(f.class, name, "transport"), transport)
	f.write(filepath.Join(f.class, name, "subsysnqn"), nqn)
}

// namespace adds block device name in subsystem nqn.
func (f *fakeNVMeSysfs) namespace(name, nqn string) {
	f.write(filepath.Join(f.block, name, "device", "subsysnqn"), nqn)
}

// mockNVMeExecResult is mockNVMeExec with a choice of outcome: every command fails
// when fail is set.
func mockNVMeExecResult(t *testing.T, fail bool) *[]recordedCmd {
	t.Helper()
	var calls []recordedCmd
	orig := nvmeExecCommand
	nvmeExecCommand = func(ctx context.Context, name string, args ...string) *exec.Cmd {
		calls = append(calls, recordedCmd{name: name, args: args})
		if fail {
			return exec.CommandContext(ctx, "false")
		}
		return exec.CommandContext(ctx, "true")
	}
	t.Cleanup(func() { nvmeExecCommand = orig })
	return &calls
}

// disconnects returns the subsystem NQN of every `nvme disconnect -n` call.
func disconnects(calls []recordedCmd) []string {
	var nqns []string
	for _, c := range calls {
		if c.name == "nvme" && len(c.args) == 3 && c.args[0] == "disconnect" && c.args[1] == "-n" {
			nqns = append(nqns, c.args[2])
		}
	}
	return nqns
}

const (
	testNVMeVolumeID = "tank/pvc-abc"
	testSubNQN       = "nqn.2011-06.com.truenas:uuid:1234:csi-tank-pvc-abc"
)

func TestNVMeSubsysNQNForDevice(t *testing.T) {
	t.Run("fabrics namespace", func(t *testing.T) {
		fs := useFakeNVMeSysfs(t)
		fs.controller("nvme1", "tcp", testSubNQN)
		fs.namespace("nvme1n1", testSubNQN)

		got, err := nvmeSubsysNQNForDevice("/dev/nvme1n1")
		if err != nil || got != testSubNQN {
			t.Errorf("nvmeSubsysNQNForDevice() = %q, %v, want %q", got, err, testSubNQN)
		}
	})

	t.Run("local PCIe namespace is refused", func(t *testing.T) {
		fs := useFakeNVMeSysfs(t)
		const local = "nqn.2014.08.org.nvmexpress:144d144dS000000000000 Samsung SSD"
		fs.controller("nvme0", "pcie", local)
		fs.namespace("nvme0n1", local)

		if got, err := nvmeSubsysNQNForDevice("/dev/nvme0n1"); err == nil {
			t.Errorf("nvmeSubsysNQNForDevice() = %q, want an error", got)
		}
	})

	t.Run("unknown device", func(t *testing.T) {
		useFakeNVMeSysfs(t)
		if got, err := nvmeSubsysNQNForDevice("/dev/nvme9n1"); err == nil {
			t.Errorf("nvmeSubsysNQNForDevice() = %q, want an error", got)
		}
	})
}

func TestNVMeSubsysNQNByName(t *testing.T) {
	name := makeNVMeSubsysName(testNVMeVolumeID)

	t.Run("finds the volume's subsystem and no other", func(t *testing.T) {
		fs := useFakeNVMeSysfs(t)
		fs.controller("nvme1", "tcp", testSubNQN+"d") // pvc-abcd, a different volume
		fs.controller("nvme2", "tcp", testSubNQN)

		got, err := nvmeSubsysNQNByName(name)
		if err != nil || got != testSubNQN {
			t.Errorf("nvmeSubsysNQNByName() = %q, %v, want %q", got, err, testSubNQN)
		}
	})

	t.Run("multipath controllers of one subsystem", func(t *testing.T) {
		fs := useFakeNVMeSysfs(t)
		fs.controller("nvme1", "tcp", testSubNQN)
		fs.controller("nvme2", "tcp", testSubNQN)

		got, err := nvmeSubsysNQNByName(name)
		if err != nil || got != testSubNQN {
			t.Errorf("nvmeSubsysNQNByName() = %q, %v, want %q", got, err, testSubNQN)
		}
	})

	t.Run("PCIe controllers are never matched", func(t *testing.T) {
		fs := useFakeNVMeSysfs(t)
		fs.controller("nvme0", "pcie", testSubNQN)

		if got, err := nvmeSubsysNQNByName(name); err != nil || got != "" {
			t.Errorf("nvmeSubsysNQNByName() = %q, %v, want \"\", nil", got, err)
		}
	})

	t.Run("no NVMe controllers", func(t *testing.T) {
		useFakeNVMeSysfs(t)
		if got, err := nvmeSubsysNQNByName(name); err != nil || got != "" {
			t.Errorf("nvmeSubsysNQNByName() = %q, %v, want \"\", nil", got, err)
		}
	})

	t.Run("same name under two basenqns is refused", func(t *testing.T) {
		fs := useFakeNVMeSysfs(t)
		fs.controller("nvme1", "tcp", testSubNQN)
		fs.controller("nvme2", "tcp", "nqn.2000-01.io.example:"+name)

		if got, err := nvmeSubsysNQNByName(name); err == nil {
			t.Errorf("nvmeSubsysNQNByName() = %q, want an error", got)
		}
	})
}

// newTestNVMeHandler returns an NVMeOFHandler whose staging path is a real
// directory mounted from device in a fake mount table.
func newTestNVMeHandler(t *testing.T, device string) (*NVMeOFHandler, *mount.FakeMounter, string) {
	t.Helper()
	// The fake mounter compares mount paths after resolving symlinks.
	staging, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fake := mount.NewFakeMounter([]mount.MountPoint{{Device: device, Path: staging, Type: "ext4"}})
	handler := &NVMeOFHandler{mounter: &mount.SafeFormatAndMount{Interface: fake, Exec: utilexec.New()}, log: logr.Discard()}
	return handler, fake, staging
}

// A volume whose connector file was lost is unstaged. The staging mount is the only
// record of its device, so the subsystem must be read before the unmount, and
// disconnected after it.
func TestNVMeUnstage_NoConnectorDisconnectsTheMountedDevicesSubsystem(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeNVMeSysfs(t)
	fs.controller("nvme1", "tcp", testSubNQN)
	fs.namespace("nvme1n1", testSubNQN)
	handler, fake, staging := newTestNVMeHandler(t, "/dev/nvme1n1")

	var unmountedFirst bool
	var calls []recordedCmd
	orig := nvmeExecCommand
	nvmeExecCommand = func(ctx context.Context, name string, args ...string) *exec.Cmd {
		unmountedFirst = len(fake.GetLog()) > 0
		calls = append(calls, recordedCmd{name: name, args: args})
		return exec.CommandContext(ctx, "true")
	}
	t.Cleanup(func() { nvmeExecCommand = orig })

	if err := handler.Unstage(context.Background(), &UnstageRequest{VolumeID: testNVMeVolumeID, StagingPath: staging}); err != nil {
		t.Fatalf("Unstage() error = %v", err)
	}
	if got := disconnects(calls); len(got) != 1 || got[0] != testSubNQN {
		t.Fatalf("disconnects = %v, want one from %s", got, testSubNQN)
	}
	if !unmountedFirst {
		t.Error("disconnected before unmounting the staging path")
	}
	if _, err := os.Stat(nvmeConnectorPath(testNVMeVolumeID)); !os.IsNotExist(err) {
		t.Errorf("recovered connector file should be removed after the disconnect, stat error: %v", err)
	}
}

// When the disconnect fails after the unmount, the retry has no mount to read the
// device from. The recovered connector file must carry the subsystem to it. The
// subsystem here does not carry the volume's name, so the lookup by name cannot
// stand in for the file.
func TestNVMeUnstage_RetryAfterFailedDisconnectStillDisconnects(t *testing.T) {
	useTempConnectorDir(t)
	const otherNQN = "nqn.2011-06.com.truenas:uuid:1234:imported-subsystem"
	fs := useFakeNVMeSysfs(t)
	fs.controller("nvme1", "tcp", otherNQN)
	fs.namespace("nvme1n1", otherNQN)
	handler, _, staging := newTestNVMeHandler(t, "/dev/nvme1n1")
	req := &UnstageRequest{VolumeID: testNVMeVolumeID, StagingPath: staging}

	failed := mockNVMeExecResult(t, true)
	if err := handler.Unstage(context.Background(), req); err == nil {
		t.Fatal("Unstage() should report the failed disconnect")
	}
	if got := disconnects(*failed); len(got) != 1 {
		t.Fatalf("disconnects = %v, want one attempt", got)
	}
	if _, err := os.Stat(nvmeConnectorPath(testNVMeVolumeID)); err != nil {
		t.Fatalf("recovered connector file should be kept after a failed disconnect: %v", err)
	}

	retried := mockNVMeExecResult(t, false)
	if err := handler.Unstage(context.Background(), req); err != nil {
		t.Fatalf("retried Unstage() error = %v", err)
	}
	if got := disconnects(*retried); len(got) != 1 || got[0] != otherNQN {
		t.Errorf("retried disconnects = %v, want one from %s", got, otherNQN)
	}
}

// A connector file, when there is one, stays the source of the subsystem.
func TestNVMeUnstage_ConnectorFileWins(t *testing.T) {
	useTempConnectorDir(t)
	const fileNQN = "nqn.2011-06.com.truenas:uuid:1234:from-the-file"
	fs := useFakeNVMeSysfs(t)
	fs.controller("nvme1", "tcp", fileNQN)
	handler, _, staging := newTestNVMeHandler(t, "/dev/nvme1n1") // no namespace entry: reading it would fail
	if err := os.WriteFile(nvmeConnectorPath(testNVMeVolumeID), []byte(`{"volumeID":"tank/pvc-abc","subnqn":"`+fileNQN+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	calls := mockNVMeExecResult(t, false)
	if err := handler.Unstage(context.Background(), &UnstageRequest{VolumeID: testNVMeVolumeID, StagingPath: staging}); err != nil {
		t.Fatalf("Unstage() error = %v", err)
	}
	if got := disconnects(*calls); len(got) != 1 || got[0] != fileNQN {
		t.Errorf("disconnects = %v, want one from the connector file's subsystem", got)
	}
}

// A raw block volume has no staging mount, so without a connector file its
// subsystem is found by the name the controller gave it.
func TestCleanupNVMeSession_NoConnectorDisconnectsByName(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeNVMeSysfs(t)
	fs.controller("nvme1", "tcp", testSubNQN+"d")
	fs.controller("nvme2", "tcp", testSubNQN)
	calls := mockNVMeExecResult(t, false)

	h := &NVMeOFHandler{log: logr.Discard()}
	if err := h.cleanupNVMeSession(context.Background(), testNVMeVolumeID); err != nil {
		t.Fatalf("cleanupNVMeSession() error = %v", err)
	}
	if got := disconnects(*calls); len(got) != 1 || got[0] != testSubNQN {
		t.Errorf("disconnects = %v, want one from %s", got, testSubNQN)
	}
}

func TestCleanupNVMeSession_NoConnectorReportsFailedDisconnect(t *testing.T) {
	useTempConnectorDir(t)
	fs := useFakeNVMeSysfs(t)
	fs.controller("nvme2", "tcp", testSubNQN)
	mockNVMeExecResult(t, true)

	h := &NVMeOFHandler{log: logr.Discard()}
	if err := h.cleanupNVMeSession(context.Background(), testNVMeVolumeID); err == nil {
		t.Error("cleanupNVMeSession() should report the failed disconnect")
	}
}

// No connector file and no subsystem of the volume's name means there is nothing to
// disconnect, which must not be an error: it is what a repeated unstage finds.
func TestCleanupNVMeSession_NoConnectorNoSubsystem(t *testing.T) {
	useTempConnectorDir(t)
	useFakeNVMeSysfs(t)
	calls := mockNVMeExecResult(t, false)

	h := &NVMeOFHandler{log: logr.Discard()}
	if err := h.cleanupNVMeSession(context.Background(), testNVMeVolumeID); err != nil {
		t.Errorf("cleanupNVMeSession() = %v, want nil", err)
	}
	if len(*calls) != 0 {
		t.Errorf("nvme calls = %v, want none", *calls)
	}
}
