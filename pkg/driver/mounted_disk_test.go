package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/mount-utils"
)

// leftoverPodMount is a pod's mount of a volume that a node kept after the volume
// moved to another node.
const leftoverPodMount = "/var/lib/kubelet/pods/0b6c/volumes/kubernetes.io~csi/pvc-abc/mount"

// fakeDiskMounts stands in for the node's mounts: the disk at each path in mounts
// is mounted at the points listed for it, and no other disk is mounted. Restored
// automatically at test cleanup.
func fakeDiskMounts(t *testing.T, mounts map[string][]string) {
	t.Helper()
	orig := diskMountPoints
	diskMountPoints = func(devicePath string) ([]string, error) { return mounts[devicePath], nil }
	t.Cleanup(func() { diskMountPoints = orig })
}

// installWithSession installs the stand-in iscsiadm with a session to
// connectTestIQN already up, as one an earlier use of the volume left.
func installWithSession(t *testing.T) {
	t.Helper()
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
	f.install(t)
	if err := os.WriteFile(filepath.Join(f.dir, "session"), []byte("tcp: [1] 10.0.0.1:3260,1 "+connectTestIQN+" (non-flash)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// assertRefusedForMount checks that err refuses the disk for being mounted at
// leftoverPodMount, and that the refused stage wrote no connector file to dir.
func assertRefusedForMount(t *testing.T, err error, dir string) {
	t.Helper()
	var mounted *diskMountedError
	if !errors.As(err, &mounted) {
		t.Fatalf("Stage() = %v, want the disk refused for being mounted", err)
	}
	if !slices.Equal(mounted.mountPoints, []string{leftoverPodMount}) || !strings.Contains(err.Error(), leftoverPodMount) {
		t.Errorf("refusal names %v (%q), want %s", mounted.mountPoints, err, leftoverPodMount)
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Errorf("refused stage wrote %d connector file(s)", len(files))
	}
}

// Every mount of the disk's filesystem carries the disk's number, bind mounts such
// as a pod's included; mounts of other disks do not.
func TestMountPointsOf(t *testing.T) {
	const staging = "/var/lib/kubelet/plugins/kubernetes.io/csi/csi.truenas.io/abc/globalmount"
	infos := []mount.MountInfo{
		{Major: 8, Minor: 16, MountPoint: staging},
		{Major: 8, Minor: 32, MountPoint: "/other-disk"},
		{Major: 65, Minor: 16, MountPoint: "/other-major"},
		{Major: 8, Minor: 16, MountPoint: leftoverPodMount},
	}
	if got, want := mountPointsOf(infos, 8, 16), []string{staging, leftoverPodMount}; !slices.Equal(got, want) {
		t.Errorf("mountPointsOf(8:16) = %v, want %v", got, want)
	}
	if got := mountPointsOf(infos, 8, 48); len(got) != 0 {
		t.Errorf("mountPointsOf(8:48) = %v, want none", got)
	}
}

// The number is the one the kernel lists for the disk in sysfs, and anything that
// is not a block device is refused.
func TestBlockDeviceNumber(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-disk")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{file, "/dev/null", filepath.Join(t.TempDir(), "missing")} {
		if major, minor, err := blockDeviceNumber(path); err == nil {
			t.Errorf("blockDeviceNumber(%s) = %d:%d, want an error", path, major, minor)
		}
	}

	const sysClassBlock = "/sys/class/block"
	entries, _ := os.ReadDir(sysClassBlock)
	checked := 0
	for _, e := range entries {
		dev, err := os.ReadFile(filepath.Join(sysClassBlock, e.Name(), "dev"))
		if err != nil {
			continue
		}
		path := filepath.Join("/dev", e.Name())
		if _, err := os.Stat(path); err != nil {
			continue
		}
		major, minor, err := blockDeviceNumber(path)
		if err != nil {
			t.Fatalf("blockDeviceNumber(%s) = %v", path, err)
		}
		if got, want := fmt.Sprintf("%d:%d", major, minor), strings.TrimSpace(string(dev)); got != want {
			t.Errorf("blockDeviceNumber(%s) = %s, want %s", path, got, want)
		}
		checked++
	}
	if checked == 0 {
		t.Log("no block device here to compare with sysfs")
	}
}

// On the machine running the tests, a disk with a mounted filesystem is found at
// its mount point.
func TestDiskMountPoints_FindsAMountedDisk(t *testing.T) {
	infos, err := mount.ParseMountInfo(procMountInfo)
	if err != nil {
		t.Skipf("cannot list the mounts here: %v", err)
	}
	for _, info := range infos {
		if info.FsType != DefaultFSType && info.FsType != fsTypeXFS {
			continue
		}
		if _, _, err := blockDeviceNumber(info.Source); err != nil {
			continue
		}
		points, err := diskMountPoints(info.Source)
		if err != nil {
			t.Fatalf("diskMountPoints(%s) = %v", info.Source, err)
		}
		if !slices.Contains(points, info.MountPoint) {
			t.Errorf("diskMountPoints(%s) = %v, want it to include %s", info.Source, points, info.MountPoint)
		}
		return
	}
	t.Skip("no filesystem on a disk is mounted here")
}

// A node that kept its session to the volume can still have the volume's
// filesystem mounted from an earlier use. That filesystem's view of the volume is
// out of date once another node has written to it, and mounting the disk again
// would reuse it, so staging refuses the disk before using it.
func TestStage_RefusesADiskMountedOnTheNode(t *testing.T) {
	dir := useTempConnectorDir(t)
	installWithSession(t)
	fakeStagedSession(t)
	fakeDiskMounts(t, map[string][]string{filepath.Join(iscsiDevDir, stageTestDisk): {leftoverPodMount}})

	_, err := (&ISCSIHandler{log: logr.Discard()}).Stage(context.Background(), &StageRequest{
		VolumeID:    "tank/pvc-abc",
		StagingPath: filepath.Join(t.TempDir(), "staging"),
		PublishContext: map[string]string{
			PublishContextTargetPortal: connectTestPortal,
			PublishContextTargetIQN:    connectTestIQN,
			PublishContextLUN:          "0",
		},
		IsBlockVolume: true,
	})
	assertRefusedForMount(t, err, dir)
}

// NVMe-oF refuses a disk mounted on the node the same way.
func TestNVMeStage_RefusesADiskMountedOnTheNode(t *testing.T) {
	const subnqn = "nqn.2011-06.com.truenas:uuid:abc:csi-tank-pvc-abc"
	dir := useTempConnectorDir(t)
	fakeNVMeSysBlock(t, map[string]fakeBlockDev{"nvme1n1": {subnqn, "1024"}})
	fakeNVMeSysfs(t, map[string]map[string]string{"nvme1": {nvmeSysSubsysNQN: subnqn, "nvme1n1": ""}})
	dev := t.TempDir()
	if err := os.WriteFile(filepath.Join(dev, "nvme1n1"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	origDev, origExec := nvmeDevDir, nvmeExecCommand
	nvmeDevDir = dev
	nvmeExecCommand = func(ctx context.Context, name string, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "true")
	}
	t.Cleanup(func() { nvmeDevDir, nvmeExecCommand = origDev, origExec })
	fakeDiskMounts(t, map[string][]string{filepath.Join(dev, "nvme1n1"): {leftoverPodMount}})

	_, err := (&NVMeOFHandler{log: logr.Discard()}).Stage(context.Background(), &StageRequest{
		VolumeID:    "tank/pvc-abc",
		StagingPath: filepath.Join(t.TempDir(), "staging"),
		PublishContext: map[string]string{
			PublishContextNVMeSubNQN:    subnqn,
			PublishContextNVMePortAddr:  "10.0.0.1",
			PublishContextNVMePortSvcID: "4420",
		},
		IsBlockVolume: true,
	})
	assertRefusedForMount(t, err, dir)
}

// NodeStageVolume reports the refusal as FAILED_PRECONDITION, the spec's code for a
// single-node volume still in use, and mounts nothing.
func TestNodeStageVolume_DiskMountedIsFailedPrecondition(t *testing.T) {
	useTempConnectorDir(t)
	installWithSession(t)
	fakeStagedSession(t)
	fakeDiskMounts(t, map[string][]string{filepath.Join(iscsiDevDir, stageTestDisk): {leftoverPodMount}})
	ns, fake := newTestNodeServer(t, nil)

	req := stageRequest("tank/pvc-abc", stagingDir(t))
	req.PublishContext = map[string]string{
		PublishContextProtocol:     ProtocolISCSI,
		PublishContextTargetPortal: connectTestPortal,
		PublishContextTargetIQN:    connectTestIQN,
		PublishContextLUN:          "0",
	}
	_, err := ns.NodeStageVolume(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), leftoverPodMount) {
		t.Fatalf("NodeStageVolume() = %v, want FailedPrecondition naming %s", err, leftoverPodMount)
	}
	for _, action := range fake.GetLog() {
		if action.Action == mount.FakeActionMount {
			t.Errorf("mounted %s at %s despite the refusal", action.Source, action.Target)
		}
	}
}
