package sanity

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/mount-utils"
)

// A node that kept its session to an iSCSI volume can still have the volume's
// filesystem mounted from an earlier use, here as a pod's mount that outlived the
// staging mount. That filesystem's view of the volume is out of date once another
// node has written to it, and mounting the disk again would reuse it, so staging
// is refused until the mount is gone. Requires root, for example:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run 'MountedOnTheNode' -test.v
func TestISCSIStageRefusesADiskMountedOnTheNode(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)
	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	v := stageISCSIVolume(t, cc, nc, "sanity-iscsi-mounted-disk", filepath.Join(tmpDir, "staging"), mountCap)

	leftover := filepath.Join(tmpDir, "leftover-pod")
	if err := os.MkdirAll(leftover, 0o750); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("mount", "--bind", v.stagingPath, leftover).CombinedOutput(); err != nil {
		t.Fatalf("bind-mounting the staging path at %s: %v: %s", leftover, err, out)
	}
	t.Cleanup(func() { _ = exec.Command("umount", leftover).Run() })
	if out, err := exec.Command("umount", v.stagingPath).CombinedOutput(); err != nil {
		t.Fatalf("unmounting the staging path: %v: %s", err, out)
	}

	tctx := context.Background()
	stage := &csi.NodeStageVolumeRequest{
		VolumeId: v.id, StagingTargetPath: v.stagingPath, VolumeCapability: mountCap,
		PublishContext: v.publishContext, VolumeContext: v.volumeContext,
	}
	_, err := nc.NodeStageVolume(tctx, stage)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), leftover) {
		t.Fatalf("NodeStageVolume with the disk still mounted at %s = %v, want FailedPrecondition naming that path", leftover, err)
	}
	if mountedAt(t, v.stagingPath) {
		t.Errorf("the refused stage mounted the disk at %s", v.stagingPath)
	}
	t.Logf("refused: %v", err)

	// Once the left-behind mount is gone, staging goes ahead.
	if out, err := exec.Command("umount", leftover).CombinedOutput(); err != nil {
		t.Fatalf("unmounting %s: %v: %s", leftover, err, out)
	}
	if _, err := nc.NodeStageVolume(tctx, stage); err != nil {
		t.Fatalf("NodeStageVolume after the left-behind mount is gone: %v", err)
	}
	if !mountedAt(t, v.stagingPath) {
		t.Errorf("staged, but nothing is mounted at %s", v.stagingPath)
	}
}

// mountedAt reports whether something is mounted at path.
func mountedAt(t *testing.T, path string) bool {
	t.Helper()
	infos, err := mount.ParseMountInfo("/proc/self/mountinfo")
	if err != nil {
		t.Fatalf("listing mounts: %v", err)
	}
	return slices.ContainsFunc(infos, func(info mount.MountInfo) bool { return info.MountPoint == path })
}
