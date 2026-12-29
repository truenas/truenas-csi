package sanity

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/truenas/truenas-csi/pkg/driver"
)

// nfsMapAllUserEnv names an existing TrueNAS user, apps for one, for
// TestNFSMapAllVolumeIsWritable to squash all access to. nfsMapAllGroupEnv names
// its group, the user's name if unset.
const (
	nfsMapAllUserEnv  = "TRUENAS_TEST_NFS_MAPALL_USER"
	nfsMapAllGroupEnv = "TRUENAS_TEST_NFS_MAPALL_GROUP"
)

// TestNFSMapAllVolumeIsWritable provisions an NFS volume whose share squashes all
// access to a non-root account, mounts it, and writes to it, as root, which the
// share squashes to that account. ZFS creates a volume root:wheel 0755, so the
// write failed until the driver gave the root to that account. Requires root:
//
//	sudo env TRUENAS_TEST_NFS_MAPALL_USER=apps ... bin/sanity.test -test.run '^TestNFSMapAllVolumeIsWritable$' -test.v
func TestNFSMapAllVolumeIsWritable(t *testing.T) {
	if os.Getenv("TRUENAS_URL") == "" {
		t.Skip("Skipping NFS mapall test: TRUENAS_URL not set")
	}
	user := os.Getenv(nfsMapAllUserEnv)
	if user == "" {
		t.Skipf("Skipping NFS mapall test: set %s to an existing TrueNAS user", nfsMapAllUserEnv)
	}
	group := os.Getenv(nfsMapAllGroupEnv)
	if group == "" {
		group = user
	}
	if os.Geteuid() != 0 {
		t.Skip("Skipping NFS mapall test: requires root privileges")
	}

	tmpDir, err := os.MkdirTemp("", "csi-nfs-mapall-")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	endpoint := filepath.Join(tmpDir, "csi.sock")
	stagingPath := filepath.Join(tmpDir, "staging")
	targetPath := filepath.Join(tmpDir, "target")

	drv, err := driver.NewDriver(buildTestConfig(endpoint))
	if err != nil {
		t.Fatalf("Failed to create driver: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = drv.Run(ctx) }()
	if err := waitForSocket(endpoint, driverStartTimeout); err != nil {
		t.Fatalf("Driver failed to start: %v", err)
	}
	defer drv.Stop()

	conn, err := grpc.NewClient("unix://"+endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial driver: %v", err)
	}
	defer conn.Close()
	cc := csi.NewControllerClient(conn)
	nc := csi.NewNodeClient(conn)

	tctx := context.Background()
	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
	}

	ni, err := nc.NodeGetInfo(tctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}

	cv, err := cc.CreateVolume(tctx, &csi.CreateVolumeRequest{
		Name:               "sanity-nfs-mapall",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapabilities: []*csi.VolumeCapability{mountCap},
		Parameters:         map[string]string{"protocol": "nfs", "nfs.mapAllUser": user, "nfs.mapAllGroup": group},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volID := cv.Volume.VolumeId
	volCtx := cv.Volume.VolumeContext
	defer func() { _, _ = cc.DeleteVolume(tctx, &csi.DeleteVolumeRequest{VolumeId: volID}) }()

	cp, err := cc.ControllerPublishVolume(tctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: volID, NodeId: ni.NodeId, VolumeCapability: mountCap, VolumeContext: volCtx,
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	defer func() {
		_, _ = cc.ControllerUnpublishVolume(tctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: volID, NodeId: ni.NodeId})
	}()

	if _, err := nc.NodeStageVolume(tctx, &csi.NodeStageVolumeRequest{
		VolumeId: volID, StagingTargetPath: stagingPath, VolumeCapability: mountCap,
		PublishContext: cp.PublishContext, VolumeContext: volCtx,
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	defer func() {
		_, _ = nc.NodeUnstageVolume(tctx, &csi.NodeUnstageVolumeRequest{VolumeId: volID, StagingTargetPath: stagingPath})
	}()

	if _, err := nc.NodePublishVolume(tctx, &csi.NodePublishVolumeRequest{
		VolumeId: volID, StagingTargetPath: stagingPath, TargetPath: targetPath,
		VolumeCapability: mountCap, PublishContext: cp.PublishContext, VolumeContext: volCtx,
	}); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	defer func() {
		_, _ = nc.NodeUnpublishVolume(tctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: targetPath})
	}()

	if err := os.WriteFile(filepath.Join(targetPath, "written-as-"+user), []byte("ok\n"), 0o644); err != nil {
		t.Fatalf("writing to a volume whose share squashes all access to %s:%s: %v", user, group, err)
	}
	t.Logf("NFS volume squashed to %s:%s is writable", user, group)
}
