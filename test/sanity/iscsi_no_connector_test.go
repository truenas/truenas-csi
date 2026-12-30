package sanity

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/truenas/truenas-csi/pkg/driver"
)

// The tests in this file stage iSCSI volumes and then delete their connector files,
// as an upgrade from a driver version that kept those files inside the container
// does, and check that the node operations that read them still work. Requires
// root, for example:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run 'WithoutConnector' -test.v
const (
	// hostConnectorDir is where the node plugin keeps its connector files.
	hostConnectorDir = "/var/lib/truenas-csi/connectors"

	// hostISCSISessionDir lists the host's iSCSI sessions, one directory each with
	// the session's target in targetname.
	hostISCSISessionDir = "/sys/class/iscsi_session"

	// logoutWait bounds how long a session may take to disappear after unstage.
	logoutWait = 10 * time.Second

	// The size test volumes are created at, and the size the expansion test grows
	// one to.
	testVolumeBytes     = 1 << 30
	expandedVolumeBytes = 2 << 30
)

// Unstage must log the node out of the volume's target: before it found the target
// by name, it unmounted the volume and reported success while the node stayed
// logged in. Covers a filesystem volume and a raw block volume, which has nothing
// mounted at its staging path.
func TestISCSIUnstageWithoutConnectorLogsOut(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)

	mode := &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}
	tests := []struct {
		name       string
		capability *csi.VolumeCapability
	}{
		{"filesystem", &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: mode,
		}},
		{"block", &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
			AccessMode: mode,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := stageISCSIVolume(t, cc, nc, "sanity-iscsi-noconnector-"+tt.name, filepath.Join(tmpDir, tt.name), tt.capability)
			removeConnectorFiles(t, v.iqn)

			if _, err := nc.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: v.id, StagingTargetPath: v.stagingPath}); err != nil {
				t.Fatalf("NodeUnstageVolume: %v", err)
			}
			deadline := time.Now().Add(logoutWait)
			for loggedInTo(v.iqn) {
				if time.Now().After(deadline) {
					t.Fatalf("still logged in to %s after NodeUnstageVolume reported success", v.iqn)
				}
				time.Sleep(200 * time.Millisecond)
			}
			t.Logf("unstaged without a connector file and logged out of %s", v.iqn)
		})
	}
}

// A raw block volume that is already staged is published again without being
// staged again, as for a second pod on the node. Publishing read the device only
// from the connector file and failed without one.
func TestISCSIBlockVolumeWithoutConnectorPublishes(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)
	blockCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	v := stageISCSIVolume(t, cc, nc, "sanity-iscsi-noconnector-publish", filepath.Join(tmpDir, "staging"), blockCap)

	publishISCSIVolume(t, nc, v, filepath.Join(tmpDir, "first-pod"))
	removeConnectorFiles(t, v.iqn)
	second := filepath.Join(tmpDir, "second-pod")
	publishISCSIVolume(t, nc, v, second)

	fi, err := os.Stat(second)
	if err != nil || fi.Mode()&os.ModeDevice == 0 {
		t.Fatalf("%s is not a block device: %v, %v", second, fi, err)
	}
	if !connectorFileNames(v.iqn) {
		t.Errorf("no connector file names %s after publishing; it should have been written back", v.iqn)
	}
	t.Logf("published without a connector file, and the file was written back")
}

// A filesystem volume is grown after its connector file is gone. Expansion read the
// device only from that file, and without it reported success while leaving the
// filesystem its old size.
func TestISCSIFilesystemVolumeWithoutConnectorExpands(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)
	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	v := stageISCSIVolume(t, cc, nc, "sanity-iscsi-noconnector-expand", filepath.Join(tmpDir, "staging"), mountCap)
	target := filepath.Join(tmpDir, "pod")
	publishISCSIVolume(t, nc, v, target)
	before := filesystemBytes(t, target)
	removeConnectorFiles(t, v.iqn)

	tctx := context.Background()
	capacity := &csi.CapacityRange{RequiredBytes: expandedVolumeBytes}
	if _, err := cc.ControllerExpandVolume(tctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: v.id, CapacityRange: capacity, VolumeCapability: mountCap,
	}); err != nil {
		t.Fatalf("ControllerExpandVolume: %v", err)
	}
	if _, err := nc.NodeExpandVolume(tctx, &csi.NodeExpandVolumeRequest{
		VolumeId: v.id, VolumePath: target, StagingTargetPath: v.stagingPath,
		CapacityRange: capacity, VolumeCapability: mountCap,
	}); err != nil {
		t.Fatalf("NodeExpandVolume: %v", err)
	}

	// Filesystem overhead keeps the size a little under the volume's.
	after := filesystemBytes(t, target)
	if after < before+(expandedVolumeBytes-testVolumeBytes)/2 {
		t.Fatalf("filesystem is %d bytes after NodeExpandVolume reported success, was %d: it did not grow", after, before)
	}
	t.Logf("filesystem grew from %d to %d bytes without a connector file", before, after)
}

// startISCSITestDriver runs the driver in this process and returns clients for it
// and a scratch directory, all removed when the test ends. It skips the test
// unless TrueNAS and an iSCSI portal are configured and the test runs as root.
func startISCSITestDriver(t *testing.T) (csi.ControllerClient, csi.NodeClient, string) {
	t.Helper()
	if os.Getenv("TRUENAS_URL") == "" {
		t.Skip("Skipping iSCSI test: TRUENAS_URL not set")
	}
	if os.Getenv("TRUENAS_ISCSI_PORTAL") == "" {
		t.Skip("Skipping iSCSI test: TRUENAS_ISCSI_PORTAL not set")
	}
	if os.Geteuid() != 0 {
		t.Skip("Skipping iSCSI test: requires root privileges")
	}

	tmpDir, err := os.MkdirTemp("", "csi-iscsi-noconnector-")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	endpoint := filepath.Join(tmpDir, "csi.sock")
	drv, err := driver.NewDriver(buildTestConfig(endpoint))
	if err != nil {
		t.Fatalf("Failed to create driver: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = drv.Run(ctx) }()
	if err := waitForSocket(endpoint, driverStartTimeout); err != nil {
		cancel()
		t.Fatalf("Driver failed to start: %v", err)
	}
	conn, err := grpc.NewClient("unix://"+endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		t.Fatalf("Failed to dial driver: %v", err)
	}
	// Registered first, so it runs after every volume's cleanup.
	t.Cleanup(func() {
		conn.Close()
		drv.Stop()
		cancel()
		os.RemoveAll(tmpDir)
	})
	return csi.NewControllerClient(conn), csi.NewNodeClient(conn), tmpDir
}

// iscsiTestVolume is a volume a test created, published to this node and staged.
type iscsiTestVolume struct {
	id, iqn, stagingPath          string
	capability                    *csi.VolumeCapability
	publishContext, volumeContext map[string]string
}

// stageISCSIVolume creates an iSCSI volume, publishes it to this node and stages it
// at stagingPath, after applying each of adjust to the published volume. Whatever
// the test leaves behind is cleaned up when it ends, by hand where the driver does
// not, so a failure leaves no mount, no session to block DeleteVolume, and no
// volume.
func stageISCSIVolume(t *testing.T, cc csi.ControllerClient, nc csi.NodeClient, name, stagingPath string, capability *csi.VolumeCapability, adjust ...func(*iscsiTestVolume)) *iscsiTestVolume {
	t.Helper()
	return stageISCSIVolumeFrom(t, cc, nc, name, stagingPath, capability, nil, nil, adjust...)
}

// stageISCSIVolumeFrom is stageISCSIVolume for a volume created from source (nil
// for an empty one), with the StorageClass parameters params on top of the
// protocol.
func stageISCSIVolumeFrom(t *testing.T, cc csi.ControllerClient, nc csi.NodeClient, name, stagingPath string, capability *csi.VolumeCapability, source *csi.VolumeContentSource, params map[string]string, adjust ...func(*iscsiTestVolume)) *iscsiTestVolume {
	t.Helper()
	tctx := context.Background()

	ni, err := nc.NodeGetInfo(tctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}
	parameters := map[string]string{"protocol": "iscsi"}
	for k, v := range params {
		parameters[k] = v
	}
	cv, err := cc.CreateVolume(tctx, &csi.CreateVolumeRequest{
		Name:                name,
		CapacityRange:       &csi.CapacityRange{RequiredBytes: testVolumeBytes},
		VolumeCapabilities:  []*csi.VolumeCapability{capability},
		Parameters:          parameters,
		VolumeContentSource: source,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v := &iscsiTestVolume{id: cv.Volume.VolumeId, stagingPath: stagingPath, capability: capability, volumeContext: cv.Volume.VolumeContext}
	t.Cleanup(func() {
		if _, err := cc.DeleteVolume(tctx, &csi.DeleteVolumeRequest{VolumeId: v.id}); err != nil {
			t.Errorf("DeleteVolume: %v", err)
		}
	})

	cp, err := cc.ControllerPublishVolume(tctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: v.id, NodeId: ni.NodeId, VolumeCapability: capability, VolumeContext: v.volumeContext,
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	t.Cleanup(func() {
		_, _ = cc.ControllerUnpublishVolume(tctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: v.id, NodeId: ni.NodeId})
	})
	v.publishContext = cp.PublishContext
	v.iqn = cp.PublishContext[driver.PublishContextTargetIQN]
	for _, a := range adjust {
		a(v)
	}

	if _, err := nc.NodeStageVolume(tctx, &csi.NodeStageVolumeRequest{
		VolumeId: v.id, StagingTargetPath: stagingPath, VolumeCapability: capability,
		PublishContext: v.publishContext, VolumeContext: v.volumeContext,
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	t.Cleanup(func() {
		_, _ = nc.NodeUnstageVolume(tctx, &csi.NodeUnstageVolumeRequest{VolumeId: v.id, StagingTargetPath: stagingPath})
		_ = exec.Command("umount", stagingPath).Run()
		if loggedInTo(v.iqn) {
			if out, err := exec.Command("iscsiadm", "-m", "node", "-T", v.iqn, "-u").CombinedOutput(); err != nil {
				t.Errorf("logging out of %s by hand: %v: %s", v.iqn, err, out)
			}
		}
		// A failed unstage leaves the node record as well.
		_ = exec.Command("iscsiadm", "-m", "node", "-T", v.iqn, "-o", "delete").Run()
	})

	if !loggedInTo(v.iqn) {
		t.Fatalf("not logged in to %s after NodeStageVolume", v.iqn)
	}
	return v
}

// publishISCSIVolume publishes the staged volume at target, unpublished when the
// test ends.
func publishISCSIVolume(t *testing.T, nc csi.NodeClient, v *iscsiTestVolume, target string) {
	t.Helper()
	tctx := context.Background()
	if _, err := nc.NodePublishVolume(tctx, &csi.NodePublishVolumeRequest{
		VolumeId: v.id, StagingTargetPath: v.stagingPath, TargetPath: target, VolumeCapability: v.capability,
		PublishContext: v.publishContext, VolumeContext: v.volumeContext,
	}); err != nil {
		t.Fatalf("NodePublishVolume at %s: %v", target, err)
	}
	t.Cleanup(func() {
		_, _ = nc.NodeUnpublishVolume(tctx, &csi.NodeUnpublishVolumeRequest{VolumeId: v.id, TargetPath: target})
		_ = exec.Command("umount", target).Run()
	})
}

// filesystemBytes returns the size of the filesystem mounted at path.
func filesystemBytes(t *testing.T, path string) uint64 {
	t.Helper()
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		t.Fatalf("statfs %s: %v", path, err)
	}
	return st.Blocks * uint64(st.Bsize)
}

// loggedInTo reports whether the host has a session to the target iqn.
func loggedInTo(iqn string) bool {
	entries, err := os.ReadDir(hostISCSISessionDir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(hostISCSISessionDir, e.Name(), "targetname"))
		if err == nil && strings.TrimSpace(string(data)) == iqn {
			return true
		}
	}
	return false
}

// connectorFiles returns the connector files that name the target iqn.
func connectorFiles(iqn string) []string {
	entries, err := os.ReadDir(hostConnectorDir)
	if err != nil {
		return nil
	}
	var files []string
	for _, e := range entries {
		path := filepath.Join(hostConnectorDir, e.Name())
		if data, err := os.ReadFile(path); err == nil && strings.Contains(string(data), iqn) {
			files = append(files, path)
		}
	}
	return files
}

// connectorFileNames reports whether a connector file names the target iqn.
func connectorFileNames(iqn string) bool {
	return len(connectorFiles(iqn)) > 0
}

// removeConnectorFiles deletes the connector files that name the target iqn.
func removeConnectorFiles(t *testing.T, iqn string) {
	t.Helper()
	files := connectorFiles(iqn)
	if len(files) == 0 {
		t.Fatalf("no connector file names %s", iqn)
	}
	for _, path := range files {
		if err := os.Remove(path); err != nil {
			t.Fatalf("removing connector file %s: %v", path, err)
		}
	}
}
