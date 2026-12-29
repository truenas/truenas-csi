package sanity

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/truenas/truenas-csi/pkg/driver"
)

const (
	// hostConnectorDir is where the node plugin keeps its connector files.
	hostConnectorDir = "/var/lib/truenas-csi/connectors"

	// hostISCSISessionDir lists the host's iSCSI sessions, one directory each with
	// the session's target in targetname.
	hostISCSISessionDir = "/sys/class/iscsi_session"

	// logoutWait bounds how long a session may take to disappear after unstage.
	logoutWait = 10 * time.Second
)

// TestISCSIUnstageWithoutConnectorLogsOut stages iSCSI volumes, deletes their
// connector files as a driver upgrade from a version that kept them inside the
// container does, and unstages them. Unstage must log the node out of the volume's
// target: before it found the target by name, it unmounted the volume and reported
// success while the node stayed logged in. Covers a filesystem volume and a raw
// block volume, which has nothing mounted at its staging path. Requires root:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run '^TestISCSIUnstageWithoutConnectorLogsOut$' -test.v
func TestISCSIUnstageWithoutConnectorLogsOut(t *testing.T) {
	if os.Getenv("TRUENAS_URL") == "" {
		t.Skip("Skipping iSCSI unstage test: TRUENAS_URL not set")
	}
	if os.Getenv("TRUENAS_ISCSI_PORTAL") == "" {
		t.Skip("Skipping iSCSI unstage test: TRUENAS_ISCSI_PORTAL not set")
	}
	if os.Geteuid() != 0 {
		t.Skip("Skipping iSCSI unstage test: requires root privileges")
	}

	tmpDir, err := os.MkdirTemp("", "csi-iscsi-unstage-")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	endpoint := filepath.Join(tmpDir, "csi.sock")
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
			unstageWithoutConnector(t, cc, nc, "sanity-iscsi-noconnector-"+tt.name, filepath.Join(tmpDir, tt.name), tt.capability)
		})
	}
}

func unstageWithoutConnector(t *testing.T, cc csi.ControllerClient, nc csi.NodeClient, name, stagingPath string, capability *csi.VolumeCapability) {
	tctx := context.Background()

	ni, err := nc.NodeGetInfo(tctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}
	cv, err := cc.CreateVolume(tctx, &csi.CreateVolumeRequest{
		Name:               name,
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapabilities: []*csi.VolumeCapability{capability},
		Parameters:         map[string]string{"protocol": "iscsi"},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volID := cv.Volume.VolumeId
	defer func() {
		if _, err := cc.DeleteVolume(tctx, &csi.DeleteVolumeRequest{VolumeId: volID}); err != nil {
			t.Errorf("DeleteVolume: %v", err)
		}
	}()

	cp, err := cc.ControllerPublishVolume(tctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: volID, NodeId: ni.NodeId, VolumeCapability: capability, VolumeContext: cv.Volume.VolumeContext,
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	defer func() {
		_, _ = cc.ControllerUnpublishVolume(tctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: volID, NodeId: ni.NodeId})
	}()
	iqn := cp.PublishContext[driver.PublishContextTargetIQN]

	if _, err := nc.NodeStageVolume(tctx, &csi.NodeStageVolumeRequest{
		VolumeId: volID, StagingTargetPath: stagingPath, VolumeCapability: capability,
		PublishContext: cp.PublishContext, VolumeContext: cv.Volume.VolumeContext,
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	// Whatever unstage leaves behind is cleaned up by hand, so a failure leaves no
	// session to block DeleteVolume and no mount on the host.
	defer func() {
		_ = exec.Command("umount", stagingPath).Run()
		if loggedInTo(iqn) {
			if out, err := exec.Command("iscsiadm", "-m", "node", "-T", iqn, "-u").CombinedOutput(); err != nil {
				t.Errorf("logging out of %s by hand: %v: %s", iqn, err, out)
			}
		}
	}()

	if !loggedInTo(iqn) {
		t.Fatalf("not logged in to %s after NodeStageVolume", iqn)
	}
	removeConnectorFiles(t, iqn)

	if _, err := nc.NodeUnstageVolume(tctx, &csi.NodeUnstageVolumeRequest{VolumeId: volID, StagingTargetPath: stagingPath}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	deadline := time.Now().Add(logoutWait)
	for loggedInTo(iqn) {
		if time.Now().After(deadline) {
			t.Fatalf("still logged in to %s after NodeUnstageVolume reported success", iqn)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("unstaged without a connector file and logged out of %s", iqn)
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

// removeConnectorFiles deletes the connector files that name the target iqn.
func removeConnectorFiles(t *testing.T, iqn string) {
	t.Helper()
	entries, err := os.ReadDir(hostConnectorDir)
	if err != nil {
		t.Fatalf("listing connector files: %v", err)
	}
	removed := 0
	for _, e := range entries {
		path := filepath.Join(hostConnectorDir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil || !strings.Contains(string(data), iqn) {
			continue
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("removing connector file %s: %v", path, err)
		}
		removed++
	}
	if removed == 0 {
		t.Fatalf("no connector file names %s", iqn)
	}
}
