package sanity

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/driver"
)

const (
	// unreachableTrueNASURL is an address nothing answers on (TEST-NET-1, kept for
	// documentation), standing in for a TrueNAS that is down.
	unreachableTrueNASURL = "wss://192.0.2.1"

	// How long a driver may take to start while TrueNAS is unreachable: a node
	// plugin does not wait for it at all, a controller waits a bounded while.
	nodeStartBound       = 5 * time.Second
	controllerStartBound = 30 * time.Second
)

// TestDriverServesWhileTrueNASIsUnreachable stages and publishes a volume, then
// starts a node plugin and a controller against a TrueNAS that is unreachable.
// Both must start and serve: the node plugin unpublishes and unstages the volume,
// as it must during an outage for the volumes of pods that are gone, and the
// controller fails a call that needs TrueNAS as Unavailable. Before, neither
// started until TrueNAS was back. Requires root:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run '^TestDriverServesWhileTrueNASIsUnreachable$' -test.v
func TestDriverServesWhileTrueNASIsUnreachable(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)
	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	v := stageISCSIVolume(t, cc, nc, "sanity-iscsi-outage", filepath.Join(tmpDir, "staging"), mountCap)
	target := filepath.Join(tmpDir, "pod")
	publishISCSIVolume(t, nc, v, target)
	tctx := context.Background()

	nodeConfig := buildTestConfig(filepath.Join(tmpDir, "node.sock"))
	nodeConfig.Mode = driver.DriverModeNode
	nodeConfig.TrueNASURL = unreachableTrueNASURL
	node := startDriverWithin(t, nodeConfig, nodeStartBound)
	assertReady(t, node)

	outageNode := csi.NewNodeClient(node)
	if _, err := outageNode.NodeUnpublishVolume(tctx, &csi.NodeUnpublishVolumeRequest{VolumeId: v.id, TargetPath: target}); err != nil {
		t.Fatalf("NodeUnpublishVolume with TrueNAS unreachable: %v", err)
	}
	if _, err := outageNode.NodeUnstageVolume(tctx, &csi.NodeUnstageVolumeRequest{VolumeId: v.id, StagingTargetPath: v.stagingPath}); err != nil {
		t.Fatalf("NodeUnstageVolume with TrueNAS unreachable: %v", err)
	}
	if loggedInTo(v.iqn) {
		t.Errorf("still logged in to %s after NodeUnstageVolume", v.iqn)
	}
	t.Logf("node plugin started and unstaged %s with TrueNAS unreachable", v.id)

	controllerConfig := buildTestConfig(filepath.Join(tmpDir, "controller.sock"))
	controllerConfig.Mode = driver.DriverModeController
	controllerConfig.TrueNASURL = unreachableTrueNASURL
	controller := startDriverWithin(t, controllerConfig, controllerStartBound)
	assertReady(t, controller)

	ctx, cancel := context.WithTimeout(tctx, controllerStartBound)
	defer cancel()
	_, err := csi.NewControllerClient(controller).CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "sanity-outage-unreachable",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: testVolumeBytes},
		VolumeCapabilities: []*csi.VolumeCapability{mountCap},
		Parameters:         map[string]string{"protocol": "nfs"},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateVolume with TrueNAS unreachable = %v, want Unavailable", err)
	}
	t.Logf("controller started with TrueNAS unreachable and answered CreateVolume with %v", err)
}

// startDriverWithin runs a driver with config in this process and returns a
// connection to it, all stopped when the test ends. The test fails if NewDriver
// takes longer than bound.
func startDriverWithin(t *testing.T, config *driver.DriverConfig, bound time.Duration) *grpc.ClientConn {
	t.Helper()
	type result struct {
		d   *driver.Driver
		err error
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		d, err := driver.NewDriver(config)
		done <- result{d, err}
	}()
	var r result
	select {
	case r = <-done:
	case <-time.After(bound):
		t.Fatalf("NewDriver(%s) did not return within %s with TrueNAS unreachable", config.Mode, bound)
	}
	if r.err != nil {
		t.Fatalf("NewDriver(%s): %v", config.Mode, r.err)
	}
	t.Logf("NewDriver(%s) returned in %s with TrueNAS unreachable", config.Mode, time.Since(start).Round(time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = r.d.Run(ctx) }()
	if err := waitForSocket(strings.TrimPrefix(config.Endpoint, "unix://"), driverStartTimeout); err != nil {
		cancel()
		t.Fatalf("driver (%s) did not serve: %v", config.Mode, err)
	}
	conn, err := grpc.NewClient(config.Endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		t.Fatalf("Failed to dial driver: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		r.d.Stop()
		cancel()
	})
	return conn
}

// assertReady fails the test unless the driver behind conn reports ready.
func assertReady(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	resp, err := csi.NewIdentityClient(conn).Probe(context.Background(), &csi.ProbeRequest{})
	if err != nil || !resp.GetReady().GetValue() {
		t.Fatalf("Probe() = %v, %v, want ready", resp, err)
	}
}
