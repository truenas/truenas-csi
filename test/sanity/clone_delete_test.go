package sanity

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2/textlogger"

	"github.com/truenas/truenas-csi/pkg/client"
	"github.com/truenas/truenas-csi/pkg/driver"
)

// Deleting a volume that others were cloned or restored from must not take them
// along. TrueNAS 26 and later destroy a dataset's clones with a recursive delete,
// which DeleteVolume used, so deleting a PVC destroyed every PVC cloned or restored
// from it. It is refused until they are gone. Controller calls only, so no root:
//
//	env TRUENAS_URL=... bin/sanity.test -test.run 'ClonedFromIt' -test.v
func TestDeleteVolumeKeepsVolumesClonedFromIt(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	ctx := context.Background()

	for _, protocol := range []string{driver.ProtocolNFS, driver.ProtocolISCSI} {
		t.Run(protocol, func(t *testing.T) {
			src := createTestVolume(t, cc, "sanity-cloned-src-"+protocol, protocol, nil)
			clone := createTestVolume(t, cc, "sanity-cloned-clone-"+protocol, protocol, &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: src}},
			})
			snap, err := cc.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: src, Name: "sanity-cloned-snap-" + protocol})
			if err != nil {
				t.Fatalf("CreateSnapshot: %v", err)
			}
			t.Cleanup(func() {
				_, _ = cc.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap.Snapshot.SnapshotId})
			})
			restored := createTestVolume(t, cc, "sanity-cloned-restored-"+protocol, protocol, &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snap.Snapshot.SnapshotId}},
			})

			_, err = cc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: src})
			if status.Code(err) != codes.FailedPrecondition {
				t.Errorf("DeleteVolume of the source = %v, want FailedPrecondition", err)
			}
			for _, v := range []string{src, clone, restored} {
				if _, err := tc.GetDataset(ctx, v); err != nil {
					t.Errorf("%s is gone after DeleteVolume of the source: %v", v, err)
				}
			}
			if t.Failed() {
				return
			}
			t.Logf("refused: %v", err)

			// Once they are gone, the source is deleted.
			for _, v := range []string{restored, clone, src} {
				if _, err := cc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: v}); err != nil {
					t.Fatalf("DeleteVolume(%s): %v", v, err)
				}
			}
			if _, err := tc.GetDataset(ctx, src); !errors.Is(err, client.ErrNotFound) {
				t.Errorf("source after DeleteVolume: %v, want not found", err)
			}
		})
	}
}

// startControllerTestDriver runs the driver in this process and returns a
// controller client for it and a TrueNAS client, all closed when the test ends.
// Skips the test unless TrueNAS is configured.
func startControllerTestDriver(t *testing.T) (csi.ControllerClient, *client.Client) {
	t.Helper()
	if os.Getenv("TRUENAS_URL") == "" {
		t.Skip("Skipping: TRUENAS_URL not set")
	}

	tmpDir := t.TempDir()
	endpoint := filepath.Join(tmpDir, "csi.sock")
	config := buildTestConfig(endpoint)
	// The node service needs root for its connector directory.
	config.Mode = driver.DriverModeController
	drv, err := driver.NewDriver(config)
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

	tc := client.New(client.Config{
		URL:                os.Getenv("TRUENAS_URL"),
		APIKey:             os.Getenv("TRUENAS_API_KEY"),
		Username:           os.Getenv("TRUENAS_API_USER"),
		InsecureSkipVerify: os.Getenv("TRUENAS_INSECURE_SKIP_VERIFY") == "true",
		Logger:             textlogger.NewLogger(textlogger.NewConfig()),
	})
	if err := tc.Connect(ctx); err != nil {
		cancel()
		t.Fatalf("Failed to connect to TrueNAS: %v", err)
	}
	// Registered first, so it runs after every volume's cleanup.
	t.Cleanup(func() {
		_ = tc.Close()
		conn.Close()
		drv.Stop()
		cancel()
	})
	return csi.NewControllerClient(conn), tc
}

// createTestVolume creates a 1 GiB volume of protocol from source (nil for an
// empty one) and returns its ID. It is deleted when the test ends.
func createTestVolume(t *testing.T, cc csi.ControllerClient, name, protocol string, source *csi.VolumeContentSource) string {
	t.Helper()
	ctx := context.Background()
	cv, err := cc.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:          name,
		CapacityRange: &csi.CapacityRange{RequiredBytes: testVolumeBytes},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
		Parameters:          map[string]string{"protocol": protocol},
		VolumeContentSource: source,
	})
	if err != nil {
		t.Fatalf("CreateVolume(%s): %v", name, err)
	}
	id := cv.Volume.VolumeId
	t.Cleanup(func() {
		_, _ = cc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id})
	})
	return id
}
