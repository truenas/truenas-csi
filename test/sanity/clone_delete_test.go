package sanity

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/klog/v2/textlogger"

	"github.com/truenas/truenas-csi/pkg/client"
	"github.com/truenas/truenas-csi/pkg/driver"
)

// deletedVolumeProperty is the user property the driver marks the dataset of a
// deleted volume with while it is kept.
const deletedVolumeProperty = "truenas-csi:deleted"

// Deleting a volume that others were cloned or restored from, or that has
// VolumeSnapshots, succeeds, but keeps its dataset until the last of them goes.
// TrueNAS 26 and later destroy a dataset's clones with a recursive delete, which
// DeleteVolume used, so deleting a PVC destroyed every PVC cloned or restored from
// it, and on every version it destroyed its VolumeSnapshots. The CSI spec asks for
// a deleted volume's snapshots to stay listed and usable as sources. Controller
// calls only, so no root:
//
//	env TRUENAS_URL=... bin/sanity.test -test.run 'KeptForItsClones' -test.v
func TestDeletedVolumeIsKeptForItsClonesAndSnapshots(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	ctx := context.Background()

	for i, protocol := range []string{driver.ProtocolNFS, driver.ProtocolISCSI} {
		t.Run(protocol, func(t *testing.T) {
			src := createTestVolume(t, cc, "sanity-kept-src-"+protocol, protocol, nil)
			clone := createTestVolume(t, cc, "sanity-kept-clone-"+protocol, protocol, volumeSource(src))
			// Named the way the external-snapshotter names a VolumeSnapshot's.
			snap := createTestSnapshot(t, cc, src, fmt.Sprintf("snapshot-00000000-0000-4000-8000-%012d", i))
			restored := createTestVolume(t, cc, "sanity-kept-restored-"+protocol, protocol, snapshotSource(snap))

			deleteTestVolumes(t, cc, src)
			assertKept(t, tc, src)
			for _, v := range []string{clone, restored} {
				if _, err := tc.GetDataset(ctx, v); err != nil {
					t.Errorf("%s is gone after its source was deleted: %v", v, err)
				}
			}
			list, err := cc.ListVolumes(ctx, &csi.ListVolumesRequest{})
			if err != nil {
				t.Fatalf("ListVolumes: %v", err)
			}
			for _, e := range list.Entries {
				if e.Volume.VolumeId == src {
					t.Error("ListVolumes lists the deleted volume")
				}
			}

			// The VolumeSnapshot stays listed and usable as a source.
			snaps, err := cc.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SnapshotId: snap})
			if err != nil || len(snaps.Entries) != 1 {
				t.Errorf("ListSnapshots of the deleted volume's snapshot = %v, %v, want it listed", snaps, err)
			}
			restoredAfter := createTestVolume(t, cc, "sanity-kept-restored-after-"+protocol, protocol, snapshotSource(snap))

			// The source goes when the last thing that needs it does.
			deleteTestVolumes(t, cc, clone, restored)
			assertKept(t, tc, src)
			if _, err := cc.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap}); err != nil {
				t.Fatalf("DeleteSnapshot: %v", err)
			}
			assertKept(t, tc, src)
			deleteTestVolumes(t, cc, restoredAfter)
			if _, err := tc.GetDataset(ctx, src); !errors.Is(err, client.ErrNotFound) {
				t.Errorf("source after the last volume that needed it was deleted: %v, want not found", err)
			}
		})
	}
}

// assertKept fails the test unless the dataset of the deleted volume id is still
// there, marked deleted. It reads the dataset with a plain API call, so the test
// also builds against driver versions without deferred deletion.
func assertKept(t *testing.T, tc *client.Client, id string) {
	t.Helper()
	var ds map[string]any
	if err := tc.Call(context.Background(), "pool.dataset.get_instance", []any{id}, &ds); err != nil {
		t.Fatalf("deleted volume %s is gone while still needed: %v", id, err)
	}
	props, _ := ds["user_properties"].(map[string]any)
	if props[deletedVolumeProperty] == nil {
		t.Fatalf("deleted volume %s is not marked deleted", id)
	}
}

func volumeSource(id string) *csi.VolumeContentSource {
	return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: id}}}
}

func snapshotSource(id string) *csi.VolumeContentSource {
	return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: id}}}
}

// createTestSnapshot snapshots the volume src under name and returns the
// snapshot's ID. It is deleted when the test ends.
func createTestSnapshot(t *testing.T, cc csi.ControllerClient, src, name string) string {
	t.Helper()
	ctx := context.Background()
	snap, err := cc.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: src, Name: name})
	if err != nil {
		t.Fatalf("CreateSnapshot(%s): %v", name, err)
	}
	id := snap.Snapshot.SnapshotId
	t.Cleanup(func() { _, _ = cc.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: id}) })
	return id
}

// deleteTestVolumes deletes each volume, failing the test on an error.
func deleteTestVolumes(t *testing.T, cc csi.ControllerClient, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := cc.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatalf("DeleteVolume(%s): %v", id, err)
		}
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
// empty one), with the StorageClass parameters params on top of the protocol, and
// returns its ID. It is deleted when the test ends.
func createTestVolume(t *testing.T, cc csi.ControllerClient, name, protocol string, source *csi.VolumeContentSource, params ...map[string]string) string {
	t.Helper()
	id, err := tryCreateTestVolume(context.Background(), cc, name, protocol, source, params...)
	if err != nil {
		t.Fatalf("CreateVolume(%s): %v", name, err)
	}
	t.Cleanup(func() {
		_, _ = cc.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	})
	return id
}

// tryCreateTestVolume is createTestVolume's CreateVolume call, which it returns the
// error of rather than failing the test, and leaves to the caller to delete.
func tryCreateTestVolume(ctx context.Context, cc csi.ControllerClient, name, protocol string, source *csi.VolumeContentSource, params ...map[string]string) (string, error) {
	parameters := map[string]string{"protocol": protocol}
	for _, p := range params {
		for k, v := range p {
			parameters[k] = v
		}
	}
	cv, err := cc.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:          name,
		CapacityRange: &csi.CapacityRange{RequiredBytes: testVolumeBytes},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
		Parameters:          parameters,
		VolumeContentSource: source,
	})
	if err != nil {
		return "", err
	}
	return cv.Volume.VolumeId, nil
}
