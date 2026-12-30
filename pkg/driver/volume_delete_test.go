package driver

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	clonedSourceVolume = "tank/pvc-src"
	clonedVolume       = "tank/pvc-clone"
	restoredVolume     = "tank/pvc-restored"

	// testVolumeSnapshot is named the way the external-snapshotter names the
	// snapshot of a VolumeSnapshot.
	testVolumeSnapshot = "snapshot-0b6c2d4e-1f3a-4b5c-8d9e-0a1b2c3d4e5f"
)

// seedVolumeDataset stores a volume's dataset as if CreateVolume had made it.
func seedVolumeDataset(f *fakeTrueNAS, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	pool, _, _ := strings.Cut(name, "/")
	f.records["pool.dataset"] = append(f.records["pool.dataset"], map[string]any{
		"id": name, "name": name, "pool": pool, "type": datasetTypeFilesystem,
	})
}

// datasetNames returns the names of the datasets in the fake.
func datasetNames(f *fakeTrueNAS) []string {
	var names []string
	for _, ds := range f.all("pool.dataset") {
		names = append(names, ds["name"].(string))
	}
	return names
}

// keptDeleted reports whether the dataset name is in the fake, marked deleted.
func keptDeleted(f *fakeTrueNAS, name string) bool {
	for _, ds := range f.all("pool.dataset") {
		if ds["name"] == name {
			props, _ := ds["user_properties"].(map[string]any)
			return props[volumeDeletedProperty] != nil
		}
	}
	return false
}

// nfsVolumeCapability is a single-node filesystem volume.
func nfsVolumeCapability() *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
}

// deleteVolumes deletes each volume, failing the test on an error.
func deleteVolumes(t *testing.T, s *ControllerServer, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := s.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatalf("DeleteVolume(%s) = %v", id, err)
		}
	}
}

// seedClonedSource stores clonedSourceVolume with clonedVolume cloned from it, the
// way CreateVolume clones a volume, and restoredVolume restored from one of its
// snapshots.
func seedClonedSource(t *testing.T, f *fakeTrueNAS, s *ControllerServer) {
	t.Helper()
	seedVolumeDataset(f, clonedSourceVolume)
	if err := s.cloneFromVolume(context.Background(), clonedVolume, clonedSourceVolume, clonedVolume); err != nil {
		t.Fatalf("cloneFromVolume() = %v", err)
	}
	seedSnapshot(f, clonedSourceVolume, "snap-1", restoredVolume)
}

// Deleting a volume that others were cloned or restored from succeeds and tears
// down its share, but keeps its dataset, marked deleted, so they keep their data:
// TrueNAS 26 and later destroy them along with a recursive delete. The dataset
// goes when the last of them does.
func TestDeleteVolume_KeepsAVolumeOthersWereClonedFrom(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedClonedSource(t, f, s)
	f.seed("sharing.nfs", map[string]any{"path": DefaultMountpoint + "/" + clonedSourceVolume})

	deleteVolumes(t, s, clonedSourceVolume)
	if !keptDeleted(f, clonedSourceVolume) {
		t.Fatalf("source is not kept marked deleted; datasets: %v", datasetNames(f))
	}
	for _, name := range []string{clonedVolume, restoredVolume} {
		if !slices.Contains(datasetNames(f), name) {
			t.Errorf("%s is gone after deleting its source", name)
		}
	}
	if len(f.all("sharing.nfs")) != 0 {
		t.Error("the deleted volume's NFS share is still there")
	}

	deleteVolumes(t, s, clonedVolume)
	if !keptDeleted(f, clonedSourceVolume) {
		t.Fatal("source deleted while a volume restored from it remains")
	}
	deleteVolumes(t, s, restoredVolume)
	if left := datasetNames(f); len(left) != 0 {
		t.Errorf("datasets left after deleting the last volume cloned from the source: %v", left)
	}
}

// A deleted volume's VolumeSnapshots stay usable, as the CSI spec asks: the
// dataset is kept, out of ListVolumes and under a name CreateVolume will not reuse,
// until the last VolumeSnapshot is deleted. Snapshots its snapshot task took do not
// keep it, and go with it.
func TestDeleteVolume_KeepsAVolumeWithVolumeSnapshots(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	s.driver.defaultPool = "tank"
	s.driver.volumeCaps = []*csi.VolumeCapability_AccessMode{{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}
	f.seed("pool", map[string]any{"name": "tank"})
	ctx := context.Background()
	seedVolumeDataset(f, clonedSourceVolume)
	volumeSnapshot := seedSnapshot(f, clonedSourceVolume, testVolumeSnapshot, "")
	seedSnapshot(f, clonedSourceVolume, "auto-2026-12-30_00-00", "")

	deleteVolumes(t, s, clonedSourceVolume)
	if !keptDeleted(f, clonedSourceVolume) {
		t.Fatalf("volume with a VolumeSnapshot is not kept; datasets: %v", datasetNames(f))
	}
	list, err := s.ListVolumes(ctx, &csi.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes() = %v", err)
	}
	for _, e := range list.Entries {
		if e.Volume.VolumeId == clonedSourceVolume {
			t.Error("ListVolumes lists the deleted volume")
		}
	}
	_, err = s.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "pvc-src",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: minVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{nfsVolumeCapability()},
		Parameters:         map[string]string{paramProtocol: ProtocolNFS, paramPool: "tank"},
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateVolume() with the deleted volume's name = %v, want AlreadyExists", err)
	}

	if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: volumeSnapshot}); err != nil {
		t.Fatalf("DeleteSnapshot() = %v", err)
	}
	if left := datasetNames(f); len(left) != 0 {
		t.Errorf("datasets left after deleting the last VolumeSnapshot: %v", left)
	}
	if left := f.all("pool.snapshot"); len(left) != 0 {
		t.Errorf("snapshots left: %v", left)
	}
}

// A volume with no VolumeSnapshots and nothing cloned from it is deleted at once,
// with its other snapshots.
func TestDeleteVolume_DeletesAVolumeNothingNeeds(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedVolumeDataset(f, clonedSourceVolume)
	seedSnapshot(f, clonedSourceVolume, "auto-2026-12-30_00-00", "")
	seedSnapshot(f, clonedSourceVolume, "snapshot-not-a-uid", "")

	deleteVolumes(t, s, clonedSourceVolume)
	if left := datasetNames(f); len(left) != 0 {
		t.Errorf("datasets left: %v", left)
	}
}

// A VolumeSnapshot deleted while a volume restored from it exists waits for that
// volume, and so does its deleted volume.
func TestDeleteSnapshot_RestoredVolumeKeepsADeletedVolume(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	ctx := context.Background()
	seedVolumeDataset(f, clonedSourceVolume)
	volumeSnapshot := seedSnapshot(f, clonedSourceVolume, testVolumeSnapshot, restoredVolume)

	deleteVolumes(t, s, clonedSourceVolume)
	if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: volumeSnapshot}); err != nil {
		t.Fatalf("DeleteSnapshot() = %v", err)
	}
	if !keptDeleted(f, clonedSourceVolume) {
		t.Fatalf("deleted volume gone while a volume restored from its snapshot remains; datasets: %v", datasetNames(f))
	}

	deleteVolumes(t, s, restoredVolume)
	if left := datasetNames(f); len(left) != 0 {
		t.Errorf("datasets left after deleting the restored volume: %v", left)
	}
}

// Deleted volumes wait for each other down a chain of clones, and go together
// once the last thing that needs them does.
func TestDeleteVolume_ChainOfDeletedVolumes(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	ctx := context.Background()
	seedVolumeDataset(f, clonedSourceVolume)
	if err := s.cloneFromVolume(ctx, clonedVolume, clonedSourceVolume, clonedVolume); err != nil {
		t.Fatalf("cloneFromVolume() = %v", err)
	}
	volumeSnapshot := seedSnapshot(f, clonedVolume, testVolumeSnapshot, "")

	deleteVolumes(t, s, clonedSourceVolume, clonedVolume)
	if !keptDeleted(f, clonedSourceVolume) || !keptDeleted(f, clonedVolume) {
		t.Fatalf("not both kept; datasets: %v", datasetNames(f))
	}
	if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: volumeSnapshot}); err != nil {
		t.Fatalf("DeleteSnapshot() = %v", err)
	}
	if left := datasetNames(f); len(left) != 0 {
		t.Errorf("datasets left after the last VolumeSnapshot down the chain: %v", left)
	}
}

// Deleting a clone leaves the volume it was cloned from alone while that volume is
// still in use.
func TestDeleteVolume_CloneLeavesItsLiveSourceAlone(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedClonedSource(t, f, s)

	deleteVolumes(t, s, clonedVolume, restoredVolume)
	if names := datasetNames(f); !slices.Equal(names, []string{clonedSourceVolume}) || keptDeleted(f, clonedSourceVolume) {
		t.Errorf("datasets after deleting the clones: %v (source marked: %v), want just the source, unmarked", names, keptDeleted(f, clonedSourceVolume))
	}
}

// The startup sweep waits for a clone in progress before it looks at deleted
// volumes.
func TestSweepDeletedVolumes_WaitsForACloneInProgress(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()

	s.cloneSnapshotMu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.sweepDeletedVolumes(context.Background())
	}()
	time.Sleep(200 * time.Millisecond)
	queried := len(f.callsTo("pool.dataset.query"))
	s.cloneSnapshotMu.RUnlock()
	<-done

	if queried != 0 {
		t.Error("sweep looked for deleted volumes while a clone was in progress")
	}
}

// Deleting a kept volume again tears nothing down again, and keeps it while it is
// still needed.
func TestDeleteVolume_AgainOnAKeptVolume(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedClonedSource(t, f, s)
	deleteVolumes(t, s, clonedSourceVolume)
	before := len(f.callsTo("sharing.nfs.query"))

	deleteVolumes(t, s, clonedSourceVolume)
	if !keptDeleted(f, clonedSourceVolume) {
		t.Error("kept volume gone after a second delete while still needed")
	}
	if len(f.callsTo("sharing.nfs.query")) != before {
		t.Error("second delete tore the volume down again")
	}
}

// The startup sweep deletes deleted volumes nothing needs any more, as an
// interrupted delete can leave them, and keeps the rest.
func TestSweepDeletedVolumes(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	ctx := context.Background()
	seedVolumeDataset(f, "tank/pvc-orphan")
	seedClonedSource(t, f, s)
	for _, name := range []string{"tank/pvc-orphan", clonedSourceVolume} {
		if err := s.driver.Client().SetDatasetUserProperty(ctx, name, volumeDeletedProperty, "2026-12-30T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}

	s.sweepDeletedVolumes(ctx)
	names := datasetNames(f)
	if slices.Contains(names, "tank/pvc-orphan") {
		t.Error("deleted volume nothing needs is still there")
	}
	if !keptDeleted(f, clonedSourceVolume) {
		t.Error("deleted volume still needed was deleted")
	}
}

// A clone in progress holds the lock for reading, so the delete waits for it and
// then sees the clone, keeping the volume.
func TestDeleteOrKeepVolumeDataset_WaitsForACloneInProgress(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedVolumeDataset(f, clonedSourceVolume)

	s.cloneSnapshotMu.RLock()
	done := make(chan error, 1)
	go func() {
		done <- s.deleteOrKeepVolumeDataset(context.Background(), clonedSourceVolume, clonedSourceVolume)
	}()
	time.Sleep(200 * time.Millisecond)
	called := len(f.callsTo("pool.dataset.get_instance")) + len(f.callsTo("pool.dataset.query"))
	// The clone the reader was making lands before it lets go.
	seedSnapshot(f, clonedSourceVolume, "snap-1", restoredVolume)
	s.cloneSnapshotMu.RUnlock()

	if called != 0 {
		t.Error("delete looked at the volume while a clone was in progress")
	}
	if err := <-done; err != nil {
		t.Fatalf("deleteOrKeepVolumeDataset() = %v", err)
	}
	if !keptDeleted(f, clonedSourceVolume) {
		t.Errorf("volume with the clone made meanwhile not kept; datasets: %v", datasetNames(f))
	}
}

// When the check for what still needs the volume fails, the volume is neither
// deleted nor marked.
func TestDeleteVolume_LeftAloneWhenTheCheckFails(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedClonedSource(t, f, s)
	f.mu.Lock()
	f.fail["pool.dataset.query"] = true
	f.mu.Unlock()

	if _, err := s.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: clonedSourceVolume}); err == nil {
		t.Fatal("DeleteVolume() = nil with the check failing, want an error")
	}
	if len(datasetNames(f)) != 3 || keptDeleted(f, clonedSourceVolume) {
		t.Errorf("datasets after DeleteVolume: %v (source marked: %v), want all three, unmarked", datasetNames(f), keptDeleted(f, clonedSourceVolume))
	}
}

// Restoring from a snapshot waits while a delete is between its check and its
// delete, so the delete cannot take the new volume along.
func TestRestoreFromSnapshot_WaitsForADeleteInProgress(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedVolumeDataset(f, clonedSourceVolume)
	snapshot := seedSnapshot(f, clonedSourceVolume, "snap-1", "")

	s.cloneSnapshotMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = s.createVolumeFromSource(context.Background(), &csi.CreateVolumeRequest{
			Name:          "pvc-restored",
			CapacityRange: &csi.CapacityRange{RequiredBytes: minVolumeSize},
			VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapshot},
			}},
		}, restoredVolume, restoredVolume, ProtocolNFS, map[string]string{})
	}()

	time.Sleep(200 * time.Millisecond)
	cloned := len(f.callsTo("pool.snapshot.clone"))
	s.cloneSnapshotMu.Unlock()
	if cloned != 0 {
		t.Errorf("snapshot cloned while a delete held the lock")
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("restore did not finish after the lock was released")
	}
	if len(f.callsTo("pool.snapshot.clone")) != 1 {
		t.Errorf("snapshot not cloned once the lock was released")
	}
}

// Volumes whose names only start with the volume's name, and their clones, are
// not the volume's.
func TestDeleteVolume_OtherVolumesClonesDoNotCount(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedVolumeDataset(f, clonedSourceVolume)
	seedVolumeDataset(f, clonedSourceVolume+"-other")
	seedSnapshot(f, clonedSourceVolume+"-other", "snap-1", restoredVolume)

	deleteVolumes(t, s, clonedSourceVolume)
	if names := datasetNames(f); slices.Contains(names, clonedSourceVolume) || len(names) != 2 {
		t.Errorf("datasets after DeleteVolume: %v, want just the other volume and its clone", names)
	}
}

// Only the names the external-snapshotter gives VolumeSnapshots count as
// VolumeSnapshots.
func TestVolumeSnapshotName(t *testing.T) {
	for name, want := range map[string]bool{
		testVolumeSnapshot:                               true,
		"snapshot-0b6c2d4e-1f3a-4b5c-8d9e-0a1b2c":        false,
		"auto-2026-12-30_00-00":                          false,
		cloneSnapshotPrefix + "tank-pvc-x-1":             false,
		"xsnapshot-0b6c2d4e-1f3a-4b5c-8d9e-0a1b2c3d4e5f": false,
	} {
		if got := volumeSnapshotName.MatchString(name); got != want {
			t.Errorf("volumeSnapshotName.MatchString(%q) = %v, want %v", name, got, want)
		}
	}
}
