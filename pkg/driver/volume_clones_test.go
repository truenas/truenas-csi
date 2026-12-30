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
)

// seedVolumeDataset stores a volume's dataset as if CreateVolume had made it.
func seedVolumeDataset(f *fakeTrueNAS, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records["pool.dataset"] = append(f.records["pool.dataset"], map[string]any{"id": name, "name": name, "type": datasetTypeFilesystem})
}

// datasetNames returns the names of the datasets in the fake.
func datasetNames(f *fakeTrueNAS) []string {
	var names []string
	for _, ds := range f.all("pool.dataset") {
		names = append(names, ds["name"].(string))
	}
	return names
}

// seedClonedSource stores clonedSourceVolume with clonedVolume cloned from it, the
// way CreateVolume clones a volume, and restoredVolume restored from one of its
// VolumeSnapshots.
func seedClonedSource(t *testing.T, f *fakeTrueNAS, s *ControllerServer) {
	t.Helper()
	seedVolumeDataset(f, clonedSourceVolume)
	if err := s.cloneFromVolume(context.Background(), clonedVolume, clonedSourceVolume, clonedVolume); err != nil {
		t.Fatalf("cloneFromVolume() = %v", err)
	}
	seedSnapshot(f, clonedSourceVolume, "snap-1", restoredVolume)
}

// Deleting a volume that others were cloned or restored from is refused while they
// exist, without touching anything, its NFS share included: TrueNAS 26 and later
// destroy them along with a recursive delete. Once they are gone, the delete goes
// through.
func TestDeleteVolume_RefusedWhileClonesExist(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	ctx := context.Background()
	seedClonedSource(t, f, s)
	f.seed("sharing.nfs", map[string]any{"path": DefaultMountpoint + "/" + clonedSourceVolume})

	_, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: clonedSourceVolume})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), clonedVolume) || !strings.Contains(err.Error(), restoredVolume) {
		t.Fatalf("DeleteVolume(source) = %v, want FailedPrecondition naming %s and %s", err, clonedVolume, restoredVolume)
	}
	for _, name := range []string{clonedSourceVolume, clonedVolume, restoredVolume} {
		if !slices.Contains(datasetNames(f), name) {
			t.Errorf("%s is gone after the refused delete; datasets: %v", name, datasetNames(f))
		}
	}
	if calls := f.callsTo("pool.dataset.delete"); len(calls) != 0 {
		t.Errorf("refused delete deleted datasets: %v", calls)
	}
	if len(f.all("sharing.nfs")) != 1 {
		t.Error("refused delete removed the volume's NFS share")
	}

	for _, name := range []string{clonedVolume, restoredVolume, clonedSourceVolume} {
		if _, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: name}); err != nil {
			t.Fatalf("DeleteVolume(%s) = %v", name, err)
		}
	}
	if left := datasetNames(f); len(left) != 0 {
		t.Errorf("datasets left after deleting all three: %v", left)
	}
}

// The delete checks again under the lock that keeps clones out, for a clone made
// after DeleteVolume's first check. One clone is enough to refuse.
func TestDeleteVolumeDataset_ChecksForClonesItself(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedVolumeDataset(f, clonedSourceVolume)
	seedSnapshot(f, clonedSourceVolume, "snap-1", restoredVolume)

	err := s.deleteVolumeDataset(context.Background(), clonedSourceVolume, clonedSourceVolume)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("deleteVolumeDataset() = %v, want FailedPrecondition", err)
	}
	if len(datasetNames(f)) != 2 {
		t.Errorf("datasets after the refused delete: %v, want both", datasetNames(f))
	}
}

// A clone in progress holds the lock for reading, so the delete waits for it and
// then sees the clone.
func TestDeleteVolumeDataset_WaitsForACloneInProgress(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedVolumeDataset(f, clonedSourceVolume)

	s.cloneSnapshotMu.RLock()
	done := make(chan error, 1)
	go func() { done <- s.deleteVolumeDataset(context.Background(), clonedSourceVolume, clonedSourceVolume) }()
	time.Sleep(200 * time.Millisecond)
	checked := len(f.callsTo("pool.dataset.query"))
	// The clone the reader was making lands before it lets go.
	seedSnapshot(f, clonedSourceVolume, "snap-1", restoredVolume)
	s.cloneSnapshotMu.RUnlock()

	if checked != 0 {
		t.Error("delete checked for clones while a clone was in progress")
	}
	if err := <-done; status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("deleteVolumeDataset() = %v, want FailedPrecondition for the clone made meanwhile", err)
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

	if _, err := s.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: clonedSourceVolume}); err != nil {
		t.Fatalf("DeleteVolume() = %v", err)
	}
	if names := datasetNames(f); slices.Contains(names, clonedSourceVolume) || len(names) != 2 {
		t.Errorf("datasets after DeleteVolume: %v, want just the other volume and its clone", names)
	}
}

// When the check for clones fails, the volume is not deleted blindly.
func TestDeleteVolume_KeptWhenTheCheckFails(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedClonedSource(t, f, s)
	f.mu.Lock()
	f.fail["pool.dataset.query"] = true
	f.mu.Unlock()

	if _, err := s.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: clonedSourceVolume}); err == nil {
		t.Fatal("DeleteVolume() = nil with the check for clones failing, want an error")
	}
	if len(datasetNames(f)) != 3 {
		t.Errorf("datasets after DeleteVolume: %v, want all three", datasetNames(f))
	}
}

// Restoring from a snapshot waits while a delete is between its check for clones
// and its delete, so the delete cannot take the new volume along.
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
