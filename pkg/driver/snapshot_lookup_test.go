package driver

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// seedFilesystem stores a filesystem dataset for volumeID, as CreateVolume would.
func seedFilesystem(f *fakeTrueNAS, volumeID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records["pool.dataset"] = append(f.records["pool.dataset"], map[string]any{
		"id": volumeID, "name": volumeID, "type": datasetTypeFilesystem,
	})
}

// snapshotQueries returns the filters and options of every snapshot query the fake
// received, as JSON.
func snapshotQueries(t *testing.T, f *fakeTrueNAS) []string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var queries []string
	for _, call := range f.calls {
		if call.method != "pool.snapshot.query" {
			continue
		}
		params, err := json.Marshal(call.params)
		if err != nil {
			t.Fatal(err)
		}
		queries = append(queries, string(params))
	}
	return queries
}

func calledMethod(f *fakeTrueNAS, method string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, call := range f.calls {
		if call.method == method {
			return true
		}
	}
	return false
}

// Searching every snapshot for the name read all their properties on TrueNAS 25.10,
// which took longer than the snapshotter waits once a system had thousands of
// snapshots. CreateSnapshot may only look a snapshot up by ID, and search by name
// asking for names only.
func TestCreateSnapshot_LooksUpByIDAndNamesOnly(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedFilesystem(f, "tank/pvc-a")

	resp, err := s.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{SourceVolumeId: "tank/pvc-a", Name: "snapshot-1"})
	if err != nil {
		t.Fatalf("CreateSnapshot() = %v", err)
	}
	if got := resp.GetSnapshot().GetSnapshotId(); got != "tank/pvc-a@snapshot-1" {
		t.Errorf("snapshot ID = %s, want tank/pvc-a@snapshot-1", got)
	}
	if got := snapshotState(f, "tank/pvc-a@snapshot-1"); got != "live" {
		t.Errorf("snapshot is %s, want created", got)
	}

	want := []string{
		`[[["id","=","tank/pvc-a@snapshot-1"]],{}]`,
		`[[["name","$","@snapshot-1"]],{"select":["name"]}]`,
	}
	got := snapshotQueries(t, f)
	if len(got) != len(want) {
		t.Fatalf("snapshot queries = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("snapshot query %d = %s, want %s", i, got[i], want[i])
		}
	}
}

func TestCreateSnapshot_ReturnsTheSnapshotOnRetry(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedFilesystem(f, "tank/pvc-a")
	id := seedSnapshot(f, "tank/pvc-a", "snapshot-1", "")

	resp, err := s.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{SourceVolumeId: "tank/pvc-a", Name: "snapshot-1"})
	if err != nil {
		t.Fatalf("CreateSnapshot() = %v", err)
	}
	if got := resp.GetSnapshot().GetSnapshotId(); got != id {
		t.Errorf("snapshot ID = %s, want the existing %s", got, id)
	}
	if calledMethod(f, "pool.snapshot.create") {
		t.Error("CreateSnapshot() created the snapshot again")
	}
}

// CSI requires a snapshot name to be unique across volumes.
func TestCreateSnapshot_NameTakenOnAnotherVolume(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedFilesystem(f, "tank/pvc-a")
	seedFilesystem(f, "tank/pvc-b")
	seedSnapshot(f, "tank/pvc-b", "snapshot-1", "")

	_, err := s.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{SourceVolumeId: "tank/pvc-a", Name: "snapshot-1"})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateSnapshot() = %v, want AlreadyExists", err)
	}
	if calledMethod(f, "pool.snapshot.create") {
		t.Error("CreateSnapshot() created a snapshot whose name another volume has")
	}
}

// A lookup that fails says nothing about whether the snapshot exists, so it must
// not be taken as "it does not".
func TestCreateSnapshot_ReportsAFailedLookup(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	seedFilesystem(f, "tank/pvc-a")
	f.fail["pool.snapshot.query"] = true

	_, err := s.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{SourceVolumeId: "tank/pvc-a", Name: "snapshot-1"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("CreateSnapshot() = %v, want Internal", err)
	}
	if calledMethod(f, "pool.snapshot.create") {
		t.Error("CreateSnapshot() created a snapshot after its lookup failed")
	}
}

func TestListSnapshots_BySnapshotID(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	id := seedSnapshot(f, "tank/pvc-a", "snapshot-1", "")
	seedSnapshot(f, "tank/pvc-a", "snapshot-2", "")

	listed, err := s.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{SnapshotId: id})
	if err != nil {
		t.Fatalf("ListSnapshots() = %v", err)
	}
	entries := listed.GetEntries()
	if len(entries) != 1 || entries[0].GetSnapshot().GetSnapshotId() != id || entries[0].GetSnapshot().GetSourceVolumeId() != "tank/pvc-a" {
		t.Fatalf("ListSnapshots(%s) = %v, want just it, from tank/pvc-a", id, entries)
	}

	listed, err = s.ListSnapshots(context.Background(), &csi.ListSnapshotsRequest{SnapshotId: "tank/pvc-a@missing"})
	if err != nil {
		t.Fatalf("ListSnapshots() = %v", err)
	}
	if len(listed.GetEntries()) != 0 {
		t.Errorf("ListSnapshots() of a missing snapshot = %v, want none", listed.GetEntries())
	}
}
