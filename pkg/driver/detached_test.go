package driver

import (
	"context"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/client"
)

const (
	detachedSource = "tank/pvc-src"
	detachedVolume = "tank/pvc-new"
	// detachedSourceSnapshot is a VolumeSnapshot of detachedSource.
	detachedSourceSnapshot = detachedSource + "@" + testVolumeSnapshot
)

// detachedController returns a fake TrueNAS holding the unencrypted pool tank and
// the volume detachedSource with the VolumeSnapshot detachedSourceSnapshot, and a
// controller using it.
func detachedController(t *testing.T) (*fakeTrueNAS, *ControllerServer) {
	t.Helper()
	f := newFakeTrueNAS(t)
	s := f.controller()
	s.driver.defaultPool = "tank"
	s.driver.volumeCaps = []*csi.VolumeCapability_AccessMode{{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}
	f.seed("pool", map[string]any{"name": "tank"})
	f.mu.Lock()
	f.records["pool.dataset"] = append(f.records["pool.dataset"], map[string]any{"id": "tank", "name": "tank", "pool": "tank", "type": datasetTypeFilesystem})
	f.mu.Unlock()
	seedVolumeDataset(f, detachedSource)
	seedSnapshot(f, detachedSource, testVolumeSnapshot, "")
	return f, s
}

// createDetached creates detachedVolume from source with the StorageClass
// parameters params, which ask for a detached volume.
func createDetached(ctx context.Context, s *ControllerServer, source *csi.VolumeContentSource, params map[string]string) error {
	parameters := map[string]string{paramProtocol: ProtocolNFS, paramPool: "tank"}
	for k, v := range params {
		parameters[k] = v
	}
	_, err := s.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:                "pvc-new",
		CapacityRange:       &csi.CapacityRange{RequiredBytes: minVolumeSize},
		VolumeCapabilities:  []*csi.VolumeCapability{nfsVolumeCapability()},
		Parameters:          parameters,
		VolumeContentSource: source,
	})
	return err
}

func fromSnapshot(id string) *csi.VolumeContentSource {
	return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: id}}}
}

func fromVolume(id string) *csi.VolumeContentSource {
	return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: id}}}
}

var (
	detachedFromSnapshots = map[string]string{paramDetachedVolumesFromSnapshots: "true"}
	detachedFromVolumes   = map[string]string{paramDetachedVolumesFromVolumes: "true"}
)

// copyArgs returns the arguments of every replication.run_onetime call.
func copyArgs(f *fakeTrueNAS) []map[string]any {
	var args []map[string]any
	for _, params := range f.callsTo("replication.run_onetime") {
		args = append(args, params[0].(map[string]any))
	}
	return args
}

// assertDetached checks that detachedVolume exists as a whole copy: under its own
// name, with no origin and no snapshots, and nothing left under the name it was
// received into.
func assertDetached(t *testing.T, f *fakeTrueNAS) {
	t.Helper()
	names := datasetNames(f)
	if !slices.Contains(names, detachedVolume) || slices.Contains(names, detachedCopyDataset(detachedVolume)) {
		t.Fatalf("datasets: %v, want %s and no partial copy", names, detachedVolume)
	}
	if ds := f.find("pool.dataset", detachedVolume); ds["origin"] != nil {
		t.Errorf("detached volume has origin %v", ds["origin"])
	}
	for _, snap := range f.all("pool.snapshot") {
		if snap["dataset"] == detachedVolume {
			t.Errorf("detached volume kept the snapshot %v", snap["id"])
		}
	}
	if n := len(f.callsTo("pool.snapshot.clone")); n != 0 {
		t.Errorf("%d clone calls for a detached volume", n)
	}
}

// A volume restored from a snapshot with detachedVolumesFromSnapshots is a copy
// made by a local one-time replication, sharing nothing with its source: deleting
// the source afterwards deletes it at once, as nothing depends on it.
func TestCreateVolume_DetachedFromSnapshot(t *testing.T) {
	f, s := detachedController(t)
	ctx := context.Background()

	if err := createDetached(ctx, s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots); err != nil {
		t.Fatalf("CreateVolume() = %v", err)
	}
	assertDetached(t, f)
	args := copyArgs(f)
	if len(args) != 1 {
		t.Fatalf("copies = %d, want 1", len(args))
	}
	want := map[string]any{
		"direction": "PUSH", "transport": "LOCAL", "target_dataset": detachedCopyDataset(detachedVolume),
		"name_regex": "^" + regexp.QuoteMeta(testVolumeSnapshot) + "$", "retention_policy": "NONE",
		"readonly": "IGNORE", "only_from_scratch": true, "properties": false, "recursive": false, "encryption": false,
	}
	for k, v := range want {
		if args[0][k] != v {
			t.Errorf("copy %s = %v, want %v", k, args[0][k], v)
		}
	}

	if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: detachedSourceSnapshot}); err != nil {
		t.Fatalf("DeleteSnapshot() = %v", err)
	}
	deleteVolumes(t, s, detachedSource)
	if names := datasetNames(f); slices.Contains(names, detachedSource) {
		t.Errorf("source kept after its snapshot and it were deleted: %v", names)
	}
}

// Without the parameter, a restored volume is a clone, as before.
func TestCreateVolume_ClonesWithoutDetached(t *testing.T) {
	f, s := detachedController(t)
	if err := createDetached(context.Background(), s, fromSnapshot(detachedSourceSnapshot), nil); err != nil {
		t.Fatalf("CreateVolume() = %v", err)
	}
	if len(f.callsTo("pool.snapshot.clone")) != 1 || len(f.callsTo("replication.run_onetime")) != 0 {
		t.Error("restore without detachedVolumesFromSnapshots did not clone")
	}
}

// A volume cloned from a volume with detachedVolumesFromVolumes is a copy of a
// snapshot taken for it, which goes once the copy is whole.
func TestCreateVolume_DetachedFromVolume(t *testing.T) {
	f, s := detachedController(t)

	if err := createDetached(context.Background(), s, fromVolume(detachedSource), detachedFromVolumes); err != nil {
		t.Fatalf("CreateVolume() = %v", err)
	}
	assertDetached(t, f)
	for _, snap := range f.all("pool.snapshot") {
		if snap["dataset"] == detachedSource && snap["snapshot_name"] != testVolumeSnapshot {
			t.Errorf("snapshot %v left on the source", snap["id"])
		}
	}
	args := copyArgs(f)
	if len(args) != 1 || args[0]["name_regex"] != "^"+regexp.QuoteMeta(detachedCopySnapshotName(detachedVolume))+"$" {
		t.Errorf("copies: %v, want one of the snapshot taken for it", args)
	}
}

// A copy that outlasts CreateVolume keeps running: the call returns Aborted, which
// the CO retries, and the retry waits for the same copy instead of starting
// another, then finishes the volume.
func TestCreateVolume_DetachedCopyOutlastsTheCall(t *testing.T) {
	f, s := detachedController(t)
	f.copies = fakeCopiesHeld
	orig := detachedCopyMargin
	detachedCopyMargin = 100 * time.Millisecond
	t.Cleanup(func() { detachedCopyMargin = orig })

	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		err := createDetached(ctx, s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots)
		cancel()
		if status.Code(err) != codes.Aborted {
			t.Fatalf("CreateVolume() during the copy = %v, want Aborted", err)
		}
	}
	if n := len(copyArgs(f)); n != 1 {
		t.Fatalf("copies started = %d, want 1", n)
	}

	f.finishCopies()
	if err := createDetached(context.Background(), s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots); err != nil {
		t.Fatalf("CreateVolume() after the copy = %v", err)
	}
	assertDetached(t, f)
	if n := len(copyArgs(f)); n != 1 {
		t.Errorf("copies started = %d, want still 1", n)
	}
}

// A failed copy is not used: CreateVolume fails, and the retry starts over.
func TestCreateVolume_FailedDetachedCopyStartsOver(t *testing.T) {
	f, s := detachedController(t)
	f.copies = fakeCopiesFail
	ctx := context.Background()

	if err := createDetached(ctx, s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots); status.Code(err) != codes.Internal {
		t.Fatalf("CreateVolume() with the copy failing = %v, want Internal", err)
	}
	f.copies = ""
	if err := createDetached(ctx, s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots); err != nil {
		t.Fatalf("CreateVolume() retried = %v", err)
	}
	assertDetached(t, f)
	if n := len(copyArgs(f)); n != 2 {
		t.Errorf("copies started = %d, want 2", n)
	}
}

// What an attempt that was cut short received is deleted before copying again,
// never taken for the volume.
func TestCreateVolume_PartialCopyIsReplaced(t *testing.T) {
	f, s := detachedController(t)
	seedVolumeDataset(f, detachedCopyDataset(detachedVolume))

	if err := createDetached(context.Background(), s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots); err != nil {
		t.Fatalf("CreateVolume() = %v", err)
	}
	if len(f.callsTo("pool.dataset.delete")) == 0 || len(copyArgs(f)) != 1 {
		t.Errorf("partial copy not deleted and copied again")
	}
	assertDetached(t, f)
}

// A whole copy whose job TrueNAS no longer knows, as after a restart, is finished
// rather than copied again: ZFS creates the snapshot a copy brings only once all
// of it has arrived.
func TestCreateVolume_WholeCopyWithoutItsJobIsUsed(t *testing.T) {
	f, s := detachedController(t)
	seedVolumeDataset(f, detachedCopyDataset(detachedVolume))
	seedSnapshot(f, detachedCopyDataset(detachedVolume), testVolumeSnapshot, "")

	if err := createDetached(context.Background(), s, fromSnapshot(detachedSourceSnapshot), detachedFromSnapshots); err != nil {
		t.Fatalf("CreateVolume() = %v", err)
	}
	if n := len(copyArgs(f)); n != 0 {
		t.Errorf("copies started = %d, want none", n)
	}
	assertDetached(t, f)
}

// A copy is encrypted as its StorageClass asks, with its own key: a generated hex
// key, the class's key, or its passphrase. Replication decrypts what it copies, so
// a copy of an encrypted source that would be stored unencrypted is refused, while
// one under an encrypted parent inherits its encryption.
func TestCreateVolume_DetachedCopyEncryption(t *testing.T) {
	const key = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	tests := []struct {
		name            string
		parentEncrypted bool
		params          map[string]string
		wantCode        codes.Code
		wantFormat      any
		wantKey         string
	}{
		{"no encryption", false, nil, codes.InvalidArgument, nil, ""},
		{"under an encrypted parent", true, nil, codes.OK, nil, ""},
		{"generated key", false, map[string]string{paramEncryption: "true"}, codes.OK, "HEX", ""},
		{"class key", false, map[string]string{paramEncryption: "true", paramEncryptionKey: key}, codes.OK, "HEX", key},
		{"passphrase", false, map[string]string{paramEncryption: "true", paramEncryptionPassphrase: "a passphrase"}, codes.OK, "PASSPHRASE", "a passphrase"},
		{"other algorithm", false, map[string]string{paramEncryption: "true", paramEncryptionAlgorithm: "AES-128-CCM"}, codes.InvalidArgument, nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, s := detachedController(t)
			f.find("pool.dataset", detachedSource)["encrypted"] = true
			f.find("pool.dataset", "tank")["encrypted"] = tt.parentEncrypted
			params := map[string]string{paramDetachedVolumesFromSnapshots: "true"}
			for k, v := range tt.params {
				params[k] = v
			}

			err := createDetached(context.Background(), s, fromSnapshot(detachedSourceSnapshot), params)
			if status.Code(err) != tt.wantCode {
				t.Fatalf("CreateVolume() = %v, want %v", err, tt.wantCode)
			}
			args := copyArgs(f)
			if tt.wantCode != codes.OK {
				if len(args) != 0 {
					t.Errorf("copy started despite the refusal")
				}
				return
			}
			if args[0]["encryption_key_format"] != tt.wantFormat {
				t.Errorf("key format = %v, want %v", args[0]["encryption_key_format"], tt.wantFormat)
			}
			if tt.wantFormat == nil {
				if args[0]["encryption"] != false {
					t.Error("copy under an encrypted parent sets its own encryption instead of inheriting")
				}
				return
			}
			gotKey, _ := args[0]["encryption_key"].(string)
			switch {
			case tt.wantKey != "" && gotKey != tt.wantKey:
				t.Errorf("key = %q, want the class's", gotKey)
			case tt.wantKey == "" && !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(gotKey):
				t.Errorf("generated key %q is not 32 bytes of hex", gotKey)
			}
			if args[0]["encryption"] != true || args[0]["encryption_key_location"] != "$TrueNAS" {
				t.Errorf("copy encryption = %v, location %v", args[0]["encryption"], args[0]["encryption_key_location"])
			}
		})
	}
}

// When the claim goes while its volume is still being copied, the CO deletes the
// volume it never got: the copy is aborted, and what it received and the snapshot
// it copied from go.
func TestDeleteVolume_DiscardsACopyInProgress(t *testing.T) {
	f, s := detachedController(t)
	f.copies = fakeCopiesHeld
	orig := detachedCopyMargin
	detachedCopyMargin = 100 * time.Millisecond
	t.Cleanup(func() { detachedCopyMargin = orig })

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := createDetached(ctx, s, fromVolume(detachedSource), detachedFromVolumes); status.Code(err) != codes.Aborted {
		t.Fatalf("CreateVolume() = %v, want Aborted", err)
	}
	seedVolumeDataset(f, detachedCopyDataset(detachedVolume))

	deleteVolumes(t, s, detachedVolume)
	for _, job := range f.all("core.job") {
		if job["method"] == "replication.run_onetime" && job["state"] != "ABORTED" {
			t.Errorf("copy job is %v, want aborted", job["state"])
		}
	}
	if slices.Contains(datasetNames(f), detachedCopyDataset(detachedVolume)) {
		t.Error("partial copy left")
	}
	for _, snap := range f.all("pool.snapshot") {
		if snap["snapshot_name"] == detachedCopySnapshotName(detachedVolume) {
			t.Error("snapshot taken for the copy left")
		}
	}
}

// A source volume deleted while it is being copied is kept until the copy is
// whole and its snapshot gone.
func TestDeleteVolume_SourceKeptWhileCopied(t *testing.T) {
	f, s := detachedController(t)
	f.copies = fakeCopiesHeld
	orig := detachedCopyMargin
	detachedCopyMargin = 100 * time.Millisecond
	t.Cleanup(func() { detachedCopyMargin = orig })
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: detachedSourceSnapshot}); err != nil {
		t.Fatal(err)
	}
	if err := createDetached(ctx, s, fromVolume(detachedSource), detachedFromVolumes); status.Code(err) != codes.Aborted {
		t.Fatalf("CreateVolume() = %v, want Aborted", err)
	}

	deleteVolumes(t, s, detachedSource)
	if !keptDeleted(f, detachedSource) {
		t.Fatalf("source being copied not kept; datasets: %v", datasetNames(f))
	}
	f.finishCopies()
	if err := createDetached(context.Background(), s, fromVolume(detachedSource), detachedFromVolumes); err != nil {
		t.Fatalf("CreateVolume() after the copy = %v", err)
	}
	if slices.Contains(datasetNames(f), detachedSource) {
		t.Errorf("deleted source left after its copy was whole: %v", datasetNames(f))
	}
}

// The startup sweep deletes partial copies and copy snapshots no running copy uses,
// and leaves the ones a running copy does.
func TestSweepDetachedCopies(t *testing.T) {
	f, s := detachedController(t)
	f.copies = fakeCopiesHeld
	ctx := context.Background()
	running := detachedCopyDataset("tank/pvc-running")
	if _, err := s.driver.Client().StartLocalCopy(ctx, client.LocalCopy{
		Source: detachedSource, Snapshot: detachedCopySnapshotName("tank/pvc-running"), Target: running,
	}); err != nil {
		t.Fatal(err)
	}
	seedVolumeDataset(f, running)
	seedSnapshot(f, detachedSource, detachedCopySnapshotName("tank/pvc-running"), "")
	seedVolumeDataset(f, detachedCopyDataset("tank/pvc-gone"))
	seedSnapshot(f, detachedSource, detachedCopySnapshotName("tank/pvc-gone"), "")

	s.sweepDetachedCopies(ctx)
	names := datasetNames(f)
	if !slices.Contains(names, running) || slices.Contains(names, detachedCopyDataset("tank/pvc-gone")) {
		t.Errorf("datasets after the sweep: %v", names)
	}
	var snaps []any
	for _, snap := range f.all("pool.snapshot") {
		snaps = append(snaps, snap["snapshot_name"])
	}
	if !slices.Contains(snaps, any(detachedCopySnapshotName("tank/pvc-running"))) || slices.Contains(snaps, any(detachedCopySnapshotName("tank/pvc-gone"))) {
		t.Errorf("snapshots after the sweep: %v", snaps)
	}
}

// ListVolumes leaves out what a copy is being received into.
func TestListVolumes_HidesPartialCopies(t *testing.T) {
	f, s := detachedController(t)
	seedVolumeDataset(f, detachedCopyDataset(detachedVolume))
	list, err := s.ListVolumes(context.Background(), &csi.ListVolumesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range list.Entries {
		if e.Volume.VolumeId == detachedCopyDataset(detachedVolume) {
			t.Error("ListVolumes lists a partial copy")
		}
	}
}
