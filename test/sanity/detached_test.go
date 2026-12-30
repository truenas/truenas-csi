package sanity

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/client"
	"github.com/truenas/truenas-csi/pkg/driver"
)

// The StorageClass parameters that ask for detached volumes, and the suffix of the
// name the driver receives a copy under.
const (
	detachedFromSnapshotsParam = "detachedVolumesFromSnapshots"
	detachedFromVolumesParam   = "detachedVolumesFromVolumes"
	partialCopySuffix          = "-csi-copy"
	// shortCallTimeout is shorter than the time the driver keeps back before a
	// CreateVolume's deadline, so a CreateVolume that starts a copy returns at once.
	shortCallTimeout = 3 * time.Second
)

var detachedParams = map[string]string{detachedFromSnapshotsParam: "true", detachedFromVolumesParam: "true"}

// testVolumeSnapshotName is a snapshot name the way the external-snapshotter names
// a VolumeSnapshot's, unique per n.
func testVolumeSnapshotName(n int) string {
	return fmt.Sprintf("snapshot-00000000-0000-4000-8000-%012d", n)
}

// testPool is the pool the test driver creates volumes in.
func testPool() string {
	if pool := os.Getenv("TRUENAS_DEFAULT_POOL"); pool != "" {
		return pool
	}
	return defaultTestPool
}

// queryNames returns the names method (pool.dataset.query or pool.snapshot.query)
// finds with filters.
func queryNames(t *testing.T, tc *client.Client, method string, filters [][]any) []string {
	t.Helper()
	var rows []struct {
		Name string `json:"name"`
	}
	if err := tc.Call(context.Background(), method, []any{filters, map[string]any{"select": []string{"name"}}}, &rows); err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	var names []string
	for _, r := range rows {
		names = append(names, r.Name)
	}
	return names
}

// runningCopiesInto returns how many one-time replications are still copying into
// target. Plain API calls, so the test also builds against driver versions without
// detached volumes.
func runningCopiesInto(t *testing.T, tc *client.Client, target string) int {
	t.Helper()
	filters := [][]any{{"method", "=", "replication.run_onetime"}, {"state", "in", []string{"WAITING", "RUNNING"}}}
	var jobs []struct {
		Arguments []map[string]any `json:"arguments"`
	}
	if err := tc.Call(context.Background(), "core.get_jobs", []any{filters}, &jobs); err != nil {
		t.Fatalf("listing running copies: %v", err)
	}
	n := 0
	for _, j := range jobs {
		if len(j.Arguments) > 0 && j.Arguments[0]["target_dataset"] == target {
			n++
		}
	}
	return n
}

// datasetFields returns the fields of the dataset name that pool.dataset.query
// selects.
func datasetFields(t *testing.T, tc *client.Client, name string, fields ...string) map[string]any {
	t.Helper()
	var rows []map[string]any
	if err := tc.Call(context.Background(), "pool.dataset.query", []any{[][]any{{"name", "=", name}}, map[string]any{"select": fields}}, &rows); err != nil || len(rows) != 1 {
		t.Fatalf("querying %s: %v, %v", name, rows, err)
	}
	return rows[0]
}

// createTooShort creates the detached NFS volume name from source with less time
// than its copy needs, and fails the test unless CreateVolume returns Aborted, the
// copy still running. A volume it creates anyway is deleted when the test ends.
func createTooShort(t *testing.T, cc csi.ControllerClient, name string, source *csi.VolumeContentSource) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), shortCallTimeout)
	defer cancel()
	id, err := tryCreateTestVolume(ctx, cc, name, driver.ProtocolNFS, source, detachedParams)
	if err == nil {
		t.Cleanup(func() { _, _ = cc.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id}) })
	}
	if status.Code(err) != codes.Aborted {
		t.Fatalf("CreateVolume with too little time = %v, want Aborted", err)
	}
}

// Volumes created from a snapshot or a volume with the detached parameters are
// copies: no origin, no snapshot of their own, nothing left under the name they
// were received into, and nothing on the source but its VolumeSnapshot. Nothing
// depends on the source, so deleting it deletes it at once. Controller calls only:
//
//	env TRUENAS_URL=... bin/sanity.test -test.run 'TestDetached' -test.v
func TestDetachedVolumes(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	ctx := context.Background()

	for i, protocol := range []string{driver.ProtocolNFS, driver.ProtocolISCSI} {
		t.Run(protocol, func(t *testing.T) {
			src := createTestVolume(t, cc, "sanity-detached-src-"+protocol, protocol, nil)
			snap := createTestSnapshot(t, cc, src, testVolumeSnapshotName(100+i))
			restored := createTestVolume(t, cc, "sanity-detached-restored-"+protocol, protocol, snapshotSource(snap), detachedParams)
			copied := createTestVolume(t, cc, "sanity-detached-copied-"+protocol, protocol, volumeSource(src), detachedParams)

			for _, v := range []string{restored, copied} {
				ds, err := tc.GetDataset(ctx, v)
				if err != nil {
					t.Fatalf("%s: %v", v, err)
				}
				if ds.Origin != "" {
					t.Errorf("%s is a clone of %s, want a detached copy", v, ds.Origin)
				}
				if snaps := queryNames(t, tc, "pool.snapshot.query", [][]any{{"dataset", "=", v}}); len(snaps) != 0 {
					t.Errorf("%s has snapshots %v", v, snaps)
				}
			}
			if left := queryNames(t, tc, "pool.dataset.query", [][]any{{"name", "$", partialCopySuffix}}); len(left) != 0 {
				t.Errorf("partial copies left: %v", left)
			}
			if snaps := queryNames(t, tc, "pool.snapshot.query", [][]any{{"dataset", "=", src}}); !slices.Equal(snaps, []string{snap}) {
				t.Errorf("source snapshots %v, want just %s", snaps, snap)
			}

			if _, err := cc.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap}); err != nil {
				t.Fatalf("DeleteSnapshot: %v", err)
			}
			deleteTestVolumes(t, cc, src)
			if _, err := tc.GetDataset(ctx, src); !errors.Is(err, client.ErrNotFound) {
				t.Errorf("source after DeleteVolume: %v, want deleted at once", err)
			}
		})
	}
}

// A copy that outlasts CreateVolume goes on running; the retry waits for the same
// copy, or finds it whole, and starts no other.
func TestDetachedCopyOutlastsTheCall(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	ctx := context.Background()
	src := createTestVolume(t, cc, "sanity-detached-slow-src", driver.ProtocolNFS, nil)
	snap := createTestSnapshot(t, cc, src, testVolumeSnapshotName(110))
	name := fmt.Sprintf("sanity-detached-slow-%d", time.Now().Unix())
	target := testPool() + "/" + name + partialCopySuffix

	createTooShort(t, cc, name, snapshotSource(snap))
	if n := runningCopiesInto(t, tc, target); n != 1 {
		t.Fatalf("copies running into %s = %d, want 1", target, n)
	}

	id := createTestVolume(t, cc, name, driver.ProtocolNFS, snapshotSource(snap), detachedParams)
	ds, err := tc.GetDataset(ctx, id)
	if err != nil || ds.Origin != "" {
		t.Errorf("volume after the retry: %+v, %v, want a detached copy", ds, err)
	}
}

// A copy of an encrypted volume is refused unless the StorageClass encrypts it,
// since replication decrypts what it copies; with it, the copy is encrypted under
// its own key. The encrypted source is made directly, so the test does not depend
// on the driver creating encrypted volumes.
func TestDetachedCopyEncryption(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	ctx := context.Background()
	encrypted := map[string]string{"encryption": "true"}
	src := testPool() + "/sanity-detached-enc-src"
	snap := src + "@" + testVolumeSnapshotName(120)
	if err := tc.Call(ctx, "pool.dataset.create", []any{map[string]any{
		"name": src, "type": "FILESYSTEM", "inherit_encryption": false, "encryption": true,
		"encryption_options": map[string]any{"generate_key": true},
	}}, nil); err != nil {
		t.Fatalf("creating the encrypted source: %v", err)
	}
	// Registered first, so it runs after the copies' cleanup.
	t.Cleanup(func() {
		_ = tc.Call(context.Background(), "pool.dataset.delete", []any{src, map[string]any{"recursive": true, "force": true}}, nil)
	})
	if err := tc.Call(ctx, "pool.snapshot.create", []any{map[string]any{"dataset": src, "name": testVolumeSnapshotName(120)}}, nil); err != nil {
		t.Fatalf("snapshotting the encrypted source: %v", err)
	}

	if datasetFields(t, tc, testPool(), "encrypted")["encrypted"] != true {
		id, err := tryCreateTestVolume(ctx, cc, "sanity-detached-enc-plain", driver.ProtocolNFS, snapshotSource(snap), detachedParams)
		if err == nil {
			_, _ = cc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id})
		}
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("detached copy of an encrypted volume without encryption = %v, want InvalidArgument", err)
		}
	}

	keyed := createTestVolume(t, cc, "sanity-detached-enc-keyed", driver.ProtocolNFS, snapshotSource(snap), detachedParams, encrypted)
	if f := datasetFields(t, tc, keyed, "encrypted", "encryption_root"); f["encrypted"] != true || f["encryption_root"] != keyed {
		t.Errorf("copy encrypted = %v, root %v, want encrypted under its own key", f["encrypted"], f["encryption_root"])
	}
}

// When its volume is deleted while still being copied, as the CO does when the
// claim goes, the copy is aborted, and what it received and the snapshot taken of
// the source go.
func TestDetachedCopyDiscardedWithItsVolume(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	src := createTestVolume(t, cc, "sanity-detached-gone-src", driver.ProtocolNFS, nil)
	name := fmt.Sprintf("sanity-detached-gone-%d", time.Now().Unix())
	id := testPool() + "/" + name
	target := id + partialCopySuffix

	createTooShort(t, cc, name, volumeSource(src))
	deleteTestVolumes(t, cc, id)

	deadline := time.Now().Add(time.Minute)
	for {
		running := runningCopiesInto(t, tc, target)
		partial := queryNames(t, tc, "pool.dataset.query", [][]any{{"name", "=", target}})
		snaps := queryNames(t, tc, "pool.snapshot.query", [][]any{{"dataset", "=", src}})
		if running == 0 && len(partial) == 0 && len(snaps) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("a minute after DeleteVolume: %d copies running, partial copy %v, source snapshots %v", running, partial, snaps)
		}
		time.Sleep(2 * time.Second)
	}
}

// A detached copy of an iSCSI volume holds the data the source had when its
// snapshot was taken, and keeps it after the source is deleted. Requires root:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run 'HoldsTheSourceData' -test.v
func TestDetachedVolumeHoldsTheSourceData(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)
	ctx := context.Background()
	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	src := stageISCSIVolume(t, cc, nc, "sanity-detached-data-src", filepath.Join(tmpDir, "src"), mountCap)

	data := make([]byte, 256<<20)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(data)
	if err := os.WriteFile(filepath.Join(src.stagingPath, "data"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("sync").CombinedOutput(); err != nil {
		t.Fatalf("sync: %v: %s", err, out)
	}
	snap := createTestSnapshot(t, cc, src.id, testVolumeSnapshotName(130))

	start := time.Now()
	cp := stageISCSIVolumeFrom(t, cc, nc, "sanity-detached-data-copy", filepath.Join(tmpDir, "copy"), mountCap, snapshotSource(snap), detachedParams)
	t.Logf("copied and staged in %s", time.Since(start).Round(time.Second))
	checkData := func(when string) {
		t.Helper()
		got, err := os.ReadFile(filepath.Join(cp.stagingPath, "data"))
		if err != nil {
			t.Fatalf("%s: reading the copy: %v", when, err)
		}
		if sum := sha256.Sum256(got); !bytes.Equal(sum[:], want[:]) {
			t.Fatalf("%s: the copy's data differs from the source's", when)
		}
	}
	checkData("after the copy")

	// The source and its snapshot go; the copy, read again from its disk, keeps
	// its data.
	if _, err := nc.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: src.id, StagingTargetPath: src.stagingPath}); err != nil {
		t.Fatalf("NodeUnstageVolume(source): %v", err)
	}
	if _, err := cc.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap}); err != nil {
		t.Fatalf("DeleteSnapshot: %v", err)
	}
	if _, err := cc.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: src.id}); err != nil {
		t.Fatalf("DeleteVolume(source): %v", err)
	}
	if _, err := nc.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: cp.id, StagingTargetPath: cp.stagingPath}); err != nil {
		t.Fatalf("NodeUnstageVolume(copy): %v", err)
	}
	if _, err := nc.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{
		VolumeId: cp.id, StagingTargetPath: cp.stagingPath, VolumeCapability: mountCap,
		PublishContext: cp.publishContext, VolumeContext: cp.volumeContext,
	}); err != nil {
		t.Fatalf("NodeStageVolume(copy) again: %v", err)
	}
	checkData("after the source was deleted")
}
