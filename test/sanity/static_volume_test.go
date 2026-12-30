package sanity

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"github.com/truenas/truenas-csi/pkg/client"
	"github.com/truenas/truenas-csi/pkg/driver"
)

// The StorageClass parameters the external-provisioner adds, run with
// --extra-create-metadata, and the dataset property the driver records the PVC in.
const (
	pvcNameParam      = "csi.storage.k8s.io/pvc/name"
	pvcNamespaceParam = "csi.storage.k8s.io/pvc/namespace"
	pvcProperty       = "truenas-csi:pvc"
	pvcTestNamespace  = "sanity-ns"
	// commentsProperty is where TrueNAS 27 returns a dataset's comments, among its
	// user properties; 25.10 returns them as a field of their own.
	commentsProperty = "comments"
	// labelTestInitiator is an initiator the labelled iSCSI volume admits, so it
	// gets an initiator group. Nothing logs in as it.
	labelTestInitiator = "iqn.2005-03.org.open-iscsi:sanity-label"
)

// The node-side CHAP keys a static PV's volumeAttributes carry, and what static
// volumes are formatted with.
const (
	chapUsernameAttribute = "iscsi.chapUsername"
	chapPasswordAttribute = "iscsi.chapPassword"
	staticTestFSType      = "ext4"
	staticTestDataBytes   = 1 << 20
)

// pvcTestParams returns the parameters naming the PVC pvcTestNamespace/name.
func pvcTestParams(name string) map[string]string {
	return map[string]string{pvcNamespaceParam: pvcTestNamespace, pvcNameParam: name}
}

// datasetComments returns the comments on the dataset id.
func datasetComments(t *testing.T, tc *client.Client, id string) string {
	t.Helper()
	row := datasetFields(t, tc, id, commentsProperty, "user_properties")
	field := row[commentsProperty]
	if props, ok := row["user_properties"].(map[string]any); ok && field == nil {
		field = props[commentsProperty]
	}
	if m, ok := field.(map[string]any); ok {
		value, _ := m["value"].(string)
		return value
	}
	return ""
}

// assertLabelled checks that the volume id of protocol records the PVC pvc on its
// dataset, in its comments and pvcProperty, and in the descriptions of its share,
// or its target, extent and initiator group.
func assertLabelled(t *testing.T, tc *client.Client, id, protocol, pvc string) {
	t.Helper()
	ctx := context.Background()
	described := func(what, description string) {
		t.Helper()
		if !strings.Contains(description, id) || !strings.HasSuffix(description, "("+pvc+")") {
			t.Errorf("%s of %s is %q, want it to name the volume and %s", what, id, description, pvc)
		}
	}

	ds, err := tc.GetDataset(ctx, id)
	if err != nil {
		t.Fatalf("%s: %v", id, err)
	}
	if got := ds.UserProperties[pvcProperty]; got != pvc {
		t.Errorf("%s %s = %q, want %q", id, pvcProperty, got, pvc)
	}
	if got := datasetComments(t, tc, id); got != pvc {
		t.Errorf("%s comments = %q, want %q", id, got, pvc)
	}

	if protocol == driver.ProtocolNFS {
		share, err := tc.GetNFSShareByPath(ctx, ds.Mountpoint)
		if err != nil {
			t.Fatalf("share of %s: %v", id, err)
		}
		described("share comment", share.Comment)
		return
	}
	extent, err := tc.GetISCSIExtentByDisk(ctx, "zvol/"+id)
	if err != nil {
		t.Fatalf("extent of %s: %v", id, err)
	}
	described("extent comment", extent.Comment)
	association, err := tc.GetISCSITargetExtentByExtent(ctx, extent.ID)
	if err != nil {
		t.Fatalf("target of %s: %v", id, err)
	}
	target, err := tc.GetISCSITargetByID(ctx, association.Target)
	if err != nil {
		t.Fatalf("target of %s: %v", id, err)
	}
	described("target alias", target.Alias)
	for _, group := range target.Groups {
		if group.Initiator == 0 {
			continue
		}
		var initiators []struct {
			Comment string `json:"comment"`
		}
		if err := tc.Call(ctx, "iscsi.initiator.query", []any{[][]any{{"id", "=", group.Initiator}}}, &initiators); err != nil || len(initiators) != 1 {
			t.Fatalf("initiator group %d of %s: %v, %v", group.Initiator, id, initiators, err)
		}
		described("initiator group comment", initiators[0].Comment)
	}
}

// New volumes, and volumes restored from a snapshot, record the PVC they are for
// on their dataset, as its comments and the truenas-csi:pvc property, and in the
// descriptions of their share or target, extent and initiator group, so they can
// be told apart on TrueNAS after their cluster is gone. Controller calls only:
//
//	env TRUENAS_URL=... bin/sanity.test -test.run 'TestVolumesLabelledWithTheirPVC' -test.v
func TestVolumesLabelledWithTheirPVC(t *testing.T) {
	cc, tc := startControllerTestDriver(t)

	for i, protocol := range []string{driver.ProtocolNFS, driver.ProtocolISCSI} {
		t.Run(protocol, func(t *testing.T) {
			params := pvcTestParams("data-" + protocol)
			if protocol == driver.ProtocolISCSI {
				params["iscsi.initiators"] = labelTestInitiator
			}
			src := createTestVolume(t, cc, "sanity-label-"+protocol, protocol, nil, params)
			snap := createTestSnapshot(t, cc, src, testVolumeSnapshotName(140+i))
			restored := createTestVolume(t, cc, "sanity-label-restored-"+protocol, protocol, snapshotSource(snap), pvcTestParams("restored-"+protocol))

			assertLabelled(t, tc, src, protocol, pvcTestNamespace+"/data-"+protocol)
			assertLabelled(t, tc, restored, protocol, pvcTestNamespace+"/restored-"+protocol)
		})
	}
}

// staticTestCapability returns the capability a pod uses a volume of protocol
// with, as a static PV with fsType staticTestFSType gives it.
func staticTestCapability(protocol string) *csi.VolumeCapability {
	if protocol == driver.ProtocolNFS {
		return &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
		}
	}
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: staticTestFSType}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
}

// mountTestVolume does what the CO does to start a pod using the volume id with
// the volume context volCtx: publishes it to this node through cc, stages it at
// dir/staging and publishes it at dir/target through nc. It returns the target
// path, or the first error. A cleanup undoes what it did, by hand where the driver
// does not.
func mountTestVolume(t *testing.T, cc csi.ControllerClient, nc csi.NodeClient, dir, id string, capability *csi.VolumeCapability, volCtx map[string]string) (string, error) {
	t.Helper()
	ctx := context.Background()
	staging, target := filepath.Join(dir, "staging"), filepath.Join(dir, "target")
	ni, err := nc.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		return "", fmt.Errorf("NodeGetInfo: %w", err)
	}
	cp, err := cc.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: id, NodeId: ni.NodeId, VolumeCapability: capability, VolumeContext: volCtx,
	})
	if err != nil {
		return "", fmt.Errorf("ControllerPublishVolume: %w", err)
	}
	iqn := cp.PublishContext[driver.PublishContextTargetIQN]
	t.Cleanup(func() {
		_, _ = nc.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
		_, _ = nc.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: staging})
		_ = exec.Command("umount", target).Run()
		_ = exec.Command("umount", staging).Run()
		if iqn != "" {
			if loggedInTo(iqn) {
				if out, err := exec.Command("iscsiadm", "-m", "node", "-T", iqn, "-u").CombinedOutput(); err != nil {
					t.Errorf("logging out of %s by hand: %v: %s", iqn, err, out)
				}
			}
			_ = exec.Command("iscsiadm", "-m", "node", "-T", iqn, "-o", "delete").Run()
		}
		_, _ = cc.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: ni.NodeId})
	})

	if _, err := nc.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{
		VolumeId: id, StagingTargetPath: staging, VolumeCapability: capability,
		PublishContext: cp.PublishContext, VolumeContext: volCtx,
	}); err != nil {
		return "", fmt.Errorf("NodeStageVolume: %w", err)
	}
	if _, err := nc.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: id, StagingTargetPath: staging, TargetPath: target, VolumeCapability: capability,
		PublishContext: cp.PublishContext, VolumeContext: volCtx,
	}); err != nil {
		return "", fmt.Errorf("NodePublishVolume: %w", err)
	}
	return target, nil
}

// unmountTestVolume undoes mountTestVolume through the same driver, as the CO
// does when the pod goes, and fails the test if the driver fails to.
func unmountTestVolume(t *testing.T, cc csi.ControllerClient, nc csi.NodeClient, dir, id string) {
	t.Helper()
	ctx := context.Background()
	ni, err := nc.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}
	if _, err := nc.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: filepath.Join(dir, "target")}); err != nil {
		t.Fatalf("NodeUnpublishVolume: %v", err)
	}
	if _, err := nc.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: filepath.Join(dir, "staging")}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if _, err := cc.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: ni.NodeId}); err != nil {
		t.Fatalf("ControllerUnpublishVolume: %v", err)
	}
}

// A volume the driver created can be used again from a cluster that knows nothing
// about it, through a static PV: ControllerPublishVolume given only the volume ID,
// as for a PV that sets only driver, volumeHandle and fsType, finds on TrueNAS all
// the node needs, and the data written before is there. A volume with CHAP is
// refused unless the PV's volumeAttributes carry the node-side CHAP keys, and
// works once they do. Requires root:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run 'TestStaticVolumeReadopted' -test.v
func TestStaticVolumeReadopted(t *testing.T) {
	tests := []struct {
		name, protocol string
		// params are the StorageClass parameters the volume is created with.
		params map[string]string
		// attributes are the static PV's volumeAttributes.
		attributes map[string]string
	}{
		{"nfs", driver.ProtocolNFS, nil, nil},
		{"iscsi", driver.ProtocolISCSI, nil, nil},
		{
			"iscsi-chap", driver.ProtocolISCSI,
			map[string]string{"iscsi.chapUser": chapTestUser, "iscsi.chapSecret": chapTestSecret},
			map[string]string{chapUsernameAttribute: chapTestUser, chapPasswordAttribute: chapTestSecret},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			capability := staticTestCapability(tt.protocol)
			data := make([]byte, staticTestDataBytes)
			if _, err := rand.Read(data); err != nil {
				t.Fatal(err)
			}

			// The cluster that created the volume writes to it, and its pod goes.
			oldCC, oldNC, oldDir := startISCSITestDriver(t)
			params := map[string]string{"protocol": tt.protocol}
			for k, v := range pvcTestParams("static-" + tt.name) {
				params[k] = v
			}
			for k, v := range tt.params {
				params[k] = v
			}
			cv, err := oldCC.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name:               "sanity-static-" + tt.name,
				CapacityRange:      &csi.CapacityRange{RequiredBytes: testVolumeBytes},
				VolumeCapabilities: []*csi.VolumeCapability{capability},
				Parameters:         params,
			})
			if err != nil {
				t.Fatalf("CreateVolume: %v", err)
			}
			id := cv.Volume.VolumeId
			t.Cleanup(func() {
				if _, err := oldCC.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
					t.Errorf("DeleteVolume: %v", err)
				}
			})
			target, err := mountTestVolume(t, oldCC, oldNC, oldDir, id, capability, cv.Volume.VolumeContext)
			if err != nil {
				t.Fatalf("mounting the new volume: %v", err)
			}
			if err := os.WriteFile(filepath.Join(target, "data"), data, 0o600); err != nil {
				t.Fatal(err)
			}
			unmountTestVolume(t, oldCC, oldNC, oldDir, id)

			// A new cluster, with a driver of its own, is given the static PV.
			cc, nc, dir := startISCSITestDriver(t)
			if tt.attributes != nil {
				if _, err := mountTestVolume(t, cc, nc, dir, id, capability, nil); err == nil {
					t.Fatal("a CHAP volume was mounted without its CHAP keys")
				} else {
					t.Logf("without the CHAP keys: %v", err)
				}
			}
			target, err = mountTestVolume(t, cc, nc, dir, id, capability, tt.attributes)
			if err != nil {
				t.Fatalf("mounting the volume as a static PV: %v", err)
			}
			got, err := os.ReadFile(filepath.Join(target, "data"))
			if err != nil {
				t.Fatalf("reading the volume as a static PV: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatal("the data read through the static PV differs from what was written")
			}
		})
	}
}
