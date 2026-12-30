package driver

import (
	"context"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
)

const (
	labelTestPVC    = "postgres/pgdata"
	labelTestVolume = "tank/pvc-0b6c"
)

// pvcParameters are the StorageClass parameters with the PVC metadata the
// external-provisioner adds.
func pvcParameters(protocol, namespace, name string) map[string]string {
	return map[string]string{paramProtocol: protocol, paramPVCNamespace: namespace, paramPVCName: name}
}

// pvcOfRecord returns the PVC a dataset record in the fake carries, in its
// comments and in volumePVCProperty.
func pvcOfRecord(t *testing.T, f *fakeTrueNAS, dataset string) (comments, property string) {
	t.Helper()
	record := f.find("pool.dataset", dataset)
	if record == nil {
		t.Fatalf("dataset %s not found", dataset)
	}
	comments, _ = record["comments"].(string)
	props, _ := record["user_properties"].(map[string]any)
	if prop, ok := props[volumePVCProperty].(map[string]any); ok {
		property, _ = prop["rawvalue"].(string)
	}
	return comments, property
}

func TestVolumeDescription(t *testing.T) {
	tests := []struct {
		name, pvc string
		maxLen    int
		want      string
	}{
		{"no PVC", "", 0, "CSI volume " + labelTestVolume},
		{"PVC", labelTestPVC, 0, "CSI volume " + labelTestVolume + " (" + labelTestPVC + ")"},
		{"PVC fits", labelTestPVC, 120, "CSI volume " + labelTestVolume + " (" + labelTestPVC + ")"},
		{"PVC does not fit", labelTestPVC, 30, "CSI volume " + labelTestVolume},
	}
	for _, tt := range tests {
		if got := volumeDescription(volumeDescriptionVolume, labelTestVolume, tt.pvc, tt.maxLen); got != tt.want {
			t.Errorf("%s: volumeDescription() = %q, want %q", tt.name, got, tt.want)
		}
	}
	if got := pvcOf(map[string]string{paramPVCName: "pgdata"}); got != "" {
		t.Errorf("pvcOf() without a namespace = %q, want none", got)
	}
}

// A new NFS volume records its PVC on its dataset, in its comments and property,
// and in its share's comment, so it can be told apart on TrueNAS after its cluster
// is gone.
func TestCreateNFSVolume_LabelledWithItsPVC(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()

	if _, err := s.createNFSVolume(context.Background(), labelTestVolume, labelTestVolume, GiB, pvcParameters(ProtocolNFS, "postgres", "pgdata")); err != nil {
		t.Fatalf("createNFSVolume() = %v", err)
	}
	if comments, property := pvcOfRecord(t, f, labelTestVolume); comments != labelTestPVC || property != labelTestPVC {
		t.Errorf("dataset comments %q, property %q, want %q", comments, property, labelTestPVC)
	}
	shares := f.all("sharing.nfs")
	if len(shares) != 1 || shares[0]["comment"] != "CSI volume "+labelTestVolume+" ("+labelTestPVC+")" {
		t.Errorf("shares = %v, want one commented with the PVC", shares)
	}
}

// A new iSCSI volume records its PVC on its dataset, its target's alias, unless it
// would not fit, and its extent's comment.
func TestCreateISCSIVolume_LabelledWithItsPVC(t *testing.T) {
	tests := []struct {
		name, namespace, pvcName string
		wantAliasPVC             bool
	}{
		{"short", "postgres", "pgdata", true},
		{"too long for the alias", "postgres", strings.Repeat("p", 120), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeTrueNAS(t)
			s := f.controller()
			pvc := tt.namespace + "/" + tt.pvcName
			if _, err := s.createISCSIVolume(context.Background(), labelTestVolume, labelTestVolume, GiB, pvcParameters(ProtocolISCSI, tt.namespace, tt.pvcName)); err != nil {
				t.Fatalf("createISCSIVolume() = %v", err)
			}
			if comments, property := pvcOfRecord(t, f, labelTestVolume); comments != pvc || property != pvc {
				t.Errorf("dataset comments %q, property %q, want %q", comments, property, pvc)
			}
			targets := f.all("iscsi.target")
			if len(targets) != 1 {
				t.Fatalf("targets = %v", targets)
			}
			alias, _ := targets[0]["alias"].(string)
			if strings.Contains(alias, pvc) != tt.wantAliasPVC || len(alias) > maxISCSITargetAliasLength {
				t.Errorf("target alias %q (%d chars), want the PVC in it: %v", alias, len(alias), tt.wantAliasPVC)
			}
			if extents := f.all("iscsi.extent"); len(extents) != 1 || extents[0]["comment"] != "CSI volume "+labelTestVolume+" ("+pvc+")" {
				t.Errorf("extents = %v, want one commented with the PVC", extents)
			}
		})
	}
}

// Without the PVC metadata, as from a CO run without --extra-create-metadata,
// volumes are described as before and their datasets carry no PVC.
func TestCreateNFSVolume_UnlabelledWithoutPVC(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()

	if _, err := s.createNFSVolume(context.Background(), labelTestVolume, labelTestVolume, GiB, map[string]string{paramProtocol: ProtocolNFS}); err != nil {
		t.Fatalf("createNFSVolume() = %v", err)
	}
	if comments, property := pvcOfRecord(t, f, labelTestVolume); comments != "" || property != "" {
		t.Errorf("dataset comments %q, property %q, want none", comments, property)
	}
	if shares := f.all("sharing.nfs"); len(shares) != 1 || shares[0]["comment"] != "CSI volume "+labelTestVolume {
		t.Errorf("shares = %v", shares)
	}
}

// A volume made from a snapshot or another volume, by cloning or copying, does not
// take a new dataset's description: it is labelled once it exists, and so are the
// share or target and extent made for it.
func TestVolumeFromSource_LabelledWithItsPVC(t *testing.T) {
	cloneDescription := "CSI volume clone " + labelTestVolume + " (" + labelTestPVC + ")"
	tests := []struct {
		name     string
		protocol string
		source   *csi.VolumeContentSource
		detached map[string]string
	}{
		{"NFS from a snapshot", ProtocolNFS, fromSnapshot(detachedSourceSnapshot), nil},
		{"NFS from a volume", ProtocolNFS, fromVolume(detachedSource), nil},
		{"NFS copied from a volume", ProtocolNFS, fromVolume(detachedSource), detachedFromVolumes},
		{"iSCSI from a snapshot", ProtocolISCSI, fromSnapshot(detachedSourceSnapshot), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, s := detachedController(t)
			parameters := pvcParameters(tt.protocol, "postgres", "pgdata")
			for k, v := range tt.detached {
				parameters[k] = v
			}
			_, err := s.createVolumeFromSource(context.Background(), &csi.CreateVolumeRequest{
				Name:                "pvc-0b6c",
				CapacityRange:       &csi.CapacityRange{RequiredBytes: minVolumeSize},
				VolumeContentSource: tt.source,
			}, labelTestVolume, labelTestVolume, tt.protocol, parameters)
			if err != nil {
				t.Fatalf("createVolumeFromSource() = %v", err)
			}
			if comments, property := pvcOfRecord(t, f, labelTestVolume); comments != labelTestPVC || property != labelTestPVC {
				t.Errorf("dataset comments %q, property %q, want %q", comments, property, labelTestPVC)
			}
			if tt.protocol == ProtocolNFS {
				if shares := f.all("sharing.nfs"); len(shares) != 1 || shares[0]["comment"] != cloneDescription {
					t.Errorf("shares = %v, want one commented with the PVC", shares)
				}
				return
			}
			if targets := f.all("iscsi.target"); len(targets) != 1 || targets[0]["alias"] != cloneDescription {
				t.Errorf("targets = %v, want one with the PVC in its alias", targets)
			}
			if extents := f.all("iscsi.extent"); len(extents) != 1 || extents[0]["comment"] != cloneDescription {
				t.Errorf("extents = %v, want one commented with the PVC", extents)
			}
		})
	}
}

// Completing an iSCSI volume's target, extent and initiator group, as a retried
// CreateVolume does, labels them as creating them at once would.
func TestEnsureISCSIChain_LabelledWithItsPVC(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	parameters := pvcParameters(ProtocolISCSI, "postgres", "pgdata")
	parameters[paramISCSIInitiators] = "iqn.1993-08.org.debian:01:node1"
	description := "CSI volume " + labelTestVolume + " (" + labelTestPVC + ")"

	if _, err := s.ensureISCSIChain(context.Background(), labelTestVolume, labelTestVolume, parameters); err != nil {
		t.Fatalf("ensureISCSIChain() = %v", err)
	}
	if targets := f.all("iscsi.target"); len(targets) != 1 || targets[0]["alias"] != description {
		t.Errorf("targets = %v, want one with the PVC in its alias", targets)
	}
	if extents := f.all("iscsi.extent"); len(extents) != 1 || extents[0]["comment"] != description {
		t.Errorf("extents = %v, want one commented with the PVC", extents)
	}
	if groups := f.all("iscsi.initiator"); len(groups) != 1 || groups[0]["comment"] != description {
		t.Errorf("initiator groups = %v, want one commented with the PVC", groups)
	}
}
