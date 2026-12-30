package driver

import (
	"context"

	"github.com/truenas/truenas-csi/pkg/client"
)

// The StorageClass parameters the external-provisioner adds, run with
// --extra-create-metadata, naming the PVC a volume is created for.
const (
	paramPVCName      = "csi.storage.k8s.io/pvc/name"
	paramPVCNamespace = "csi.storage.k8s.io/pvc/namespace"
)

const (
	// volumePVCProperty records on a volume's dataset the PVC it was created for,
	// "<namespace>/<name>", so the volume can be found by its PVC after the
	// cluster that made it is gone.
	volumePVCProperty = "truenas-csi:pvc"
	// maxISCSITargetAliasLength is the length TrueNAS keeps a target alias in.
	maxISCSITargetAliasLength = 120
	// What the descriptions on TrueNAS objects call a volume.
	volumeDescriptionVolume = "CSI volume"
	volumeDescriptionClone  = "CSI volume clone"
)

// pvcOf returns the PVC a volume is created for, "<namespace>/<name>", or "" when
// the CO does not say.
func pvcOf(parameters map[string]string) string {
	namespace, name := parameters[paramPVCNamespace], parameters[paramPVCName]
	if namespace == "" || name == "" {
		return ""
	}
	return namespace + "/" + name
}

// volumeDescription describes a volume on the TrueNAS objects made for it: what it
// is and its ID, then its PVC when known. With maxLen above 0, the PVC is left out
// rather than cut off when it would not fit.
func volumeDescription(what, volumeID, pvc string, maxLen int) string {
	description := what + " " + volumeID
	if pvc == "" {
		return description
	}
	withPVC := description + " (" + pvc + ")"
	if maxLen > 0 && len(withPVC) > maxLen {
		return description
	}
	return withPVC
}

// labelNewDataset has a dataset about to be created record the PVC it is for, in
// its comments, which TrueNAS shows, and in volumePVCProperty.
func labelNewDataset(opts *client.DatasetCreateOptions, pvc string) {
	if pvc == "" {
		return
	}
	opts.Comments = pvc
	opts.UserProperties = append(opts.UserProperties, client.UserProperty{Key: volumePVCProperty, Value: pvc})
}

// labelDataset has a dataset made by cloning or copying record the PVC it is for,
// as labelNewDataset does at creation. It is only a label, so a failure is logged.
func (s *ControllerServer) labelDataset(ctx context.Context, datasetPath, pvc string) {
	if pvc == "" {
		return
	}
	if err := s.driver.Client().UpdateDataset(ctx, datasetPath, &client.DatasetUpdateOptions{Comments: pvc}); err != nil {
		s.driver.Log().Error(err, "Failed to record the PVC in a volume's dataset comments", "dataset", datasetPath, "pvc", pvc)
	}
	if err := s.driver.Client().SetDatasetUserProperty(ctx, datasetPath, volumePVCProperty, pvc); err != nil {
		s.driver.Log().Error(err, "Failed to record the PVC on a volume's dataset", "dataset", datasetPath, "pvc", pvc)
	}
}
