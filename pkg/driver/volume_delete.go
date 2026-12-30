package driver

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/client"
)

// volumeDeletedProperty marks the dataset of a volume that was deleted while
// volumes cloned from it or its VolumeSnapshots still needed it. The value is when
// it was deleted. The dataset goes when the last of them does.
const volumeDeletedProperty = "truenas-csi:deleted"

// volumeSnapshotName matches the names the external-snapshotter gives the
// snapshots of VolumeSnapshots: "snapshot-" and the VolumeSnapshot's UID.
var volumeSnapshotName = regexp.MustCompile(`^snapshot-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// volumeDependents returns what still needs a volume's dataset: the datasets
// cloned from its snapshots, which are volumes cloned or restored from it, and its
// VolumeSnapshots and the snapshots detached copies are being made from.
// Snapshots its snapshot task or an administrator took are not among them; they
// go with the dataset.
func (s *ControllerServer) volumeDependents(ctx context.Context, datasetPath string) (clones, snapshots []string, err error) {
	clones, err = s.driver.Client().DatasetClones(ctx, datasetPath)
	if err != nil {
		return nil, nil, err
	}
	all, err := s.driver.Client().ListSnapshots(ctx, datasetPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list the snapshots of %s: %w", datasetPath, err)
	}
	for _, snapshot := range all {
		if _, name, _ := strings.Cut(snapshot.Name, "@"); volumeSnapshotName.MatchString(name) || strings.HasPrefix(name, detachedCopySnapshotPrefix) {
			snapshots = append(snapshots, snapshot.Name)
		}
	}
	return clones, snapshots, nil
}

// deleteOrKeepVolumeDataset deletes a volume's dataset, or, while volumes cloned
// from it or its VolumeSnapshots still need it, marks it deleted and keeps it.
// Either way the volume is gone as far as the CO is concerned: its VolumeSnapshots
// stay usable, as the CSI spec asks, and the volumes cloned or restored from it
// keep their data, which a recursive delete would destroy from TrueNAS 26 on.
// Holds cloneSnapshotMu, so the driver cannot clone the volume between the check
// and the delete.
func (s *ControllerServer) deleteOrKeepVolumeDataset(ctx context.Context, volumeID, datasetPath string) error {
	s.cloneSnapshotMu.Lock()
	defer s.cloneSnapshotMu.Unlock()

	dataset, err := s.driver.Client().GetDataset(ctx, datasetPath)
	if err != nil {
		if client.IsNotFoundError(err) {
			return nil
		}
		return status.Errorf(codes.Internal, "failed to look up volume %s, so it was not deleted: %v", volumeID, err)
	}
	clones, snapshots, err := s.volumeDependents(ctx, datasetPath)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to check what still needs volume %s, so it was not deleted: %v", volumeID, err)
	}
	if len(clones) > 0 || len(snapshots) > 0 {
		deletedAt := time.Now().UTC().Format(time.RFC3339)
		if err := s.driver.Client().SetDatasetUserProperty(ctx, datasetPath, volumeDeletedProperty, deletedAt); err != nil {
			return status.Errorf(codes.Internal, "failed to mark volume %s deleted: %v", volumeID, err)
		}
		s.driver.Log().Info("Volume deleted; its dataset is kept until the volumes cloned from it and its VolumeSnapshots are deleted",
			"volumeId", volumeID, "clones", clones, "volumeSnapshots", snapshots)
		return nil
	}
	if err := s.destroyVolumeDataset(ctx, dataset); err != nil {
		return status.Errorf(codes.Internal, "failed to delete volume: %v", err)
	}
	return nil
}

// destroyVolumeDataset deletes a dataset nothing needs any more, with its
// snapshots, then the deleted volume it was cloned from, if that was kept only for
// it. Called with cloneSnapshotMu held.
func (s *ControllerServer) destroyVolumeDataset(ctx context.Context, dataset *client.Dataset) error {
	err := s.driver.Client().DeleteDataset(ctx, dataset.Name, &client.DatasetDeleteOptions{Recursive: true, Force: true})
	if err != nil && !client.IsNotFoundError(err) {
		return err
	}
	// ZFS destroyed the snapshot it was cloned from, if that had been deleted.
	if origin, _, ok := strings.Cut(dataset.Origin, "@"); ok {
		s.reapDeletedVolume(ctx, origin)
	}
	return nil
}

// reapDeletedVolume deletes the dataset of a deleted volume once nothing needs it
// any more. Failures are logged: the next DeleteSnapshot or delete of a clone, or
// the next controller start, tries again. Called with cloneSnapshotMu held.
func (s *ControllerServer) reapDeletedVolume(ctx context.Context, datasetPath string) {
	dataset, err := s.driver.Client().GetDataset(ctx, datasetPath)
	if err != nil {
		if !client.IsNotFoundError(err) {
			s.driver.Log().Error(err, "Failed to look up a deleted volume's dataset", "dataset", datasetPath)
		}
		return
	}
	if !volumeDeleted(dataset) {
		return
	}
	clones, snapshots, err := s.volumeDependents(ctx, datasetPath)
	if err != nil {
		s.driver.Log().Error(err, "Failed to check what still needs a deleted volume's dataset", "dataset", datasetPath)
		return
	}
	if len(clones) > 0 || len(snapshots) > 0 {
		return
	}
	if err := s.destroyVolumeDataset(ctx, dataset); err != nil {
		s.driver.Log().Error(err, "Failed to delete a deleted volume's dataset that nothing needs any more", "dataset", datasetPath)
		return
	}
	s.driver.Log().Info("Deleted the dataset of a deleted volume, which nothing needs any more", "dataset", datasetPath)
}

// sweepDeletedVolumes deletes the datasets of deleted volumes that nothing needs
// any more, which a failed or interrupted delete left behind.
func (s *ControllerServer) sweepDeletedVolumes(ctx context.Context) {
	if err := s.driver.Client().WaitConnected(ctx); err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, cloneSnapshotSweepTimeout)
	defer cancel()

	s.cloneSnapshotMu.Lock()
	defer s.cloneSnapshotMu.Unlock()

	datasets, err := s.driver.Client().DatasetsWithUserProperty(ctx, volumeDeletedProperty)
	if err != nil {
		s.driver.Log().Error(err, "Failed to look for the datasets of deleted volumes")
		return
	}
	for _, dataset := range datasets {
		s.reapDeletedVolume(ctx, dataset.Name)
	}
}

// volumeDeleted reports whether dataset belongs to a volume that was deleted and
// is kept only for its clones and VolumeSnapshots.
func volumeDeleted(dataset *client.Dataset) bool {
	return dataset.UserProperties[volumeDeletedProperty] != ""
}
