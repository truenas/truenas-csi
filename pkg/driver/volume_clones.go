package driver

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/client"
)

// refuseIfCloned fails while any dataset was cloned from a snapshot of the
// volume's dataset: a volume cloned from it, or one restored from its
// VolumeSnapshots. Those depend on the dataset's snapshots, which deleting it
// would take along. FailedPrecondition makes the CO retry, so the delete goes
// through once they are gone.
func (s *ControllerServer) refuseIfCloned(ctx context.Context, volumeID, datasetPath string) error {
	clones, err := s.driver.Client().DatasetClones(ctx, datasetPath)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to check volume %s for volumes cloned from it, so it was not deleted: %v", volumeID, err)
	}
	if len(clones) > 0 {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s cannot be deleted while volumes cloned or restored from it exist (%s); it is deleted once they are",
			volumeID, strings.Join(clones, ", "))
	}
	return nil
}

// deleteVolumeDataset deletes the volume's dataset and its snapshots, unless a
// dataset was cloned from one of them. TrueNAS 25.10 refuses such a delete
// itself, but from TrueNAS 26 on a recursive delete destroys the clones along
// with it. The check and the delete hold cloneSnapshotMu, so the driver cannot
// clone the volume in between.
func (s *ControllerServer) deleteVolumeDataset(ctx context.Context, volumeID, datasetPath string) error {
	s.cloneSnapshotMu.Lock()
	defer s.cloneSnapshotMu.Unlock()

	if err := s.refuseIfCloned(ctx, volumeID, datasetPath); err != nil {
		return err
	}
	err := s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
	if err != nil && !client.IsNotFoundError(err) {
		return status.Errorf(codes.Internal, "failed to delete volume: %v", err)
	}
	return nil
}
