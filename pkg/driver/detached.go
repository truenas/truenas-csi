package driver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"path"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/client"
)

// StorageClass parameters that make a volume created from a snapshot or from
// another volume a full copy, sharing no blocks or history with its source,
// instead of a ZFS clone that depends on it.
const (
	paramDetachedVolumesFromSnapshots = "detachedVolumesFromSnapshots"
	paramDetachedVolumesFromVolumes   = "detachedVolumesFromVolumes"
)

const (
	// detachedCopySuffix names the dataset a copy is received into: the volume's
	// dataset name with it. It takes the volume's name once the copy is whole, so
	// a dataset under the volume's name is never a partial copy.
	detachedCopySuffix = "-csi-copy"
	// detachedCopySnapshotPrefix names the snapshot taken of a source volume to
	// copy it. It goes once the copy is whole.
	detachedCopySnapshotPrefix = "csi-copy-"
	// copyEncryptionKeyBytes is the size of a key generated for an encrypted copy.
	copyEncryptionKeyBytes = 32
)

// detachedCopyMargin is how long before the CO's deadline a CreateVolume stops
// waiting for its copy and returns, leaving the copy running. A var for tests.
var detachedCopyMargin = 5 * time.Second

// detachedRequested reports whether the StorageClass parameter param asks for
// detached volumes.
func detachedRequested(parameters map[string]string, param string) bool {
	return strings.EqualFold(parameters[param], "true")
}

// detachedCopyDataset is the dataset a copy for the volume datasetPath is received
// into.
func detachedCopyDataset(datasetPath string) string {
	return datasetPath + detachedCopySuffix
}

// detachedCopySnapshotName is the name of the snapshot of a source volume taken to
// copy it for volumeID.
func detachedCopySnapshotName(volumeID string) string {
	return detachedCopySnapshotPrefix + strings.ReplaceAll(volumeID, "/", "-")
}

// copySnapshotDetached makes datasetPath a detached copy of the snapshot
// snapshotID (dataset@name).
func (s *ControllerServer) copySnapshotDetached(ctx context.Context, volumeID, snapshotID, datasetPath string, parameters map[string]string) error {
	snapshot, err := s.driver.Client().GetSnapshot(ctx, snapshotID)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to look up snapshot %s: %v", snapshotID, err)
	}
	if snapshot == nil {
		return status.Errorf(codes.NotFound, "source snapshot %s not found", snapshotID)
	}
	return s.copyDetached(ctx, volumeID, snapshotID, datasetPath, parameters)
}

// copyVolumeDetached makes datasetPath a detached copy of the volume dataset
// source, through a snapshot of it taken once and reused by retries.
func (s *ControllerServer) copyVolumeDetached(ctx context.Context, volumeID, source, datasetPath string, parameters map[string]string) error {
	name := detachedCopySnapshotName(volumeID)
	snapshotID := source + "@" + name
	snapshot, err := s.driver.Client().GetSnapshot(ctx, snapshotID)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to look up snapshot %s: %v", snapshotID, err)
	}
	if snapshot == nil {
		if _, err := s.driver.Client().CreateSnapshot(ctx, source, name, false); err != nil {
			return status.Errorf(codes.Internal, "failed to snapshot %s to copy it: %v", source, err)
		}
	}
	if err := s.copyDetached(ctx, volumeID, snapshotID, datasetPath, parameters); err != nil {
		return err
	}

	// The source may have been deleted, and kept only while it was copied.
	s.cloneSnapshotMu.Lock()
	defer s.cloneSnapshotMu.Unlock()
	if err := s.driver.Client().DeleteSnapshot(ctx, snapshotID); err != nil && !client.IsNotFoundError(err) {
		s.driver.Log().Error(err, "Failed to delete the snapshot a detached copy was made from", "snapshot", snapshotID)
	}
	s.reapDeletedVolume(ctx, source)
	return nil
}

// copyDetached makes datasetPath a copy of the snapshot snapshotID that shares no
// blocks or history with it, so deleting either never touches the other. The copy
// runs on TrueNAS as a job. When it outlasts the CO's deadline, this returns
// Aborted with the copy still running, and the CO's retry waits for the same copy.
// cloneSnapshotMu is held for reading while a copy starts or is finished, so the
// startup sweep never takes one that is in use.
func (s *ControllerServer) copyDetached(ctx context.Context, volumeID, snapshotID, datasetPath string, parameters map[string]string) error {
	source, snapshot, _ := strings.Cut(snapshotID, "@")
	target := detachedCopyDataset(datasetPath)

	jobID, err := s.startDetachedCopy(ctx, volumeID, source, snapshot, target, datasetPath, parameters)
	if err != nil {
		return err
	}
	if jobID != 0 {
		if err := s.waitForCopy(ctx, volumeID, jobID); err != nil {
			return err
		}
	}

	s.cloneSnapshotMu.RLock()
	defer s.cloneSnapshotMu.RUnlock()
	// The copy brought the snapshot it was made from; the volume starts with none.
	snapshots, err := s.driver.Client().ListSnapshots(ctx, target)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to list the snapshots of the copy %s: %v", target, err)
	}
	for _, snap := range snapshots {
		if err := s.driver.Client().DeleteSnapshot(ctx, snap.Name); err != nil && !client.IsNotFoundError(err) {
			return status.Errorf(codes.Internal, "failed to delete the snapshot the copy %s brought: %v", target, err)
		}
	}
	if err := s.driver.Client().RenameDataset(ctx, target, datasetPath); err != nil {
		return status.Errorf(codes.Internal, "failed to give the copy for volume %s its name: %v", volumeID, err)
	}
	s.driver.Log().Info("Copied a snapshot to a detached volume", "volumeId", volumeID, "snapshot", snapshotID)
	return nil
}

// startDetachedCopy returns the job copying into target, starting it unless an
// earlier attempt's copy is still running, or 0 when an earlier attempt's copy is
// already whole: one that finished after that attempt stopped waiting. Whatever a
// failed or interrupted attempt received is deleted before starting over.
func (s *ControllerServer) startDetachedCopy(ctx context.Context, volumeID, source, snapshot, target, datasetPath string, parameters map[string]string) (int, error) {
	s.cloneSnapshotMu.RLock()
	defer s.cloneSnapshotMu.RUnlock()

	if jobID, err := s.runningCopyInto(ctx, target); err != nil || jobID != 0 {
		if err != nil {
			return 0, status.Errorf(codes.Internal, "failed to look for a copy in progress for volume %s: %v", volumeID, err)
		}
		return jobID, nil
	}
	// ZFS creates the snapshot a copy brings only once all of it has arrived, so a
	// copy that holds it is whole, even with its job long forgotten.
	received, err := s.driver.Client().GetSnapshot(ctx, target+"@"+snapshot)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "failed to check the copy %s: %v", target, err)
	}
	if received != nil {
		return 0, nil
	}
	cp, err := s.detachedCopy(ctx, source, snapshot, target, datasetPath, parameters)
	if err != nil {
		return 0, err
	}
	err = s.driver.Client().DeleteDataset(ctx, target, &client.DatasetDeleteOptions{Recursive: true, Force: true})
	if err != nil && !client.IsNotFoundError(err) {
		return 0, status.Errorf(codes.Internal, "failed to delete the partial copy %s: %v", target, err)
	}
	jobID, err := s.driver.Client().StartLocalCopy(ctx, cp)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "failed to start copying for volume %s: %v", volumeID, err)
	}
	s.driver.Log().Info("Copying a snapshot for a detached volume", "volumeId", volumeID, "snapshot", source+"@"+snapshot, "job", jobID)
	return jobID, nil
}

// runningCopyInto returns the job still copying into target, or 0.
func (s *ControllerServer) runningCopyInto(ctx context.Context, target string) (int, error) {
	copies, err := s.driver.Client().RunningLocalCopies(ctx)
	if err != nil {
		return 0, err
	}
	for _, c := range copies {
		if c.Target == target {
			return c.JobID, nil
		}
	}
	return 0, nil
}

// waitForCopy waits for the copy job until shortly before ctx's deadline. A copy
// that is still running returns Aborted, which the CO retries; after a failed one
// the retry deletes what it received and starts over.
func (s *ControllerServer) waitForCopy(ctx context.Context, volumeID string, jobID int) error {
	waitCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithDeadline(ctx, deadline.Add(-detachedCopyMargin))
		defer cancel()
	}
	err := s.driver.Client().WaitForJob(waitCtx, jobID)
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case waitCtx.Err() != nil:
		return status.Errorf(codes.Aborted,
			"volume %s is still being copied (TrueNAS job %d); the copy goes on, and the next attempt waits for it", volumeID, jobID)
	}
	return status.Errorf(codes.Internal, "copying for volume %s failed: %v", volumeID, err)
}

// detachedCopy returns the copy of source@snapshot into target, encrypted as the
// StorageClass asks. Without encryption parameters the copy takes its parent's
// encryption, like a new volume. A copy of an encrypted source that would end up
// unencrypted is refused: replication decrypts what it copies.
func (s *ControllerServer) detachedCopy(ctx context.Context, source, snapshot, target, datasetPath string, parameters map[string]string) (client.LocalCopy, error) {
	cp := client.LocalCopy{Source: source, Snapshot: snapshot, Target: target}
	enc := parseEncryptionOptions(parameters)
	if enc == nil {
		src, err := s.driver.Client().GetDataset(ctx, source)
		if err != nil {
			return cp, status.Errorf(codes.Internal, "failed to look up %s: %v", source, err)
		}
		if !src.Encrypted {
			return cp, nil
		}
		parent, err := s.driver.Client().GetDataset(ctx, path.Dir(datasetPath))
		if err != nil {
			return cp, status.Errorf(codes.Internal, "failed to look up %s: %v", path.Dir(datasetPath), err)
		}
		if !parent.Encrypted {
			return cp, status.Errorf(codes.InvalidArgument,
				"%s is encrypted, but a detached copy of it would be stored unencrypted: set %s in the StorageClass", source, paramEncryption)
		}
		return cp, nil
	}

	if enc.Algorithm != defaultEncryptionAlgorithm || enc.Pbkdf2iters != 0 {
		return cp, status.Errorf(codes.InvalidArgument,
			"detached copies are encrypted with %s and default key settings, so %s and %s cannot be used with %s or %s",
			defaultEncryptionAlgorithm, paramEncryptionAlgorithm, paramEncryptionPBKDF2Iters, paramDetachedVolumesFromSnapshots, paramDetachedVolumesFromVolumes)
	}
	switch {
	case enc.Passphrase != nil:
		cp.EncryptionKey, cp.EncryptionKeyFormat = *enc.Passphrase, client.EncryptionKeyFormatPass
	case enc.Key != nil:
		cp.EncryptionKey, cp.EncryptionKeyFormat = *enc.Key, client.EncryptionKeyFormatHex
	default:
		key := make([]byte, copyEncryptionKeyBytes)
		if _, err := rand.Read(key); err != nil {
			return cp, status.Errorf(codes.Internal, "failed to generate an encryption key: %v", err)
		}
		cp.EncryptionKey, cp.EncryptionKeyFormat = hex.EncodeToString(key), client.EncryptionKeyFormatHex
	}
	return cp, nil
}

// discardDetachedCopy gives up on the copy for a volume that was never created,
// which the CO deletes when its claim goes while CreateVolume was still copying:
// the copy is aborted, and what it received and the snapshot it copied from go.
// Failures are logged; the startup sweep finishes the job.
func (s *ControllerServer) discardDetachedCopy(ctx context.Context, volumeID, datasetPath string) {
	target := detachedCopyDataset(datasetPath)
	jobID, err := s.runningCopyInto(ctx, target)
	if err != nil {
		s.driver.Log().Error(err, "Failed to look for a copy in progress", "volumeId", volumeID)
		return
	}
	if jobID != 0 {
		if err := s.driver.Client().AbortJob(ctx, jobID); err != nil {
			s.driver.Log().Error(err, "Failed to abort the copy for a deleted volume", "volumeId", volumeID, "job", jobID)
		}
		s.driver.Log().Info("Aborted the copy for a volume deleted before it was created", "volumeId", volumeID, "job", jobID)
	}
	if err := s.driver.Client().DeleteDataset(ctx, target, &client.DatasetDeleteOptions{Recursive: true, Force: true}); err != nil && !client.IsNotFoundError(err) {
		s.driver.Log().Error(err, "Failed to delete the copy for a deleted volume", "dataset", target)
	}

	ids, err := s.driver.Client().FindSnapshotIDsByName(ctx, detachedCopySnapshotName(volumeID))
	if err != nil {
		s.driver.Log().Error(err, "Failed to look for the snapshot a deleted volume was being copied from", "volumeId", volumeID)
		return
	}
	s.cloneSnapshotMu.Lock()
	defer s.cloneSnapshotMu.Unlock()
	for _, id := range ids {
		if err := s.driver.Client().DeleteSnapshot(ctx, id); err != nil && !client.IsNotFoundError(err) {
			s.driver.Log().Error(err, "Failed to delete the snapshot a deleted volume was being copied from", "snapshot", id)
			continue
		}
		dataset, _, _ := strings.Cut(id, "@")
		s.reapDeletedVolume(ctx, dataset)
	}
}

// sweepDetachedCopies deletes what copies no job is running for left behind: the
// datasets they were received into and the snapshots they were made from.
func (s *ControllerServer) sweepDetachedCopies(ctx context.Context) {
	if err := s.driver.Client().WaitConnected(ctx); err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, cloneSnapshotSweepTimeout)
	defer cancel()

	s.cloneSnapshotMu.Lock()
	defer s.cloneSnapshotMu.Unlock()

	running, err := s.driver.Client().RunningLocalCopies(ctx)
	if err != nil {
		s.driver.Log().Error(err, "Failed to list running copies, leaving leftover copies in place")
		return
	}
	inUse := map[string]bool{}
	for _, c := range running {
		inUse[c.Target] = true
		inUse[c.Source+"@"+c.NameRegex] = true
	}

	targets, err := s.driver.Client().FindDatasetsByNameSuffix(ctx, detachedCopySuffix)
	if err != nil {
		s.driver.Log().Error(err, "Failed to look for leftover copies")
	}
	for _, target := range targets {
		if inUse[target] {
			continue
		}
		if err := s.driver.Client().DeleteDataset(ctx, target, &client.DatasetDeleteOptions{Recursive: true, Force: true}); err != nil && !client.IsNotFoundError(err) {
			s.driver.Log().Error(err, "Failed to delete a leftover copy", "dataset", target)
			continue
		}
		s.driver.Log().Info("Deleted a copy left by a detached volume that was never created", "dataset", target)
	}

	ids, err := s.driver.Client().FindSnapshotIDsByNamePrefix(ctx, detachedCopySnapshotPrefix)
	if err != nil {
		s.driver.Log().Error(err, "Failed to look for leftover copy snapshots")
		return
	}
	for _, id := range ids {
		dataset, name, _ := strings.Cut(id, "@")
		if inUse[dataset+"@^"+regexp.QuoteMeta(name)+"$"] {
			continue
		}
		if err := s.driver.Client().DeleteSnapshot(ctx, id); err != nil && !client.IsNotFoundError(err) {
			s.driver.Log().Error(err, "Failed to delete a leftover copy snapshot", "snapshot", id)
			continue
		}
		s.reapDeletedVolume(ctx, dataset)
	}
}
