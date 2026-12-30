package client

import (
	"context"
	"fmt"
	"regexp"
)

// TrueNAS API methods for one-time replication and jobs.
const (
	methodReplicationRunOnetime = "replication.run_onetime"
	methodCoreJobAbort          = "core.job_abort"
	methodDatasetRename         = "pool.dataset.rename"
)

// Settings of a one-time replication that copies one snapshot to a new dataset on
// the same TrueNAS.
const (
	replicationDirectionPush  = "PUSH"
	replicationTransportLocal = "LOCAL"
	replicationRetentionNone  = "NONE"
	// replicationReadonlyIgnore leaves the copy writable.
	replicationReadonlyIgnore = "IGNORE"
	// EncryptionKeyLocationTrueNAS keeps a copy's encryption key in TrueNAS's
	// database, as it does for a dataset created with a key.
	EncryptionKeyLocationTrueNAS = "$TrueNAS"
	EncryptionKeyFormatHex       = "HEX"
	EncryptionKeyFormatPass      = "PASSPHRASE"
)

// Job states core.get_jobs reports for a job still running.
const (
	jobStateWaiting = "WAITING"
	jobStateRunning = "RUNNING"
)

// LocalCopy describes a copy of the snapshot Source@Snapshot to the new dataset
// Target. Without an EncryptionKey the copy takes its parent's encryption, as a new
// dataset does.
type LocalCopy struct {
	Source, Snapshot, Target string
	EncryptionKey            string
	EncryptionKeyFormat      string
}

// replicationOnetime is the argument of replication.run_onetime.
type replicationOnetime struct {
	Direction             string   `json:"direction"`
	Transport             string   `json:"transport"`
	SourceDatasets        []string `json:"source_datasets"`
	TargetDataset         string   `json:"target_dataset"`
	Recursive             bool     `json:"recursive"`
	NameRegex             string   `json:"name_regex"`
	RetentionPolicy       string   `json:"retention_policy"`
	Readonly              string   `json:"readonly"`
	OnlyFromScratch       bool     `json:"only_from_scratch"`
	Properties            bool     `json:"properties"`
	Encryption            bool     `json:"encryption"`
	EncryptionKey         string   `json:"encryption_key,omitempty"`
	EncryptionKeyFormat   string   `json:"encryption_key_format,omitempty"`
	EncryptionKeyLocation string   `json:"encryption_key_location,omitempty"`
}

// StartLocalCopy starts copying a snapshot to a new dataset with a one-time local
// replication and returns the job's ID. The copy shares no blocks or history with
// its source, and leaves out the source's properties.
func (c *Client) StartLocalCopy(ctx context.Context, cp LocalCopy) (int, error) {
	args := replicationOnetime{
		Direction:       replicationDirectionPush,
		Transport:       replicationTransportLocal,
		SourceDatasets:  []string{cp.Source},
		TargetDataset:   cp.Target,
		NameRegex:       "^" + regexp.QuoteMeta(cp.Snapshot) + "$",
		RetentionPolicy: replicationRetentionNone,
		Readonly:        replicationReadonlyIgnore,
		OnlyFromScratch: true,
	}
	if cp.EncryptionKey != "" {
		args.Encryption = true
		args.EncryptionKey = cp.EncryptionKey
		args.EncryptionKeyFormat = cp.EncryptionKeyFormat
		args.EncryptionKeyLocation = EncryptionKeyLocationTrueNAS
	}
	var id int
	if err := c.Call(ctx, methodReplicationRunOnetime, []any{args}, &id); err != nil {
		return 0, fmt.Errorf("failed to start copying %s@%s to %s: %w", cp.Source, cp.Snapshot, cp.Target, err)
	}
	return id, nil
}

// RunningCopy is a one-time replication still running.
type RunningCopy struct {
	JobID          int
	Source, Target string
	// NameRegex selects the snapshot it copies.
	NameRegex string
}

// RunningLocalCopies returns the one-time replications still running.
func (c *Client) RunningLocalCopies(ctx context.Context) ([]RunningCopy, error) {
	filters := [][]any{
		{"method", "=", methodReplicationRunOnetime},
		{"state", "in", []string{jobStateWaiting, jobStateRunning}},
	}
	var jobs []struct {
		ID        int                  `json:"id"`
		Arguments []replicationOnetime `json:"arguments"`
	}
	if err := c.Call(ctx, methodCoreGetJobs, []any{filters}, &jobs); err != nil {
		return nil, fmt.Errorf("failed to list running copies: %w", err)
	}
	copies := make([]RunningCopy, 0, len(jobs))
	for _, j := range jobs {
		if len(j.Arguments) == 0 {
			continue
		}
		a := j.Arguments[0]
		rc := RunningCopy{JobID: j.ID, Target: a.TargetDataset, NameRegex: a.NameRegex}
		if len(a.SourceDatasets) > 0 {
			rc.Source = a.SourceDatasets[0]
		}
		copies = append(copies, rc)
	}
	return copies, nil
}

// WaitForJob waits for the job id to finish, returning its error if it failed,
// or ctx's error if ctx ends first, with the job still running.
func (c *Client) WaitForJob(ctx context.Context, id int) error {
	return c.waitForJob(ctx, id)
}

// AbortJob aborts the running job id.
func (c *Client) AbortJob(ctx context.Context, id int) error {
	if err := c.Call(ctx, methodCoreJobAbort, []any{id}, nil); err != nil {
		return fmt.Errorf("failed to abort job %d: %w", id, err)
	}
	return nil
}

// datasetRenameOptions is the second argument of pool.dataset.rename. TrueNAS 27
// refuses a rename without force, which skips its checks for shares and other
// uses of the dataset.
type datasetRenameOptions struct {
	NewName string `json:"new_name"`
	Force   bool   `json:"force"`
}

// RenameDataset renames the dataset from to to, with its snapshots. The caller
// makes sure nothing uses it.
func (c *Client) RenameDataset(ctx context.Context, from, to string) error {
	if err := c.Call(ctx, methodDatasetRename, []any{from, datasetRenameOptions{NewName: to, Force: true}}, nil); err != nil {
		return fmt.Errorf("failed to rename dataset %s to %s: %w", from, to, err)
	}
	return nil
}
