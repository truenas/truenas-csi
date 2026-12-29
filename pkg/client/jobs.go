package client

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// TrueNAS API method names for jobs
const (
	methodCoreGetJobs = "core.get_jobs"
)

// Job states core.get_jobs reports for a finished job.
const (
	jobStateSuccess = "SUCCESS"
	jobStateFailed  = "FAILED"
	jobStateAborted = "ABORTED"
)

// jobPollInterval is how often waitForJob asks TrueNAS whether a job is done.
const jobPollInterval = 250 * time.Millisecond

// job is a TrueNAS job as core.get_jobs reports it.
type job struct {
	ID    int    `json:"id"`
	State string `json:"state"`
	Error string `json:"error"`
}

// waitForJob waits for the job id to finish, returning its error if it failed. A
// call to a method that runs as a job returns as soon as the job starts.
func (c *Client) waitForJob(ctx context.Context, id int) error {
	for {
		var jobs []job
		if err := c.Call(ctx, methodCoreGetJobs, []any{[][]any{{"id", "=", id}}}, &jobs); err != nil {
			return fmt.Errorf("failed to check on job %d: %w", id, err)
		}
		if len(jobs) == 0 {
			return fmt.Errorf("job %d not found", id)
		}
		switch jobs[0].State {
		case jobStateSuccess:
			return nil
		case jobStateFailed, jobStateAborted:
			return fmt.Errorf("job %d %s: %s", id, strings.ToLower(jobs[0].State), jobs[0].Error)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(jobPollInterval):
		}
	}
}
