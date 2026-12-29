package client

import (
	"context"
	"fmt"
)

// TrueNAS API method names for filesystem operations
const (
	methodFilesystemChown = "filesystem.chown"
)

// chownParams are filesystem.chown's parameters. It does not recurse unless told
// to.
type chownParams struct {
	Path  string `json:"path"`
	User  string `json:"user,omitempty"`
	Group string `json:"group,omitempty"`
}

// Chown gives path, and nothing under it, to the user and group named.
func (c *Client) Chown(ctx context.Context, path, user, group string) error {
	var jobID int
	if err := c.Call(ctx, methodFilesystemChown, []any{chownParams{Path: path, User: user, Group: group}}, &jobID); err != nil {
		return fmt.Errorf("failed to change the owner of %s: %w", path, err)
	}
	if err := c.waitForJob(ctx, jobID); err != nil {
		return fmt.Errorf("failed to change the owner of %s: %w", path, err)
	}
	return nil
}
