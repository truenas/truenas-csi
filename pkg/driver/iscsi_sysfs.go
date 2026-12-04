package driver

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// sysfsRoot is where sysfs is mounted. Overridable in tests.
var sysfsRoot = "/sys"

// iscsiTarget is a target the node is logged in to, as the kernel reports it.
type iscsiTarget struct {
	IQN     string
	Portals []string
}

// iscsiTargetForDevice returns the target behind a block device, read from sysfs.
// A multipath device (dm-*) is resolved through its slaves, every one of which must
// belong to the same target. It returns an error when the device is not backed by an
// iSCSI session.
//
// This is what lets a volume without a connector file be logged out: the staging
// mount still names the device, and the kernel knows which session the device
// belongs to.
func iscsiTargetForDevice(device string) (*iscsiTarget, error) {
	name := filepath.Base(device)
	// /dev/mapper/<name> and /dev/disk/by-* entries are links to the kernel name.
	if resolved, err := filepath.EvalSymlinks(device); err == nil {
		name = filepath.Base(resolved)
	}

	disks := []string{name}
	if slaves, err := os.ReadDir(filepath.Join(sysfsRoot, "block", name, "slaves")); err == nil && len(slaves) > 0 {
		disks = disks[:0]
		for _, s := range slaves {
			disks = append(disks, s.Name())
		}
	}

	var target *iscsiTarget
	for _, disk := range disks {
		deviceDir, err := filepath.EvalSymlinks(filepath.Join(sysfsRoot, "block", disk, "device"))
		if err != nil {
			return nil, fmt.Errorf("failed to resolve the SCSI device of %s: %w", disk, err)
		}
		sessionDir := enclosingISCSISessionDir(deviceDir)
		if sessionDir == "" {
			return nil, fmt.Errorf("%s is not backed by an iSCSI session", disk)
		}
		t, err := readISCSISession(sessionDir)
		if err != nil {
			return nil, err
		}
		if target, err = mergeISCSITargets(target, t); err != nil {
			return nil, fmt.Errorf("device %s: %w", device, err)
		}
	}
	return target, nil
}

// iscsiTargetByName returns the target the node is logged in to whose name ends in
// ":<targetName>", or nil when there is none. The controller gives every volume a
// target of its own, named by makeISCSITargetSuffix, so this finds a volume's
// session even when no device or mount is left to start from: a raw block volume, or
// an unstage retried after the unmount succeeded and the logout did not.
//
// The appliance's basename is not needed, and not assumed: it is whatever precedes
// the name. Sessions to the same name under two different basenames are refused
// rather than guessed between.
func iscsiTargetByName(targetName string) (*iscsiTarget, error) {
	classDir := filepath.Join(sysfsRoot, "class", "iscsi_session")
	entries, err := os.ReadDir(classDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // iscsi_tcp is not loaded, so nothing is logged in.
		}
		return nil, fmt.Errorf("failed to list iSCSI sessions: %w", err)
	}

	suffix := ":" + targetName
	var target *iscsiTarget
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(classDir, e.Name(), "targetname"))
		if err != nil || !strings.HasSuffix(strings.TrimSpace(string(data)), suffix) {
			continue
		}
		// /sys/class/iscsi_session/sessionN links to <host>/sessionN/iscsi_session/sessionN.
		classEntry, err := filepath.EvalSymlinks(filepath.Join(classDir, e.Name()))
		if err != nil {
			return nil, fmt.Errorf("failed to resolve iSCSI session %s: %w", e.Name(), err)
		}
		t, err := readISCSISession(filepath.Dir(filepath.Dir(classEntry)))
		if err != nil {
			return nil, err
		}
		if target, err = mergeISCSITargets(target, t); err != nil {
			return nil, fmt.Errorf("target name %s: %w", targetName, err)
		}
	}
	return target, nil
}

// enclosingISCSISessionDir returns the sessionN directory a SCSI device sits under
// (…/hostH/sessionN/targetH:C:T/H:C:T:L), or "" when it has none.
func enclosingISCSISessionDir(deviceDir string) string {
	root := filepath.Clean(sysfsRoot)
	for dir := filepath.Clean(deviceDir); dir != root && dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		if isISCSISessionName(filepath.Base(dir)) {
			return dir
		}
	}
	return ""
}

func isISCSISessionName(name string) bool {
	n, ok := strings.CutPrefix(name, "session")
	return ok && n != "" && isAllDigits(n)
}

// readISCSISession reads the target name and the portals of an iSCSI session from
// its sessionN directory.
func readISCSISession(sessionDir string) (*iscsiTarget, error) {
	session := filepath.Base(sessionDir)
	data, err := os.ReadFile(filepath.Join(sessionDir, "iscsi_session", session, "targetname"))
	if err != nil {
		return nil, fmt.Errorf("failed to read the target name of iSCSI %s: %w", session, err)
	}
	iqn := strings.TrimSpace(string(data))
	if iqn == "" {
		return nil, fmt.Errorf("iSCSI %s has no target name", session)
	}

	connections, err := filepath.Glob(filepath.Join(sessionDir, "connection*", "iscsi_connection", "connection*"))
	if err != nil {
		return nil, err
	}
	target := &iscsiTarget{IQN: iqn}
	for _, conn := range connections {
		addr, err := os.ReadFile(filepath.Join(conn, "persistent_address"))
		if err != nil {
			continue
		}
		port, err := os.ReadFile(filepath.Join(conn, "persistent_port"))
		if err != nil {
			continue
		}
		portal := net.JoinHostPort(strings.TrimSpace(string(addr)), strings.TrimSpace(string(port)))
		if !slices.Contains(target.Portals, portal) {
			target.Portals = append(target.Portals, portal)
		}
	}
	if len(target.Portals) == 0 {
		return nil, fmt.Errorf("iSCSI %s to %s has no connection with a portal", session, iqn)
	}
	return target, nil
}

// mergeISCSITargets adds the portals of b to a. Both must name the same target.
func mergeISCSITargets(a, b *iscsiTarget) (*iscsiTarget, error) {
	if a == nil {
		return b, nil
	}
	if a.IQN != b.IQN {
		return nil, fmt.Errorf("sessions to more than one target (%s, %s)", a.IQN, b.IQN)
	}
	for _, p := range b.Portals {
		if !slices.Contains(a.Portals, p) {
			a.Portals = append(a.Portals, p)
		}
	}
	return a, nil
}
