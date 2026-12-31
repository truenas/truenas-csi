package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	iscsilib "github.com/kubernetes-csi/csi-lib-iscsi/iscsi"

	"k8s.io/mount-utils"
)

// StorageClass parameter keys for iSCSI configuration
const (
	paramCHAPUsername       = "iscsi.chapUsername"
	paramCHAPPassword       = "iscsi.chapPassword"
	paramCHAPUsernameIn     = "iscsi.chapUsernameIn"
	paramCHAPPasswordIn     = "iscsi.chapPasswordIn"
	paramMultipathEnabled   = "iscsi.multipathEnabled"
	paramPersistentSessions = "iscsi.persistentSessions"

	// How often staging looks for the disk of the volume's LUN once logged in,
	// iscsiDeviceWaitInterval apart. The login itself is bounded separately; see
	// iscsiLoginTimeout.
	iscsiDeviceWaitAttempts = 10

	// iscsiVolumeLUN is the LUN the controller exports each volume as.
	iscsiVolumeLUN = 0

	// iscsiadmExitNoObjsFound is iscsiadm's ISCSI_ERR_NO_OBJS_FOUND: the record or
	// session asked about does not exist.
	iscsiadmExitNoObjsFound = 21

	// Filesystem types
	fsTypeXFS = "xfs"

	// Mount options
	mountOptionNouuid = "nouuid"
	mountOptionBind   = "bind"
)

// connectorDir holds the per-volume connector files for iSCSI and NVMe-oF. It must
// be backed by a host path in the node plugin's pod spec: it records which protocol
// and target each staged volume uses, and NodeUnstageVolume gets no publish context
// to fall back on, so losing it on a container restart strands staged volumes (see
// handlerForVolume for the recovery path). Overridable in tests.
var connectorDir = "/var/lib/truenas-csi/connectors"

var (
	// iscsiSysSessionDir lists the node's iSCSI sessions, and iscsiSysConnectionDir
	// their connections; overridable in tests.
	iscsiSysSessionDir    = "/sys/class/iscsi_session"
	iscsiSysConnectionDir = "/sys/class/iscsi_connection"

	// iscsiSysBlockDir lists the node's block devices, and iscsiSysSCSIHostDir its
	// SCSI hosts; overridable in tests.
	iscsiSysBlockDir    = "/sys/block"
	iscsiSysSCSIHostDir = "/sys/class/scsi_host"

	// iscsiDevDir holds the node's device files; overridable in tests.
	iscsiDevDir = "/dev"

	// iscsiDeviceWaitInterval separates the looks for a LUN's disk; overridable in
	// tests.
	iscsiDeviceWaitInterval = time.Second
)

const (
	// Entries in iscsiSysSessionDir are named session<N>, and the connections of
	// session N in iscsiSysConnectionDir connection<N>:<M>.
	iscsiSysSessionPrefix    = "session"
	iscsiSysConnectionPrefix = "connection"

	// Attributes of a session, and of a connection.
	iscsiSysTargetName        = "targetname"
	iscsiSysPersistentAddress = "persistent_address"
	iscsiSysPersistentPort    = "persistent_port"

	// iscsiSysSessionLUNDisks, given a LUN, matches the LUN's disk under a
	// session's directory: device/target<H:C:T>/<H:C:T:L>/block/<disk>.
	iscsiSysSessionLUNDisks = "device/target*/*:%d/block/*"

	// Under a disk in iscsiSysBlockDir: the devices built on it, the uuid of a
	// device-mapper device among them, and the file that makes the kernel read
	// the disk's size again.
	sysBlockHolders = "holders"
	sysBlockDMUUID  = "dm/uuid"
	sysBlockRescan  = "device/rescan"

	// multipathUUIDPrefix starts the device-mapper uuid of a multipath device.
	multipathUUIDPrefix = "mpath-"

	// sysSCSIHostScan is the file of a SCSI host that makes it look for new LUNs.
	sysSCSIHostScan = "scan"
)

// ISCSIHandler implements the ProtocolHandler interface for iSCSI volumes
type ISCSIHandler struct {
	mounter *mount.SafeFormatAndMount
	resizer *mount.ResizeFs
	log     logr.Logger
}

// ISCSIConfig holds iSCSI-specific configuration parsed from volume/publish contexts
type ISCSIConfig struct {
	TargetPortal       string
	TargetIQN          string
	LUN                int32
	CHAPUsername       string
	CHAPPassword       string
	CHAPUsernameIn     string
	CHAPPasswordIn     string
	MultipathEnabled   bool
	PersistentSessions bool
}

// NewISCSIHandler creates a new iSCSI protocol handler
func NewISCSIHandler(mounter *mount.SafeFormatAndMount, log logr.Logger) (*ISCSIHandler, error) {
	// Ensure connector directory exists
	if err := os.MkdirAll(connectorDir, 0o750); err != nil {
		return nil, fmt.Errorf("failed to create connector directory %s: %w", connectorDir, err)
	}

	return &ISCSIHandler{
		mounter: mounter,
		resizer: mount.NewResizeFs(mounter.Exec),
		log:     log,
	}, nil
}

// Protocol returns the protocol name
func (h *ISCSIHandler) Protocol() string {
	return ProtocolISCSI
}

// connectorPath returns the path for storing connector info for a volume
func connectorPath(volumeID string) string {
	return filepath.Join(connectorDir, fmt.Sprintf("%s.connector", sanitizeISCSIVolumeID(volumeID)))
}

// parseISCSIConfig extracts iSCSI configuration from publish and volume contexts
func parseISCSIConfig(publishContext, volumeContext map[string]string) (*ISCSIConfig, error) {
	config := &ISCSIConfig{
		TargetPortal: publishContext[PublishContextTargetPortal],
		TargetIQN:    publishContext[PublishContextTargetIQN],
	}

	// Parse LUN
	if lunStr := publishContext[PublishContextLUN]; lunStr != "" {
		lun, err := strconv.ParseInt(lunStr, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid LUN value: %v", err)
		}
		config.LUN = int32(lun)
	}

	// CHAP credentials from volume context (StorageClass parameters)
	config.CHAPUsername = volumeContext[paramCHAPUsername]
	config.CHAPPassword = volumeContext[paramCHAPPassword]
	config.CHAPUsernameIn = volumeContext[paramCHAPUsernameIn]
	config.CHAPPasswordIn = volumeContext[paramCHAPPasswordIn]

	// Multipath and persistent sessions
	if val := volumeContext[paramMultipathEnabled]; strings.EqualFold(val, "true") {
		config.MultipathEnabled = true
	}
	if val := volumeContext[paramPersistentSessions]; strings.EqualFold(val, "true") {
		config.PersistentSessions = true
	}

	return config, nil
}

// buildConnector creates the connector the volume's connector file records: its
// target, portal and LUN. Staging logs in without it, so it carries no CHAP
// credentials and none are written to the node's disk.
func (h *ISCSIHandler) buildConnector(volumeID string, config *ISCSIConfig) *iscsilib.Connector {
	return &iscsilib.Connector{
		VolumeName:    volumeID,
		TargetIqn:     config.TargetIQN,
		TargetPortals: []string{config.TargetPortal},
		Lun:           config.LUN,
	}
}

// Stage implements iSCSI volume staging (login and device setup)
func (h *ISCSIHandler) Stage(ctx context.Context, req *StageRequest) (*StageResult, error) {
	h.log.V(LogLevelDebug).Info("iSCSI Stage", "volumeId", req.VolumeID, "stagingPath", req.StagingPath, "isBlock", req.IsBlockVolume)

	// Parse iSCSI configuration
	config, err := parseISCSIConfig(req.PublishContext, req.VolumeContext)
	if err != nil {
		return nil, fmt.Errorf("failed to parse iSCSI config: %w (check publish context from controller)", err)
	}

	if config.TargetPortal == "" || config.TargetIQN == "" {
		return nil, fmt.Errorf("iSCSI target portal and IQN are required (check StorageClass parameters and controller publish context)")
	}

	// The driver logs in and finds the LUN's disk itself. csi-lib-iscsi's connect
	// gives iscsiadm a fixed 3 seconds and splits portals on ":", which IPv6
	// portals do not survive.
	if err := h.ensureISCSISession(ctx, config, iscsiLoginTimeout); err != nil {
		return nil, err
	}
	devicePath, err := h.waitForTargetDevice(ctx, config.TargetIQN, config.LUN)
	if err != nil {
		return nil, fmt.Errorf("logged in to iSCSI target %s at %s, but the disk of LUN %d did not appear: %w",
			config.TargetIQN, config.TargetPortal, config.LUN, err)
	}
	h.log.V(LogLevelDebug).Info("iSCSI connected", "device", devicePath)
	if err := checkDiskNotMounted(h.log, req.VolumeID, devicePath); err != nil {
		return nil, err
	}

	// The connector file records the target and the device, for unstage, block
	// publish and expansion.
	connector := h.buildConnector(req.VolumeID, config)
	deviceName := filepath.Base(devicePath) // e.g. "sda" from "/dev/sda"
	connector.MountTargetDevice = &iscsilib.Device{Name: deviceName}
	connector.Devices = []iscsilib.Device{{Name: deviceName}}
	cpath := connectorPath(req.VolumeID)
	if err := iscsilib.PersistConnector(connector, cpath); err != nil {
		h.log.Info("Failed to persist connector info", "error", err)
	}

	// For block volumes, skip formatting and mounting - just return the device path
	if req.IsBlockVolume {
		h.log.V(LogLevelDebug).Info("iSCSI block volume staged (no filesystem)", "volumeId", req.VolumeID, "device", devicePath)
		return &StageResult{DevicePath: devicePath}, nil
	}

	// Get filesystem type for mount volumes
	fsType := req.FSType
	if fsType == "" {
		fsType = DefaultFSType
	}

	// Create staging directory
	if err := os.MkdirAll(req.StagingPath, 0o750); err != nil {
		return nil, fmt.Errorf("failed to create staging directory: %w", err)
	}

	// For XFS, add nouuid mount option to allow mounting cloned volumes
	// that share the same UUID as the source volume on the same node.
	mountFlags := req.MountFlags
	if fsType == fsTypeXFS && !slices.Contains(mountFlags, mountOptionNouuid) {
		mountFlags = append(mountFlags, mountOptionNouuid)
	}

	// Format and mount device safely (refuses to format on EIO or non-zero data)
	h.log.V(LogLevelDebug).Info("FormatAndMount device", "device", devicePath, "stagingPath", req.StagingPath, "fsType", fsType)
	if err := safeFormatAndMount(h.mounter, h.log, devicePath, req.StagingPath, fsType, mountFlags); err != nil {
		return nil, fmt.Errorf("failed to format and mount device: %w", err)
	}

	// Resize filesystem if the block device is larger (e.g., snapshot restored
	// to a larger PVC). FormatAndMount skips formatting when a filesystem
	// already exists, so the filesystem may be smaller than the ZVOL.
	if needsResize, err := h.resizer.NeedResize(devicePath, req.StagingPath); err == nil && needsResize {
		h.log.Info("Filesystem smaller than device, resizing", "volumeId", req.VolumeID, "device", devicePath)
		if _, err := h.resizer.Resize(devicePath, req.StagingPath); err != nil {
			return nil, fmt.Errorf("failed to resize filesystem after mount: %w", err)
		}
	}

	h.log.V(LogLevelDebug).Info("iSCSI volume staged", "volumeId", req.VolumeID, "stagingPath", req.StagingPath)
	return &StageResult{DevicePath: devicePath}, nil
}

// Unstage implements iSCSI volume unstaging (logout and cleanup)
func (h *ISCSIHandler) Unstage(ctx context.Context, req *UnstageRequest) error {
	h.log.V(LogLevelDebug).Info("iSCSI Unstage", "volumeId", req.VolumeID, "stagingPath", req.StagingPath)

	// Check if mounted
	notMounted, err := h.mounter.IsLikelyNotMountPoint(req.StagingPath)
	if err != nil {
		if os.IsNotExist(err) {
			h.log.V(LogLevelDebug).Info("Staging path does not exist, considering unstaged", "stagingPath", req.StagingPath)
			// Still try to disconnect iSCSI and cleanup connector
			return h.cleanupISCSISession(req.VolumeID)
		}
		return fmt.Errorf("failed to check mount point: %w", err)
	}

	// Unmount if mounted
	if !notMounted {
		if err := h.mounter.Unmount(req.StagingPath); err != nil {
			return fmt.Errorf("failed to unmount staging path: %w", err)
		}
	}

	// Disconnect iSCSI session and cleanup
	if err := h.cleanupISCSISession(req.VolumeID); err != nil {
		return err
	}

	// Remove staging directory
	os.Remove(req.StagingPath)

	h.log.V(LogLevelDebug).Info("iSCSI volume unstaged", "volumeId", req.VolumeID)
	return nil
}

// cleanupISCSISession logs out of the volume's iSCSI target and removes the
// connector file.
//
// The connector file names the target. A volume without one (staged by a driver
// version that kept connector files inside the container, or whose file was lost)
// still has a session, found by the name the controller gives every volume's
// target; ignoring it would report the volume unstaged while the node stays logged
// in to it.
//
// The connector file is kept when logout fails: it is the only record of the
// volume's protocol and target. The failure is returned rather than swallowed so the
// CSI call is retried instead of reporting a teardown that did not happen.
func (h *ISCSIHandler) cleanupISCSISession(volumeID string) error {
	cpath := connectorPath(volumeID)
	var connector *iscsilib.Connector
	if _, err := os.Stat(cpath); err == nil {
		// GetConnectorFromFile may fail validation if mountTargetDevice is nil, but
		// logout only needs TargetIqn and TargetPortals, so read the file directly
		// as a fallback.
		connector, err = iscsilib.GetConnectorFromFile(cpath)
		if err != nil {
			h.log.V(LogLevelDebug).Info("GetConnectorFromFile failed, trying direct read", "path", cpath, "error", err)
			connector = h.readConnectorDirect(cpath)
		}
	}

	var targetIQN string
	var portals []string
	if connector != nil && connector.TargetIqn != "" {
		targetIQN, portals = connector.TargetIqn, connector.TargetPortals
	} else {
		var err error
		targetIQN, portals, err = iscsiVolumeTarget(volumeID)
		if err != nil {
			return fmt.Errorf("no connector file names the iSCSI target of volume %s, and looking for it by name failed: %w", volumeID, err)
		}
		if targetIQN != "" {
			h.log.Info("No connector file for volume, logging out of its iSCSI target found by name",
				"volumeId", volumeID, "targetIqn", targetIQN, "portals", portals)
		}
	}

	if targetIQN != "" {
		if err := logoutISCSITarget(targetIQN, portals); err != nil {
			return fmt.Errorf("failed to log out of iSCSI target %s: %w", targetIQN, err)
		}
		h.log.V(LogLevelDebug).Info("Disconnected from iSCSI target", "targetIqn", targetIQN)
	}

	if err := os.Remove(cpath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove connector file %s: %w", cpath, err)
	}
	return nil
}

// iscsiSession is one of the node's iSCSI sessions: its number in sysfs and the
// target it is logged in to.
type iscsiSession struct {
	id        string
	targetIQN string
}

// iscsiVolumeSessions returns the node's sessions to the target named for volumeID.
// The controller names every volume's target "<IQN base>:" plus
// makeISCSITargetSuffix(volumeID), so the sessions are found without a connector
// file, the IQN base, the API or a mount.
func iscsiVolumeSessions(volumeID string) ([]iscsiSession, error) {
	suffix := ":" + makeISCSITargetSuffix(volumeID)
	return iscsiSessions(func(iqn string) bool { return strings.HasSuffix(iqn, suffix) })
}

// iscsiTargetSessions returns the node's sessions to the target iqn.
func iscsiTargetSessions(iqn string) ([]iscsiSession, error) {
	return iscsiSessions(func(target string) bool { return target == iqn })
}

// iscsiSessions returns the node's sessions to the targets match accepts.
func iscsiSessions(match func(iqn string) bool) ([]iscsiSession, error) {
	entries, err := os.ReadDir(iscsiSysSessionDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // no iSCSI sessions on this node
		}
		return nil, fmt.Errorf("listing iSCSI sessions: %w", err)
	}
	var sessions []iscsiSession
	for _, e := range entries {
		id, ok := strings.CutPrefix(e.Name(), iscsiSysSessionPrefix)
		if !ok {
			continue
		}
		data, err := os.ReadFile(filepath.Join(iscsiSysSessionDir, e.Name(), iscsiSysTargetName))
		if err != nil {
			continue // a session ending as we look
		}
		if iqn := strings.TrimSpace(string(data)); match(iqn) {
			sessions = append(sessions, iscsiSession{id: id, targetIQN: iqn})
		}
	}
	return sessions, nil
}

// waitForTargetDevice returns the path of the block device of LUN lun of the node's
// sessions to the target iqn (see iscsiSessionsDevice) once it appears. The device
// is found in sysfs from the session, so no portal is parsed and IPv6 portals work.
// If the disk is not there at first, the sessions are rescanned once, which brings
// in a LUN mapped after the session logged in.
func (h *ISCSIHandler) waitForTargetDevice(ctx context.Context, iqn string, lun int32) (string, error) {
	rescanned := false
	for attempt := 1; ; attempt++ {
		sessions, err := iscsiTargetSessions(iqn)
		if err != nil {
			return "", err
		}
		if len(sessions) == 0 {
			return "", fmt.Errorf("the node has no session to %s", iqn)
		}
		if device := iscsiSessionsDevice(sessions, lun); device != "" {
			path := filepath.Join(iscsiDevDir, device)
			if err := isBlockDeviceReady(path); err == nil {
				return path, nil
			}
		}
		if !rescanned {
			rescanned = true
			for _, s := range sessions {
				if _, err := runISCSIAdm(ctx, iscsiadmTimeout, "-m", "session", "-r", s.id, "-R"); err != nil {
					h.log.V(LogLevelDebug).Info("Failed to rescan iSCSI session", "session", s.id, "error", iscsiadmError(err))
				}
			}
		}
		if attempt >= iscsiDeviceWaitAttempts {
			return "", fmt.Errorf("no disk after %d looks, %s apart", iscsiDeviceWaitAttempts, iscsiDeviceWaitInterval)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(iscsiDeviceWaitInterval):
		}
	}
}

// iscsiVolumeTarget returns the target the node's sessions for volumeID are logged in
// to and the portals they use, or an empty IQN when there is none.
func iscsiVolumeTarget(volumeID string) (string, []string, error) {
	sessions, err := iscsiVolumeSessions(volumeID)
	if err != nil {
		return "", nil, err
	}
	return iscsiSessionsTarget(sessions)
}

// iscsiSessionsTarget returns the one target sessions are logged in to and the
// portals they use, or an empty IQN when there are no sessions.
func iscsiSessionsTarget(sessions []iscsiSession) (string, []string, error) {
	if len(sessions) == 0 {
		return "", nil, nil
	}
	iqn := sessions[0].targetIQN
	var portals []string
	for _, s := range sessions {
		if s.targetIQN != iqn {
			return "", nil, fmt.Errorf("the node is logged in to two targets named for the volume, %s and %s", iqn, s.targetIQN)
		}
		sessionPortals, err := iscsiSessionPortals(s.id)
		if err != nil {
			return "", nil, fmt.Errorf("session %s to %s: %w", s.id, iqn, err)
		}
		for _, p := range sessionPortals {
			if !slices.Contains(portals, p) {
				portals = append(portals, p)
			}
		}
	}
	return iqn, portals, nil
}

// iscsiSessionPortals returns the portal (address:port) of each connection of the
// session numbered id.
func iscsiSessionPortals(id string) ([]string, error) {
	entries, err := os.ReadDir(iscsiSysConnectionDir)
	if err != nil {
		return nil, fmt.Errorf("listing iSCSI connections: %w", err)
	}
	prefix := iscsiSysConnectionPrefix + id + ":"
	var portals []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		dir := filepath.Join(iscsiSysConnectionDir, e.Name())
		address, err := os.ReadFile(filepath.Join(dir, iscsiSysPersistentAddress))
		if err != nil {
			return nil, fmt.Errorf("reading the portal address: %w", err)
		}
		port, err := os.ReadFile(filepath.Join(dir, iscsiSysPersistentPort))
		if err != nil {
			return nil, fmt.Errorf("reading the portal port: %w", err)
		}
		portals = append(portals, net.JoinHostPort(strings.TrimSpace(string(address)), strings.TrimSpace(string(port))))
	}
	if len(portals) == 0 {
		return nil, errors.New("no connection, so no portal to log out of")
	}
	return portals, nil
}

// iscsiSessionsDevice returns the block device to use for LUN lun of sessions: the
// multipath device built on the session disks if there is one, else the disk. It
// returns "" when no disk of the LUN is attached.
func iscsiSessionsDevice(sessions []iscsiSession, lun int32) string {
	var disk string
	for _, s := range sessions {
		matches, _ := filepath.Glob(filepath.Join(iscsiSysSessionDir, iscsiSysSessionPrefix+s.id, fmt.Sprintf(iscsiSysSessionLUNDisks, lun)))
		for _, m := range matches {
			name := filepath.Base(m)
			if holder := multipathHolder(name); holder != "" {
				return holder
			}
			if disk == "" {
				disk = name
			}
		}
	}
	return disk
}

// multipathHolder returns the multipath device built on disk, or "" if there is
// none.
func multipathHolder(disk string) string {
	holders, err := os.ReadDir(filepath.Join(iscsiSysBlockDir, disk, sysBlockHolders))
	if err != nil {
		return ""
	}
	for _, h := range holders {
		uuid, err := os.ReadFile(filepath.Join(iscsiSysBlockDir, h.Name(), sysBlockDMUUID))
		if err == nil && strings.HasPrefix(strings.TrimSpace(string(uuid)), multipathUUIDPrefix) {
			return h.Name()
		}
	}
	return ""
}

// loadConnector returns the volume's connector: read from its connector file, or,
// when there is none, recovered from the node's session to the volume's target. It
// returns nil when there is neither.
func (h *ISCSIHandler) loadConnector(volumeID string) (*iscsilib.Connector, error) {
	cpath := connectorPath(volumeID)
	connector, err := iscsilib.GetConnectorFromFile(cpath)
	if err == nil {
		return connector, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		// The file is there but fails csi-lib-iscsi's checks, which look its
		// devices up with lsblk. The device names it records still serve.
		if direct := h.readConnectorDirect(cpath); direct != nil {
			h.log.V(LogLevelDebug).Info("GetConnectorFromFile failed, using the connector file as written", "path", cpath, "error", err)
			return direct, nil
		}
		return nil, err
	}
	return h.recoverConnector(volumeID)
}

// recoverConnector rebuilds the connector of a volume that has no connector file
// (staged by a driver version that kept connector files inside the container, or
// whose file was lost) from the node's session to the target named for the volume,
// and writes the file back so later operations find it. It returns nil when the
// node has no such session.
func (h *ISCSIHandler) recoverConnector(volumeID string) (*iscsilib.Connector, error) {
	sessions, err := iscsiVolumeSessions(volumeID)
	if err != nil || len(sessions) == 0 {
		return nil, err
	}
	iqn, portals, err := iscsiSessionsTarget(sessions)
	if err != nil {
		return nil, err
	}
	device := iscsiSessionsDevice(sessions, iscsiVolumeLUN)
	if device == "" {
		return nil, fmt.Errorf("logged in to %s, but no disk of the volume's LUN is attached", iqn)
	}

	// Shaped as Stage writes it, so it reads back the same way.
	connector := h.buildConnector(volumeID, &ISCSIConfig{TargetIQN: iqn, TargetPortal: portals[0]})
	connector.TargetPortals = portals
	connector.MountTargetDevice = &iscsilib.Device{Name: device}
	connector.Devices = []iscsilib.Device{{Name: device}}

	cpath := connectorPath(volumeID)
	if err := iscsilib.PersistConnector(connector, cpath); err != nil {
		h.log.Info("Failed to write the connector file recovered from the volume's session", "volumeId", volumeID, "error", err)
		return connector, nil
	}
	h.log.Info("No connector file for volume, recovered it from the volume's iSCSI session",
		"volumeId", volumeID, "targetIqn", iqn, "device", device)
	if loaded, err := iscsilib.GetConnectorFromFile(cpath); err == nil {
		return loaded, nil
	}
	return connector, nil
}

// logoutISCSITarget logs out of every portal of a target and drops its node
// database entry. csi-lib-iscsi has calls for both, but they give iscsiadm a fixed
// 3 seconds, which a logout from a slow or briefly unreachable portal can outlast,
// and kill it when time is up, which can leave the database locked. Overridable in
// tests.
var logoutISCSITarget = func(targetIQN string, portals []string) error {
	ctx := context.Background()
	for _, portal := range portals {
		// The portal as the login gave it, port included: iscsiadm reads a portal
		// without one as port 3260, not as any port, so it would find no session on
		// another port, and the node record could not be deleted.
		_, err := runISCSIAdm(ctx, iscsiadmTimeout, "-m", "node", "-T", targetIQN, "-p", iscsiPortalWithPort(portal), "-u")
		if err != nil && !isNoISCSIObjectsFound(err) {
			return fmt.Errorf("logout from portal %s failed: %w", portal, iscsiadmError(err))
		}
	}

	_, err := runISCSIAdm(ctx, iscsiadmTimeout, "-m", "node", "-T", targetIQN, "-o", "delete")
	if err != nil && !isNoISCSIObjectsFound(err) {
		return fmt.Errorf("removing the node database entry failed: %w", iscsiadmError(err))
	}
	return nil
}

// isNoISCSIObjectsFound reports whether an iscsiadm call failed only because what it
// was asked about is not present, which makes logout idempotent.
func isNoISCSIObjectsFound(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr) && exitErr.ExitCode() == iscsiadmExitNoObjsFound
}

// withCommandOutput appends a failed command's stderr to its error. csi-lib-iscsi
// surfaces only the exit status, which reduces a plain diagnosis - an iscsiadm the
// host cannot run, say - to an opaque "exit status 127" with nothing to act on.
func withCommandOutput(err error) error {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
	}
	return err
}

// iscsiadmError is withCommandOutput for iscsiadm, adding the usual causes when
// the node's iSCSI database failed.
func iscsiadmError(err error) error {
	err = withCommandOutput(err)
	if isISCSIExitCode(err, iscsiadmExitDBFailure) {
		return fmt.Errorf("%w (%s)", err, iscsiDBFailureHint)
	}
	return err
}

// readConnectorDirect reads a connector file without validation
func (h *ISCSIHandler) readConnectorDirect(path string) *iscsilib.Connector {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}

	// The connector file is JSON, decode just the fields we need
	var connector iscsilib.Connector
	if err := json.Unmarshal(data, &connector); err != nil {
		h.log.V(LogLevelDebug).Info("Failed to unmarshal connector", "error", err)
		return nil
	}

	return &connector
}

// Publish implements iSCSI volume publishing (bind mount from staging)
func (h *ISCSIHandler) Publish(ctx context.Context, req *PublishRequest) error {
	h.log.V(LogLevelDebug).Info("iSCSI Publish", "volumeId", req.VolumeID, "stagingPath", req.StagingPath, "targetPath", req.TargetPath, "isBlock", req.IsBlockVolume)

	// Handle block volume publishing
	if req.IsBlockVolume {
		return h.publishBlockVolume(ctx, req)
	}

	if req.StagingPath == "" {
		return fmt.Errorf("staging path is required for iSCSI mount volumes")
	}

	// Verify staging path is mounted
	notMounted, err := h.mounter.IsLikelyNotMountPoint(req.StagingPath)
	if err != nil || notMounted {
		return fmt.Errorf("volume not staged at %s", req.StagingPath)
	}

	// Create target directory
	if err := os.MkdirAll(req.TargetPath, 0o750); err != nil {
		return fmt.Errorf("failed to create target directory: %w", err)
	}

	// Bind mount from staging to target
	mountOptions := []string{mountOptionBind}
	if req.ReadOnly {
		mountOptions = append(mountOptions, mountOptionReadOnly)
	}

	if err := h.mounter.Mount(req.StagingPath, req.TargetPath, "", mountOptions); err != nil {
		return fmt.Errorf("failed to bind mount: %w", err)
	}

	h.log.V(LogLevelDebug).Info("iSCSI volume published", "volumeId", req.VolumeID, "targetPath", req.TargetPath)
	return nil
}

// publishBlockVolume handles publishing raw block volumes
func (h *ISCSIHandler) publishBlockVolume(ctx context.Context, req *PublishRequest) error {
	connector, err := h.loadConnector(req.VolumeID)
	if err != nil {
		return fmt.Errorf("failed to load connector for block volume: %w", err)
	}
	if connector == nil {
		return fmt.Errorf("no connector file for block volume %s, and the node has no session to its target", req.VolumeID)
	}

	if len(connector.Devices) == 0 {
		return fmt.Errorf("no devices found in connector for volume %s", req.VolumeID)
	}

	// Determine device path
	var devicePath string
	if connector.MountTargetDevice != nil && connector.MountTargetDevice.Name != "" {
		// Use multipath device if available
		devicePath = fmt.Sprintf("/dev/%s", connector.MountTargetDevice.Name)
	} else {
		// Use first device
		devicePath = fmt.Sprintf("/dev/%s", connector.Devices[0].Name)
	}

	h.log.V(LogLevelDebug).Info("Publishing block volume", "volumeId", req.VolumeID, "devicePath", devicePath, "targetPath", req.TargetPath)

	// Verify device exists
	if _, err := os.Stat(devicePath); err != nil {
		return fmt.Errorf("block device %s not found: %w", devicePath, err)
	}

	// Create parent directory of target path
	targetDir := filepath.Dir(req.TargetPath)
	if err := os.MkdirAll(targetDir, 0o750); err != nil {
		return fmt.Errorf("failed to create target directory: %w", err)
	}

	// Create target file for block device mount
	file, err := os.OpenFile(req.TargetPath, os.O_CREATE|os.O_RDWR, 0o660)
	if err != nil {
		return fmt.Errorf("failed to create target file: %w", err)
	}
	file.Close()

	// Bind mount block device to target file
	mountOptions := []string{mountOptionBind}
	if req.ReadOnly {
		mountOptions = append(mountOptions, mountOptionReadOnly)
	}

	if err := h.mounter.Mount(devicePath, req.TargetPath, "", mountOptions); err != nil {
		os.Remove(req.TargetPath)
		return fmt.Errorf("failed to bind mount block device: %w", err)
	}

	h.log.V(LogLevelDebug).Info("iSCSI block volume published", "volumeId", req.VolumeID, "devicePath", devicePath, "targetPath", req.TargetPath)
	return nil
}

// Unpublish implements iSCSI volume unpublishing
func (h *ISCSIHandler) Unpublish(ctx context.Context, req *UnpublishRequest) error {
	h.log.V(LogLevelDebug).Info("iSCSI Unpublish", "volumeId", req.VolumeID, "targetPath", req.TargetPath)

	notMounted, err := h.mounter.IsLikelyNotMountPoint(req.TargetPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to check mount point: %w", err)
	}

	if notMounted {
		return nil
	}

	if err := h.mounter.Unmount(req.TargetPath); err != nil {
		return fmt.Errorf("failed to unmount: %w", err)
	}

	os.Remove(req.TargetPath)

	h.log.V(LogLevelDebug).Info("iSCSI volume unpublished", "volumeId", req.VolumeID, "targetPath", req.TargetPath)
	return nil
}

// Expand implements iSCSI volume expansion
func (h *ISCSIHandler) Expand(ctx context.Context, req *ExpandRequest) (*ExpandResult, error) {
	h.log.V(LogLevelDebug).Info("iSCSI Expand", "volumeId", req.VolumeID, "volumePath", req.VolumePath)

	// The rescans below run even when the device is unknown; growing the
	// filesystem needs it.
	connector, loadErr := h.loadConnector(req.VolumeID)
	if loadErr != nil {
		h.log.Info("Failed to load connector for expand", "volumeId", req.VolumeID, "error", loadErr)
	}

	if connector != nil {
		// Rescan the devices to pick up new size
		for i := range connector.Devices {
			if err := connector.Devices[i].Rescan(); err != nil {
				h.log.V(LogLevelTrace).Info("Failed to rescan device", "device", connector.Devices[i].Name, "error", err)
			}
		}
		// For multipath, resize the multipath device. The nil check comes first:
		// IsMultipathEnabled dereferences MountTargetDevice.
		if connector.MountTargetDevice != nil && connector.IsMultipathEnabled() {
			if err := iscsilib.ResizeMultipathDevice(connector.MountTargetDevice); err != nil {
				h.log.V(LogLevelTrace).Info("Failed to resize multipath device", "error", err)
			}
		}
	}

	// Rescan SCSI devices to pick up new size
	h.rescanSCSIHosts()

	// Get device path from connector
	var devicePath string
	if connector != nil && len(connector.Devices) > 0 {
		devicePath = fmt.Sprintf("/dev/%s", connector.Devices[0].Name)
		// Rescan this device specifically
		rescanPath := filepath.Join(iscsiSysBlockDir, connector.Devices[0].Name, sysBlockRescan)
		if err := os.WriteFile(rescanPath, []byte("1\n"), 0o200); err != nil {
			h.log.V(LogLevelTrace).Info("Failed to rescan device", "error", err)
		}
	}

	// Raw block volumes hold whatever the workload wrote to them, commonly a
	// partition table. The rescans above are the whole job: probing the device
	// for a filesystem to grow would only find contents the driver must not
	// touch, and the resizer rejects anything it cannot grow.
	if req.IsBlockVolume {
		h.log.V(LogLevelDebug).Info("Raw block volume, skipping filesystem resize", "volumeId", req.VolumeID, "device", devicePath)
		return &ExpandResult{CapacityBytes: req.CapacityBytes}, nil
	}

	// Without the device the filesystem cannot grow. Reporting success anyway would
	// leave the volume its old size while the claim shows the new one.
	if devicePath == "" && req.VolumePath != "" {
		if loadErr != nil {
			return nil, fmt.Errorf("cannot grow the filesystem of volume %s, its device is unknown: %w", req.VolumeID, loadErr)
		}
		return nil, fmt.Errorf("cannot grow the filesystem of volume %s: no connector file names its device, and the node has no session to its target", req.VolumeID)
	}

	// Resize filesystem
	if devicePath != "" && req.VolumePath != "" {
		h.log.V(LogLevelDebug).Info("Resizing filesystem", "device", devicePath, "volumePath", req.VolumePath)
		resized, err := h.resizer.Resize(devicePath, req.VolumePath)
		if err != nil {
			return nil, fmt.Errorf("failed to resize filesystem: %w", err)
		}
		if resized {
			h.log.V(LogLevelDebug).Info("Filesystem resized successfully")
		}
	}

	return &ExpandResult{CapacityBytes: req.CapacityBytes}, nil
}

// rescanSCSIHosts triggers a rescan of all SCSI hosts
func (h *ISCSIHandler) rescanSCSIHosts() {
	entries, err := os.ReadDir(iscsiSysSCSIHostDir)
	if err != nil {
		h.log.V(LogLevelTrace).Info("Failed to read SCSI hosts", "error", err)
		return
	}

	for _, entry := range entries {
		scanPath := filepath.Join(iscsiSysSCSIHostDir, entry.Name(), sysSCSIHostScan)
		if err := os.WriteFile(scanPath, []byte("- - -"), 0o200); err != nil {
			h.log.V(LogLevelTrace).Info("Failed to scan SCSI host", "host", entry.Name(), "error", err)
		}
	}
}

// sanitizeISCSIVolumeID creates a safe filename from volume ID
func sanitizeISCSIVolumeID(volumeID string) string {
	result := make([]byte, 0, len(volumeID))
	for i := 0; i < len(volumeID); i++ {
		c := volumeID[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			result = append(result, c)
		} else {
			result = append(result, '_')
		}
	}
	return string(result)
}
