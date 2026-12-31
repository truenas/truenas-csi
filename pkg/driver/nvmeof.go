package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	"k8s.io/mount-utils"
)

var (
	// nvmeExecCommand runs nvme-cli / modprobe; overridable in tests.
	nvmeExecCommand = exec.CommandContext

	// nvmeSysClassDir lists the node's NVMe controllers; overridable in tests.
	nvmeSysClassDir = "/sys/class/nvme"

	// nvmeSysBlockDir lists the node's block devices; overridable in tests.
	nvmeSysBlockDir = "/sys/block"

	// nvmeDevDir holds the node's device files; overridable in tests.
	nvmeDevDir = "/dev"

	// nvmeHostIDNamespace is the UUIDv5 namespace for host IDs derived from a node
	// name and a host NQN. Changing it changes every derived host ID.
	nvmeHostIDNamespace = uuid.MustParse("c4e7f11c-b68c-43c0-9299-84d7f104cced")
)

const (
	// nvmeConnectorExt is the connector-file extension for NVMe-oF volumes,
	// distinct from iSCSI's ".connector".
	nvmeConnectorExt = ".nvme"

	// nvmeCtrlLossTmo keeps the connection retrying through transient target
	// outages instead of failing the mount on a brief blip (pattern from ceph-csi).
	nvmeCtrlLossTmo = "1800"

	// nvmeByIDPrefix is the udev by-id symlink prefix for a namespace UUID.
	nvmeByIDPrefix = "/dev/disk/by-id/nvme-uuid."

	// Attributes of a controller in nvmeSysClassDir.
	nvmeSysSubsysNQN = "subsysnqn"
	nvmeSysHostNQN   = "hostnqn"
	nvmeSysHostID    = "hostid"

	// nvmeMaxNQNLength is the longest NQN. TrueNAS cuts a generated subsystem NQN
	// to it.
	nvmeMaxNQNLength = 223

	// Attributes of a block device in nvmeSysBlockDir.
	nvmeSysBlockSubsysNQN    = "device/subsysnqn"
	nvmeSysBlockMaxSectorsKB = "queue/max_sectors_kb"

	// nvmeMaxRequestBytes is the largest request the node sends to a namespace:
	// the maximum transfer size TrueNAS 27 advertises. See capNVMeRequestSize.
	nvmeMaxRequestBytes = 1 * MiB

	nvmeDeviceWaitAttempts = 30
	nvmeDeviceWaitInterval = 200 * time.Millisecond
)

// NVMeOFHandler implements the ProtocolHandler interface for NVMe-oF/TCP volumes.
type NVMeOFHandler struct {
	mounter *mount.SafeFormatAndMount
	resizer *mount.ResizeFs
	nodeID  string
	log     logr.Logger
}

// NVMeOFConfig holds NVMe-oF configuration parsed from publish/volume contexts.
type NVMeOFConfig struct {
	SubNQN        string
	PortAddr      string
	PortSvcID     string
	Transport     string
	NamespaceUUID string
	HostNQN       string
	DHCHAPKey     string
	DHCHAPCtrlKey string
}

// nvmeConnectorInfo is persisted per-volume so unstage/expand can find the device
// and subsystem without the publish/volume contexts (NodeUnstage gets neither).
type nvmeConnectorInfo struct {
	VolumeID      string `json:"volumeID"`
	SubNQN        string `json:"subnqn"`
	NamespaceUUID string `json:"namespaceUUID"`
	DevicePath    string `json:"devicePath"`
}

// NewNVMeOFHandler creates a new NVMe-oF protocol handler for the node nodeID.
func NewNVMeOFHandler(mounter *mount.SafeFormatAndMount, nodeID string, log logr.Logger) (*NVMeOFHandler, error) {
	if err := os.MkdirAll(connectorDir, 0o750); err != nil {
		return nil, fmt.Errorf("failed to create connector directory %s: %w", connectorDir, err)
	}
	h := &NVMeOFHandler{
		mounter: mounter,
		resizer: mount.NewResizeFs(mounter.Exec),
		nodeID:  nodeID,
		log:     log,
	}
	h.capStagedRequestSizes()
	return h, nil
}

// Protocol returns the protocol name.
func (h *NVMeOFHandler) Protocol() string {
	return ProtocolNVMeOF
}

// nvmeConnectorPath returns the connector file path for a volume.
func nvmeConnectorPath(volumeID string) string {
	return filepath.Join(connectorDir, sanitizeISCSIVolumeID(volumeID)+nvmeConnectorExt)
}

// parseNVMeOFConfig extracts NVMe-oF configuration. Connection parameters come from
// the publish context; DH-CHAP credentials (plaintext StorageClass params) come from
// the volume context, mirroring how iSCSI CHAP is delivered.
func parseNVMeOFConfig(publishContext, volumeContext map[string]string) *NVMeOFConfig {
	transport := publishContext[PublishContextNVMeTransport]
	if transport == "" {
		transport = defaultNVMeOFTransport
	}
	return &NVMeOFConfig{
		SubNQN:        publishContext[PublishContextNVMeSubNQN],
		PortAddr:      publishContext[PublishContextNVMePortAddr],
		PortSvcID:     publishContext[PublishContextNVMePortSvcID],
		Transport:     transport,
		NamespaceUUID: publishContext[PublishContextNVMeNSUUID],
		HostNQN:       volumeContext[paramNVMeOFHostNQN],
		DHCHAPKey:     volumeContext[paramNVMeOFDHCHAPKey],
		DHCHAPCtrlKey: volumeContext[paramNVMeOFDHCHAPCtrlKey],
	}
}

// Stage connects the NVMe-oF subsystem and prepares the device (format+mount for
// filesystem volumes, or returns the device path for block volumes).
func (h *NVMeOFHandler) Stage(ctx context.Context, req *StageRequest) (*StageResult, error) {
	h.log.V(LogLevelDebug).Info("NVMe-oF Stage", "volumeId", req.VolumeID, "stagingPath", req.StagingPath, "isBlock", req.IsBlockVolume)

	config := parseNVMeOFConfig(req.PublishContext, req.VolumeContext)
	if config.SubNQN == "" || config.PortAddr == "" || config.PortSvcID == "" {
		return nil, fmt.Errorf("NVMe-oF subsystem NQN and portal are required (check controller publish context)")
	}

	if err := h.loadKernelModules(ctx); err != nil {
		h.log.V(LogLevelTrace).Info("Failed to load NVMe kernel modules (may already be loaded)", "error", err)
	}

	devicePath, err := h.connectAndDiscover(ctx, config)
	if err != nil {
		return nil, err
	}
	h.log.V(LogLevelDebug).Info("NVMe-oF connected", "device", devicePath, "subnqn", config.SubNQN)
	if err := checkDiskNotMounted(h.log, req.VolumeID, devicePath); err != nil {
		return nil, err
	}

	h.persistConnector(req.VolumeID, config, devicePath)

	// Before anything writes to the volume, mkfs included.
	if err := h.capNVMeRequestSize(req.VolumeID, config.SubNQN, devicePath); err != nil {
		return nil, err
	}

	// Block volumes: return the device path, no filesystem.
	if req.IsBlockVolume {
		return &StageResult{DevicePath: devicePath}, nil
	}

	fsType := req.FSType
	if fsType == "" {
		fsType = DefaultFSType
	}

	if err := os.MkdirAll(req.StagingPath, 0o750); err != nil {
		return nil, fmt.Errorf("failed to create staging directory: %w", err)
	}

	// For XFS, add nouuid so a cloned volume sharing the source UUID can mount.
	mountFlags := req.MountFlags
	if fsType == fsTypeXFS && !slices.Contains(mountFlags, mountOptionNouuid) {
		mountFlags = append(mountFlags, mountOptionNouuid)
	}

	if err := safeFormatAndMount(h.mounter, h.log, devicePath, req.StagingPath, fsType, mountFlags); err != nil {
		return nil, fmt.Errorf("failed to format and mount device: %w", err)
	}

	// Resize the filesystem if the device is larger (e.g. snapshot restored to a
	// larger PVC); FormatAndMount skips formatting when a filesystem already exists.
	if needsResize, err := h.resizer.NeedResize(devicePath, req.StagingPath); err == nil && needsResize {
		if _, err := h.resizer.Resize(devicePath, req.StagingPath); err != nil {
			return nil, fmt.Errorf("failed to resize filesystem after mount: %w", err)
		}
	}

	h.log.V(LogLevelDebug).Info("NVMe-oF volume staged", "volumeId", req.VolumeID, "stagingPath", req.StagingPath)
	return &StageResult{DevicePath: devicePath}, nil
}

// connectAndDiscover connects (idempotently) and resolves the namespace block device.
func (h *NVMeOFHandler) connectAndDiscover(ctx context.Context, config *NVMeOFConfig) (string, error) {
	// Already connected? Reuse the device (idempotency).
	if dev := h.findDevice(config); dev != "" {
		return dev, nil
	}

	if err := h.nvmeConnect(ctx, config); err != nil {
		// Tolerate "already connected" races: re-check for the device.
		if dev := h.waitForDevice(ctx, config); dev != "" {
			return dev, nil
		}
		return "", fmt.Errorf("failed to connect to NVMe-oF subsystem %s at %s:%s: %w", config.SubNQN, config.PortAddr, config.PortSvcID, err)
	}

	dev := h.waitForDevice(ctx, config)
	if dev == "" {
		// Roll back the half-open connection so we don't leak controllers.
		_ = h.nvmeDisconnect(ctx, config.SubNQN)
		return "", fmt.Errorf("NVMe-oF device for %s did not appear after connect", config.SubNQN)
	}
	return dev, nil
}

// nvmeConnect runs `nvme connect` with an optional host NQN, the host ID that goes
// with it, and DH-CHAP secrets.
func (h *NVMeOFHandler) nvmeConnect(ctx context.Context, config *NVMeOFConfig) error {
	args := []string{
		"connect",
		"-t", config.Transport,
		"-n", config.SubNQN,
		"-a", config.PortAddr,
		"-s", config.PortSvcID,
		"-l", nvmeCtrlLossTmo,
	}
	// The kernel pairs each host ID with a single host NQN. Left to itself,
	// nvme-cli sends either no host ID, so the kernel's default host's ID is used,
	// or the machine's, the same for every host NQN; both collide with another NQN.
	if config.HostNQN != "" {
		args = append(args, "--hostnqn", config.HostNQN, "--hostid", h.nvmeHostID(config.HostNQN))
	}
	if config.DHCHAPKey != "" {
		args = append(args, "--dhchap-secret", config.DHCHAPKey)
	}
	if config.DHCHAPCtrlKey != "" {
		args = append(args, "--dhchap-ctrl-secret", config.DHCHAPCtrlKey)
	}

	out, err := nvmeExecCommand(ctx, "nvme", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("nvme connect failed: %w (output: %s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// nvmeHostID returns the host ID to connect as hostNQN with. The kernel rejects a
// connect that pairs hostNQN with a different host ID than its existing
// controllers use, so an ID already in use, from an earlier driver version or
// anything else on the node, is kept. Otherwise the ID is derived from the node
// name and hostNQN: the same across restarts, and different on every node and for
// every host NQN.
func (h *NVMeOFHandler) nvmeHostID(hostNQN string) string {
	if id := nvmeHostIDInUse(hostNQN); id != "" {
		h.log.V(LogLevelDebug).Info("Reusing the host ID the node already connects with", "hostNQN", hostNQN, "hostID", id)
		return id
	}
	return uuid.NewSHA1(nvmeHostIDNamespace, []byte(h.nodeID+"\x00"+hostNQN)).String()
}

// nvmeHostIDInUse returns the host ID of a fabrics controller on the node that is
// connected as hostNQN, or "" if there is none.
func nvmeHostIDInUse(hostNQN string) string {
	entries, err := os.ReadDir(nvmeSysClassDir)
	if err != nil {
		return ""
	}
	for _, e := range entries {
		ctrl := filepath.Join(nvmeSysClassDir, e.Name())
		// Only fabrics controllers have these attributes.
		nqn, err := os.ReadFile(filepath.Join(ctrl, nvmeSysHostNQN))
		if err != nil || strings.TrimSpace(string(nqn)) != hostNQN {
			continue
		}
		if id, err := os.ReadFile(filepath.Join(ctrl, nvmeSysHostID)); err == nil {
			if id := strings.TrimSpace(string(id)); id != "" {
				return id
			}
		}
	}
	return ""
}

// capNVMeRequestSize lowers the largest request the node sends to subnqn's
// namespace to nvmeMaxRequestBytes. TrueNAS 25.10 advertises no maximum transfer
// size, and a 32 MiB optimal write size that recent kernels adopt as their request
// size, yet some of its releases reject commands larger than 4 MiB. A buffered
// write merged past that fails after the application was told it succeeded, so
// its data never reaches the volume. TrueNAS 27 advertises 1 MiB itself, which
// leaves nothing to lower.
//
// With native multipath, requests are merged on the hidden path devices, so those
// are capped along with the namespace device. devicePath, when set, is the
// namespace device just staged, capped even if it cannot be matched to subnqn.
func (h *NVMeOFHandler) capNVMeRequestSize(volumeID, subnqn, devicePath string) error {
	devices := nvmeBlockDevicesBySubsysNQN(subnqn)
	if devicePath != "" {
		if dev := filepath.Base(devicePath); !slices.Contains(devices, dev) {
			devices = append(devices, dev)
		}
	}

	maxKB := nvmeMaxRequestBytes / KiB
	for _, dev := range devices {
		attr := filepath.Join(nvmeSysBlockDir, dev, nvmeSysBlockMaxSectorsKB)
		data, err := os.ReadFile(attr)
		if err != nil {
			return fmt.Errorf("failed to read the request size of %s: %w", dev, err)
		}
		current, err := strconv.Atoi(strings.TrimSpace(string(data)))
		if err != nil {
			return fmt.Errorf("failed to read the request size of %s: %w", dev, err)
		}
		if current <= maxKB {
			continue
		}
		if err := os.WriteFile(attr, []byte(strconv.Itoa(maxKB)), 0o644); err != nil {
			return fmt.Errorf("failed to cap the request size of %s at %d KiB: %w", dev, maxKB, err)
		}
		h.log.V(LogLevelInfo).Info("Capped NVMe-oF request size", "volumeId", volumeID, "subnqn", subnqn, "device", dev, "fromKiB", current, "toKiB", maxKB)
	}
	return nil
}

// nvmeBlockDevicesBySubsysNQN returns the block devices of subsystem subnqn: its
// namespace device and, with native multipath, the path devices behind it. The
// driver gives every volume a subsystem of its own.
func nvmeBlockDevicesBySubsysNQN(subnqn string) []string {
	if subnqn == "" {
		return nil
	}
	entries, err := os.ReadDir(nvmeSysBlockDir)
	if err != nil {
		return nil
	}
	var devices []string
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(nvmeSysBlockDir, e.Name(), nvmeSysBlockSubsysNQN))
		if err == nil && strings.TrimSpace(string(data)) == subnqn {
			devices = append(devices, e.Name())
		}
	}
	return devices
}

// capStagedRequestSizes caps the request size of the NVMe-oF volumes connected
// before the node plugin started, since an upgraded node does not stage them
// again. The volumes are found by the name the controller gives every volume's
// subsystem, not by their connector files: volumes staged by driver versions that
// kept those files inside the container have none. A subsystem of another storage
// system named the same way is capped too, which costs it throughput, not
// correctness.
func (h *NVMeOFHandler) capStagedRequestSizes() {
	for _, subnqn := range nvmeConnectedVolumeSubsystems() {
		if err := h.capNVMeRequestSize("", subnqn, ""); err != nil {
			h.log.Error(err, "Failed to cap the request size of a connected NVMe-oF volume", "subnqn", subnqn)
		}
	}
}

// nvmeConnectedVolumeSubsystems returns the NQNs of the subsystems behind the
// node's block devices that are named the way the controller names a volume's
// subsystem.
func nvmeConnectedVolumeSubsystems() []string {
	entries, err := os.ReadDir(nvmeSysBlockDir)
	if err != nil {
		return nil
	}
	var found []string
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(nvmeSysBlockDir, e.Name(), nvmeSysBlockSubsysNQN))
		if err != nil {
			continue
		}
		if nqn := strings.TrimSpace(string(data)); nvmeNQNNamesVolume(nqn) && !slices.Contains(found, nqn) {
			found = append(found, nqn)
		}
	}
	return found
}

// nvmeNQNNamesVolume reports whether subnqn has the form TrueNAS gives a volume's
// subsystem: "<basenqn>:" and a name starting with volumeTargetNamePrefix.
func nvmeNQNNamesVolume(subnqn string) bool {
	i := strings.LastIndex(subnqn, ":")
	return i >= 0 && strings.HasPrefix(subnqn[i+1:], volumeTargetNamePrefix)
}

// nvmeDisconnect disconnects all controllers for a subsystem NQN. Safe because the
// driver uses one subsystem per volume (one namespace per subsystem).
func (h *NVMeOFHandler) nvmeDisconnect(ctx context.Context, subnqn string) error {
	out, err := nvmeExecCommand(ctx, "nvme", "disconnect", "-n", subnqn).CombinedOutput()
	if err != nil {
		return fmt.Errorf("nvme disconnect failed: %w (output: %s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// nvmeRescanNamespace triggers a controller-side namespace rescan to pick up a new
// size after online expansion. ns-rescan targets the controller char device.
func (h *NVMeOFHandler) nvmeRescanNamespace(ctx context.Context, devicePath string) error {
	ctrl := nvmeControllerForDevice(devicePath)
	if ctrl == "" {
		return fmt.Errorf("could not derive controller device from %s", devicePath)
	}
	out, err := nvmeExecCommand(ctx, "nvme", "ns-rescan", ctrl).CombinedOutput()
	if err != nil {
		return fmt.Errorf("nvme ns-rescan failed: %w (output: %s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// loadKernelModules ensures the NVMe/TCP fabrics modules are loaded (best-effort).
func (h *NVMeOFHandler) loadKernelModules(ctx context.Context) error {
	var firstErr error
	for _, mod := range []string{"nvme_tcp", "nvme_fabrics"} {
		if out, err := nvmeExecCommand(ctx, "modprobe", mod).CombinedOutput(); err != nil {
			h.log.V(LogLevelTrace).Info("modprobe failed", "module", mod, "output", strings.TrimSpace(string(out)))
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// findDevice resolves the namespace block device without waiting: first via the
// by-id UUID symlink, then via a sysfs subsysnqn match.
func (h *NVMeOFHandler) findDevice(config *NVMeOFConfig) string {
	if config.NamespaceUUID != "" {
		for _, cand := range nvmeByIDCandidates(config.NamespaceUUID) {
			if resolved, err := filepath.EvalSymlinks(cand); err == nil {
				return resolved
			}
		}
	}
	return nvmeDeviceBySubsysNQN(config.SubNQN)
}

// waitForDevice polls findDevice with backoff until the device appears or timeout.
func (h *NVMeOFHandler) waitForDevice(ctx context.Context, config *NVMeOFConfig) string {
	for i := 0; i < nvmeDeviceWaitAttempts; i++ {
		if dev := h.findDevice(config); dev != "" {
			return dev
		}
		select {
		case <-ctx.Done():
			return ""
		case <-time.After(nvmeDeviceWaitInterval):
		}
	}
	return ""
}

// nvmeByIDCandidates returns candidate by-id symlink paths for a namespace UUID,
// trying the value as-is and lowercased.
func nvmeByIDCandidates(uuid string) []string {
	candidates := []string{nvmeByIDPrefix + uuid}
	if lower := strings.ToLower(uuid); lower != uuid {
		candidates = append(candidates, nvmeByIDPrefix+lower)
	}
	return candidates
}

// nvmeDeviceBySubsysNQN scans sysfs for a controller whose subsysnqn matches and
// returns its namespace block device (e.g. /dev/nvme0n1).
func nvmeDeviceBySubsysNQN(subnqn string) string {
	if subnqn == "" {
		return ""
	}
	entries, err := os.ReadDir(nvmeSysClassDir)
	if err != nil {
		return ""
	}
	for _, e := range entries {
		ctrl := e.Name() // e.g. nvme0
		data, err := os.ReadFile(filepath.Join(nvmeSysClassDir, ctrl, nvmeSysSubsysNQN))
		if err != nil || strings.TrimSpace(string(data)) != subnqn {
			continue
		}
		nsEntries, err := os.ReadDir(filepath.Join(nvmeSysClassDir, ctrl))
		if err != nil {
			continue
		}
		for _, ns := range nsEntries {
			name := ns.Name()
			if strings.HasPrefix(name, ctrl+"n") {
				devPath := filepath.Join(nvmeDevDir, name)
				if _, err := os.Stat(devPath); err == nil {
					return devPath
				}
			}
		}
	}
	return ""
}

// nvmeControllerForDevice maps a namespace block device to its controller char
// device, e.g. "/dev/nvme0n1" -> "/dev/nvme0". Returns "" if the path is not of
// the expected "/dev/nvme<ctrl>n<nsid>" form.
func nvmeControllerForDevice(devicePath string) string {
	const prefix = "/dev/nvme"
	if !strings.HasPrefix(devicePath, prefix) {
		return ""
	}
	rest := devicePath[len(prefix):] // e.g. "0n1"
	sep := strings.IndexByte(rest, 'n')
	if sep <= 0 {
		return ""
	}
	ctrlNum := rest[:sep] // "0"
	nsNum := rest[sep+1:] // "1"
	if !isAllDigits(ctrlNum) || !isAllDigits(nsNum) {
		return ""
	}
	return prefix + ctrlNum
}

// isAllDigits reports whether s is non-empty and consists only of ASCII digits.
func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// persistConnector writes the connector file for unstage/expand.
func (h *NVMeOFHandler) persistConnector(volumeID string, config *NVMeOFConfig, devicePath string) {
	info := nvmeConnectorInfo{
		VolumeID:      volumeID,
		SubNQN:        config.SubNQN,
		NamespaceUUID: config.NamespaceUUID,
		DevicePath:    devicePath,
	}
	data, err := json.Marshal(info)
	if err != nil {
		h.log.Info("Failed to marshal NVMe-oF connector", "error", err)
		return
	}
	if err := os.WriteFile(nvmeConnectorPath(volumeID), data, 0o600); err != nil {
		h.log.Info("Failed to persist NVMe-oF connector", "error", err)
	}
}

// loadConnector reads volumeID's connector file, or returns nil if absent/invalid.
func (h *NVMeOFHandler) loadConnector(volumeID string) *nvmeConnectorInfo {
	return h.readConnector(nvmeConnectorPath(volumeID))
}

// readConnector reads the connector file at path, or returns nil if absent/invalid.
func (h *NVMeOFHandler) readConnector(path string) *nvmeConnectorInfo {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var info nvmeConnectorInfo
	if err := json.Unmarshal(data, &info); err != nil {
		h.log.V(LogLevelDebug).Info("Failed to unmarshal NVMe-oF connector", "error", err)
		return nil
	}
	return &info
}

// Unstage unmounts the staging path, disconnects the subsystem, and removes the connector.
func (h *NVMeOFHandler) Unstage(ctx context.Context, req *UnstageRequest) error {
	h.log.V(LogLevelDebug).Info("NVMe-oF Unstage", "volumeId", req.VolumeID, "stagingPath", req.StagingPath)

	notMounted, err := h.mounter.IsLikelyNotMountPoint(req.StagingPath)
	if err != nil {
		if os.IsNotExist(err) {
			return h.cleanupNVMeSession(ctx, req.VolumeID)
		}
		return fmt.Errorf("failed to check mount point: %w", err)
	}

	if !notMounted {
		if err := h.mounter.Unmount(req.StagingPath); err != nil {
			return fmt.Errorf("failed to unmount staging path: %w", err)
		}
	}

	if err := h.cleanupNVMeSession(ctx, req.VolumeID); err != nil {
		return err
	}
	os.Remove(req.StagingPath)

	h.log.V(LogLevelDebug).Info("NVMe-oF volume unstaged", "volumeId", req.VolumeID)
	return nil
}

// cleanupNVMeSession disconnects the volume's subsystem and removes the connector
// file.
//
// The connector file names the subsystem. A volume without one (staged by a driver
// version that kept connector files inside the container, or whose file was lost)
// is still connected, found by the name the controller gives every volume's
// subsystem; ignoring it would report the volume unstaged while the node stays
// connected to it.
//
// The connector file is kept when the disconnect fails: it is the only record of the
// volume's protocol and subsystem. The failure is returned rather than swallowed so
// the CSI call is retried instead of reporting a teardown that did not happen.
func (h *NVMeOFHandler) cleanupNVMeSession(ctx context.Context, volumeID string) error {
	var subnqn string
	if info := h.loadConnector(volumeID); info != nil {
		subnqn = info.SubNQN
	}
	if subnqn == "" {
		found, err := nvmeVolumeSubsystem(volumeID)
		if err != nil {
			return fmt.Errorf("no connector file names the NVMe-oF subsystem of volume %s, and looking for it by name failed: %w", volumeID, err)
		}
		if found != "" {
			h.log.Info("No connector file for volume, disconnecting its NVMe-oF subsystem found by name",
				"volumeId", volumeID, "subnqn", found)
		}
		subnqn = found
	}

	// Disconnecting a subsystem that is not connected is an error in nvme-cli, so
	// the check keeps repeated unstage attempts idempotent.
	if subnqn != "" && nvmeSubsystemConnected(subnqn) {
		if err := h.nvmeDisconnect(ctx, subnqn); err != nil {
			return fmt.Errorf("failed to disconnect NVMe-oF subsystem %s: %w", subnqn, err)
		}
	}
	if err := os.Remove(nvmeConnectorPath(volumeID)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove connector file: %w", err)
	}
	return nil
}

// connectorInfo returns the volume's connector: read from its connector file, or,
// when there is none, recovered from the node's controller for the subsystem named
// for the volume (staged by a driver version that kept connector files inside the
// container, or whose file was lost) and written back so later operations find it.
// It returns nil when there is neither.
func (h *NVMeOFHandler) connectorInfo(volumeID string) (*nvmeConnectorInfo, error) {
	info := h.loadConnector(volumeID)
	if info != nil && info.DevicePath != "" {
		return info, nil
	}
	var subnqn string
	if info != nil {
		subnqn = info.SubNQN
	}
	if subnqn == "" {
		found, err := nvmeVolumeSubsystem(volumeID)
		if err != nil || found == "" {
			return nil, err
		}
		subnqn = found
	}
	device := nvmeDeviceBySubsysNQN(subnqn)
	if device == "" {
		return nil, fmt.Errorf("no namespace of NVMe-oF subsystem %s is attached", subnqn)
	}
	h.persistConnector(volumeID, &NVMeOFConfig{SubNQN: subnqn}, device)
	h.log.Info("No connector file for volume, recovered it from the volume's NVMe-oF subsystem",
		"volumeId", volumeID, "subnqn", subnqn, "device", device)
	return &nvmeConnectorInfo{VolumeID: volumeID, SubNQN: subnqn, DevicePath: device}, nil
}

// nvmeVolumeSubsystem returns the NQN of the one subsystem named for volumeID that
// the node has a controller for, or "" when there is none.
func nvmeVolumeSubsystem(volumeID string) (string, error) {
	found, err := nvmeVolumeSubsystems(volumeID)
	if err != nil {
		return "", err
	}
	switch len(found) {
	case 0:
		return "", nil
	case 1:
		return found[0], nil
	}
	return "", fmt.Errorf("the node is connected to several subsystems named for the volume: %s", strings.Join(found, ", "))
}

// nvmeVolumeSubsystems returns the NQNs of the subsystems named for volumeID that
// the node has a controller for. The controller names every volume's subsystem
// makeNVMeSubsysName(volumeID), and TrueNAS makes its NQN "<basenqn>:<name>", so the
// subsystem is found without a connector file, the base NQN, the API or a mount.
func nvmeVolumeSubsystems(volumeID string) ([]string, error) {
	entries, err := os.ReadDir(nvmeSysClassDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // no NVMe controllers on this node
		}
		return nil, fmt.Errorf("listing NVMe controllers: %w", err)
	}
	name := makeNVMeSubsysName(volumeID)
	var found []string
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(nvmeSysClassDir, e.Name(), nvmeSysSubsysNQN))
		if err != nil {
			continue // a controller going away as we look
		}
		if nqn := strings.TrimSpace(string(data)); nvmeNQNNamedFor(nqn, name) && !slices.Contains(found, nqn) {
			found = append(found, nqn)
		}
	}
	return found, nil
}

// nvmeNQNNamedFor reports whether subnqn is the NQN TrueNAS generates for a subsystem
// named name: "<basenqn>:<name>", cut to nvmeMaxNQNLength. The name holds no colon,
// so a cut NQN ends in a colon and the start of the name.
func nvmeNQNNamedFor(subnqn, name string) bool {
	if strings.HasSuffix(subnqn, ":"+name) {
		return true
	}
	if len(subnqn) != nvmeMaxNQNLength {
		return false
	}
	i := strings.LastIndex(subnqn, ":")
	if i < 0 {
		return false
	}
	// A cut that leaves no more than "csi-" of the name identifies nothing.
	rest := subnqn[i+1:]
	return len(rest) > len(volumeTargetNamePrefix) && strings.HasPrefix(name, rest)
}

// nvmeSubsystemConnected reports whether any local controller is attached to subnqn.
func nvmeSubsystemConnected(subnqn string) bool {
	if subnqn == "" {
		return false
	}
	entries, err := os.ReadDir(nvmeSysClassDir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(nvmeSysClassDir, e.Name(), nvmeSysSubsysNQN))
		if err == nil && strings.TrimSpace(string(data)) == subnqn {
			return true
		}
	}
	return false
}

// Publish bind-mounts the staged volume (or block device) to the target path.
func (h *NVMeOFHandler) Publish(ctx context.Context, req *PublishRequest) error {
	h.log.V(LogLevelDebug).Info("NVMe-oF Publish", "volumeId", req.VolumeID, "targetPath", req.TargetPath, "isBlock", req.IsBlockVolume)

	if req.IsBlockVolume {
		return h.publishBlockVolume(req)
	}

	if req.StagingPath == "" {
		return fmt.Errorf("staging path is required for NVMe-oF mount volumes")
	}

	notMounted, err := h.mounter.IsLikelyNotMountPoint(req.StagingPath)
	if err != nil || notMounted {
		return fmt.Errorf("volume not staged at %s", req.StagingPath)
	}

	if err := os.MkdirAll(req.TargetPath, 0o750); err != nil {
		return fmt.Errorf("failed to create target directory: %w", err)
	}

	mountOptions := []string{mountOptionBind}
	if req.ReadOnly {
		mountOptions = append(mountOptions, mountOptionReadOnly)
	}
	if err := h.mounter.Mount(req.StagingPath, req.TargetPath, "", mountOptions); err != nil {
		return fmt.Errorf("failed to bind mount: %w", err)
	}
	return nil
}

// publishBlockVolume bind-mounts the raw block device to the target path.
func (h *NVMeOFHandler) publishBlockVolume(req *PublishRequest) error {
	info, err := h.connectorInfo(req.VolumeID)
	if err != nil {
		return fmt.Errorf("failed to find the device of NVMe-oF volume %s: %w", req.VolumeID, err)
	}
	if info == nil {
		return fmt.Errorf("no NVMe-oF connector/device found for volume %s", req.VolumeID)
	}

	if _, err := os.Stat(info.DevicePath); err != nil {
		return fmt.Errorf("block device %s not found: %w", info.DevicePath, err)
	}

	if err := os.MkdirAll(filepath.Dir(req.TargetPath), 0o750); err != nil {
		return fmt.Errorf("failed to create target directory: %w", err)
	}
	file, err := os.OpenFile(req.TargetPath, os.O_CREATE|os.O_RDWR, 0o660)
	if err != nil {
		return fmt.Errorf("failed to create target file: %w", err)
	}
	file.Close()

	mountOptions := []string{mountOptionBind}
	if req.ReadOnly {
		mountOptions = append(mountOptions, mountOptionReadOnly)
	}
	if err := h.mounter.Mount(info.DevicePath, req.TargetPath, "", mountOptions); err != nil {
		os.Remove(req.TargetPath)
		return fmt.Errorf("failed to bind mount block device: %w", err)
	}
	return nil
}

// Unpublish unmounts the target path.
func (h *NVMeOFHandler) Unpublish(ctx context.Context, req *UnpublishRequest) error {
	h.log.V(LogLevelDebug).Info("NVMe-oF Unpublish", "volumeId", req.VolumeID, "targetPath", req.TargetPath)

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
	return nil
}

// Expand rescans the namespace for the new size and grows the filesystem.
func (h *NVMeOFHandler) Expand(ctx context.Context, req *ExpandRequest) (*ExpandResult, error) {
	h.log.V(LogLevelDebug).Info("NVMe-oF Expand", "volumeId", req.VolumeID, "volumePath", req.VolumePath)

	info, err := h.connectorInfo(req.VolumeID)
	if err != nil {
		return nil, fmt.Errorf("failed to find the device of NVMe-oF volume %s: %w", req.VolumeID, err)
	}
	if info == nil {
		return nil, fmt.Errorf("no NVMe-oF device found for volume %s", req.VolumeID)
	}

	if err := h.nvmeRescanNamespace(ctx, info.DevicePath); err != nil {
		h.log.V(LogLevelDebug).Info("Failed to rescan NVMe-oF namespace", "device", info.DevicePath, "error", err)
	}

	// Raw block volumes have no filesystem the node may grow; the namespace
	// rescan above is all the expansion they need.
	if req.IsBlockVolume {
		h.log.V(LogLevelDebug).Info("Raw block volume, skipping filesystem resize", "volumeId", req.VolumeID, "device", info.DevicePath)
		return &ExpandResult{CapacityBytes: req.CapacityBytes}, nil
	}

	if req.VolumePath != "" {
		if _, err := h.resizer.Resize(info.DevicePath, req.VolumePath); err != nil {
			return nil, fmt.Errorf("failed to resize filesystem: %w", err)
		}
	}

	return &ExpandResult{CapacityBytes: req.CapacityBytes}, nil
}
