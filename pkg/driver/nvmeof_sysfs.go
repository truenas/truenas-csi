package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// recoverConnector writes a connector file for a staged volume that has none, from
// the subsystem of its staging mount's device. A volume whose connector file was
// lost would otherwise be unmounted by Unstage and left connected, because
// cleanupNVMeSession takes the subsystem from the file alone.
//
// It must run before the unmount, while the mount still names the device. The
// file, rather than a value held in memory, is what carries the subsystem to the
// disconnect, so that an unstage retried after a failed disconnect still finds it.
func (h *NVMeOFHandler) recoverConnector(volumeID, stagingPath string) error {
	cpath := nvmeConnectorPath(volumeID)
	if _, err := os.Stat(cpath); err == nil {
		return nil
	}

	device := h.stagingDevice(stagingPath)
	if device == "" {
		return nil
	}
	subnqn, err := nvmeSubsysNQNForDevice(device)
	if err != nil {
		// disconnectByName still looks for the subsystem by the volume's
		// subsystem name once the mount is gone.
		h.log.Info("No connector file for volume and its subsystem could not be read from the device", "volumeId", volumeID, "device", device, "error", err)
		return nil
	}

	data, err := json.Marshal(nvmeConnectorInfo{VolumeID: volumeID, SubNQN: subnqn, DevicePath: device})
	if err != nil {
		return fmt.Errorf("failed to encode the NVMe-oF connector of volume %s: %w", volumeID, err)
	}
	if err := os.WriteFile(cpath, data, 0o600); err != nil {
		return fmt.Errorf("failed to record NVMe-oF subsystem %s of volume %s before unmounting: %w", subnqn, volumeID, err)
	}
	h.log.Info("No connector file for volume, recovered the NVMe-oF subsystem from the device", "volumeId", volumeID, "device", device, "subnqn", subnqn)
	return nil
}

// stagingDevice returns the NVMe source device of the mount at stagingPath, or "".
func (h *NVMeOFHandler) stagingDevice(stagingPath string) string {
	mounts, err := h.mounter.List()
	if err != nil {
		h.log.V(LogLevelDebug).Info("Failed to list mounts", "error", err)
		return ""
	}
	// Paths can be mounted over; the last matching entry is the effective mount.
	var device string
	target := filepath.Clean(stagingPath)
	for _, m := range mounts {
		if filepath.Clean(m.Path) == target && strings.HasPrefix(m.Device, devicePrefixNVMe) {
			device = m.Device
		}
	}
	return device
}

// disconnectByName disconnects the volume's subsystem when the node is connected to
// it but no connector file records it: a raw block volume, which has no staging
// mount to recover the subsystem from, or an unstage retried after the unmount went
// through. Finding no subsystem is success, which keeps unstage idempotent; finding
// one and failing to disconnect is an error, so the CSI call is retried.
func (h *NVMeOFHandler) disconnectByName(ctx context.Context, volumeID string) error {
	subnqn, err := nvmeSubsysNQNByName(makeNVMeSubsysName(volumeID))
	if err != nil {
		return fmt.Errorf("failed to look up the NVMe-oF subsystem of volume %s: %w", volumeID, err)
	}
	if subnqn == "" {
		return nil
	}
	if err := h.nvmeDisconnect(ctx, subnqn); err != nil {
		return fmt.Errorf("failed to disconnect NVMe-oF subsystem %s: %w", subnqn, err)
	}
	h.log.Info("No connector file for volume, disconnected its NVMe-oF subsystem by name", "volumeId", volumeID, "subnqn", subnqn)
	return nil
}

// nvmeSubsysNQNForDevice returns the subsystem NQN of a namespace block device,
// read from sysfs. The device's parent is its controller, or with native NVMe
// multipath its subsystem; both carry subsysnqn. It returns an error unless the
// subsystem is reached over a fabric.
func nvmeSubsysNQNForDevice(device string) (string, error) {
	name := filepath.Base(device)
	// /dev/disk/by-id entries are links to the kernel name.
	if resolved, err := filepath.EvalSymlinks(device); err == nil {
		name = filepath.Base(resolved)
	}
	data, err := os.ReadFile(filepath.Join(nvmeSysBlockDir, name, "device", "subsysnqn"))
	if err != nil {
		return "", fmt.Errorf("failed to read the subsystem of %s: %w", name, err)
	}
	subnqn := strings.TrimSpace(string(data))

	fabrics, err := nvmeFabricsSubsysNQNs()
	if err != nil {
		return "", err
	}
	if subnqn == "" || !slices.Contains(fabrics, subnqn) {
		return "", fmt.Errorf("%s is not on an NVMe over Fabrics subsystem", name)
	}
	return subnqn, nil
}

// nvmeSubsysNQNByName returns the NQN of the fabrics subsystem the node is
// connected to whose NQN ends in ":<subsysName>", or "" when there is none.
// TrueNAS builds each subnqn from its basenqn and the name makeNVMeSubsysName gives
// the volume, so this finds a volume's subsystem without its connector file. The
// basenqn is not assumed: subsystems of that name under two basenqns are refused
// rather than guessed between.
func nvmeSubsysNQNByName(subsysName string) (string, error) {
	fabrics, err := nvmeFabricsSubsysNQNs()
	if err != nil {
		return "", err
	}
	var found string
	for _, nqn := range fabrics {
		if !strings.HasSuffix(nqn, ":"+subsysName) {
			continue
		}
		if found != "" {
			return "", fmt.Errorf("more than one NVMe subsystem is named %s (%s, %s)", subsysName, found, nqn)
		}
		found = nqn
	}
	return found, nil
}

// nvmeFabricsSubsysNQNs returns the subsystem NQN of every NVMe over Fabrics
// controller on the node. Local PCIe controllers are left out: they are never a
// volume's subsystem, and nothing here may disconnect them.
func nvmeFabricsSubsysNQNs() ([]string, error) {
	entries, err := os.ReadDir(nvmeSysClassDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // No NVMe controllers at all.
		}
		return nil, fmt.Errorf("failed to list NVMe controllers: %w", err)
	}
	var nqns []string
	for _, e := range entries {
		dir := filepath.Join(nvmeSysClassDir, e.Name())
		transport, err := os.ReadFile(filepath.Join(dir, "transport"))
		if err != nil || strings.TrimSpace(string(transport)) == "pcie" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, "subsysnqn"))
		if err != nil {
			continue
		}
		if nqn := strings.TrimSpace(string(data)); nqn != "" && !slices.Contains(nqns, nqn) {
			nqns = append(nqns, nqn)
		}
	}
	return nqns, nil
}
