package driver

import (
	"fmt"
	"os"
	"strings"
	"syscall"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"k8s.io/mount-utils"
)

// procMountInfo lists the mounts the node plugin sees, bind mounts included.
const procMountInfo = "/proc/self/mountinfo"

// diskMountedError reports a volume's disk that is already mounted on the node.
type diskMountedError struct {
	volumeID    string
	devicePath  string
	mountPoints []string
}

func (e *diskMountedError) Error() string {
	return fmt.Sprintf("the disk of volume %s (%s) is already mounted on this node at %s, left from an earlier use of the volume. "+
		"That mount's view of the filesystem may be out of date, and staging the volume again would reuse it and could corrupt the volume. "+
		"Unmount those paths once nothing uses them, and the next attempt stages the volume",
		e.volumeID, e.devicePath, strings.Join(e.mountPoints, ", "))
}

// checkDiskNotMounted fails when the filesystem on a volume's disk is already
// mounted on the node, which happens when the node kept its session to the volume
// and a mount from an earlier use outlived it. A mounted filesystem keeps its own
// view of the disk, such as its allocation maps, which is out of date once another
// node has written to the volume. Mounting the disk again only adds a mount point
// to that same filesystem, and dropping the disk's cache does not reset it, so the
// node would write over the other node's data. Raw block volumes are checked too:
// handing out the disk while a filesystem on it is mounted lets both write to it.
func checkDiskNotMounted(log logr.Logger, volumeID, devicePath string) error {
	points, err := diskMountPoints(devicePath)
	if err != nil {
		return fmt.Errorf("failed to check whether %s is already mounted: %w", devicePath, err)
	}
	if len(points) == 0 {
		return nil
	}
	log.Info("Refusing to stage a volume whose disk is already mounted on this node",
		"volumeId", volumeID, "device", devicePath, "mountPoints", points)
	return &diskMountedError{volumeID: volumeID, devicePath: devicePath, mountPoints: points}
}

// diskMountPoints returns where the filesystem on the block device at devicePath
// is mounted. A variable so tests can stand in for the node's devices and mounts.
var diskMountPoints = func(devicePath string) ([]string, error) {
	major, minor, err := blockDeviceNumber(devicePath)
	if err != nil {
		return nil, err
	}
	infos, err := mount.ParseMountInfo(procMountInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to list the node's mounts: %w", err)
	}
	return mountPointsOf(infos, major, minor), nil
}

// mountPointsOf returns the mount points of the filesystem on device major:minor.
// Every mount of a filesystem, bind mounts included, carries its device's number.
func mountPointsOf(infos []mount.MountInfo, major, minor int) []string {
	var points []string
	for _, info := range infos {
		if info.Major == major && info.Minor == minor {
			points = append(points, info.MountPoint)
		}
	}
	return points
}

// blockDeviceNumber returns the major and minor number of the block device at path.
func blockDeviceNumber(path string) (major, minor int, err error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, 0, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || fi.Mode()&os.ModeDevice == 0 || fi.Mode()&os.ModeCharDevice != 0 {
		return 0, 0, fmt.Errorf("%s is not a block device", path)
	}
	return int(unix.Major(st.Rdev)), int(unix.Minor(st.Rdev)), nil
}
