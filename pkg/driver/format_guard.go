package driver

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/go-logr/logr"
	"k8s.io/mount-utils"
)

const (
	// deviceReadProbeBytes is how many bytes waitForTargetDevice reads to confirm
	// a newly attached block device is actually serving reads before staging.
	deviceReadProbeBytes = 4096

	// blankCheckBytes is how many leading bytes must read cleanly as all zeros
	// before safeFormatAndMount will allow mkfs to format a device that blkid
	// reported as unformatted. 128 KiB covers MBR/GPT, XFS (offset 0), ext2/3/4
	// (offset 1024), LUKS (offset 0/4096), and btrfs (offset 65536).
	blankCheckBytes = 128 * 1024
)

// isBlockDeviceReady reports whether path exists and, when it is a block device,
// can serve a 4 KiB read without error. This guards against transient EIO/ENXIO
// immediately after iSCSI login / rapid restage.
func isBlockDeviceReady(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeDevice == 0 {
		// Regular file (e.g. unit test fake device).
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	buf := make([]byte, deviceReadProbeBytes)
	if _, err := io.ReadFull(f, buf); err != nil {
		return err
	}
	return nil
}

// verifyDeviceBlankForFormat confirms that devicePath is readable and that its
// leading blankCheckBytes are all zero.
//
// util-linux blkid returns exit code 2 both when a device has no filesystem and
// when reads fail with EIO, which causes k8s.io/mount-utils SafeFormatAndMount
// to run mkfs on an existing volume during transient I/O errors (issue #111).
// A freshly provisioned TrueNAS ZVOL always reads back as zeros; refusing to
// format on read errors or non-zero leading bytes prevents data loss.
func verifyDeviceBlankForFormat(devicePath string) error {
	info, err := os.Stat(devicePath)
	if err != nil {
		return fmt.Errorf("cannot stat %s before formatting: %w", devicePath, err)
	}
	f, err := os.Open(devicePath)
	if err != nil {
		return fmt.Errorf("cannot open %s before formatting: %w", devicePath, err)
	}
	defer f.Close()

	buf := make([]byte, blankCheckBytes)
	n, err := io.ReadFull(f, buf)
	if err != nil {
		if info.Mode()&os.ModeDevice != 0 {
			// A real block device must cleanly serve all 128 KiB.
			return fmt.Errorf("refusing to format %s: device read check failed after %d bytes: %w", devicePath, n, err)
		}
		// Allow smaller regular files in unit tests unless it was a real I/O error.
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("refusing to format %s: read check failed: %w", devicePath, err)
		}
	}

	for i := 0; i < n; i++ {
		if buf[i] != 0 {
			return fmt.Errorf(
				"refusing to format %s: blkid reported no filesystem, but non-zero data was found at byte offset %d (possible transient I/O error or unrecognized filesystem)",
				devicePath, i,
			)
		}
	}
	return nil
}

// safeFormatAndMount mounts devicePath onto target, formatting it as fsType only
// if it is verified to be readable and blank.
//
// When GetDiskFormat already identifies a filesystem, it mounts directly without
// invoking FormatAndMount (avoiding a second blkid probe). When GetDiskFormat
// returns empty, it verifies the device is readable and zeroed before allowing
// SafeFormatAndMount to run mkfs.
func safeFormatAndMount(mounter *mount.SafeFormatAndMount, log logr.Logger, devicePath, target, fsType string, mountFlags []string) error {
	existingFormat, err := mounter.GetDiskFormat(devicePath)
	if err != nil {
		return fmt.Errorf("failed to probe filesystem on %s: %w", devicePath, err)
	}

	if existingFormat != "" {
		log.V(LogLevelDebug).Info("Existing filesystem detected, mounting directly without format",
			"device", devicePath, "existingFormat", existingFormat, "target", target)
		return mounter.Mount(devicePath, target, existingFormat, mountFlags)
	}

	if err := verifyDeviceBlankForFormat(devicePath); err != nil {
		log.Error(err, "Blocked unsafe format of block device", "device", devicePath, "fsType", fsType)
		return err
	}

	return mounter.FormatAndMount(devicePath, target, fsType, mountFlags)
}
