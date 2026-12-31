package driver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyDeviceBlankForFormat(t *testing.T) {
	dir := t.TempDir()

	t.Run("all-zero device is allowed", func(t *testing.T) {
		p := filepath.Join(dir, "blank.img")
		if err := os.WriteFile(p, make([]byte, blankCheckBytes), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := verifyDeviceBlankForFormat(p); err != nil {
			t.Fatalf("expected nil for blank device, got: %v", err)
		}
	})

	t.Run("ext4 superblock magic at offset 1024 is refused", func(t *testing.T) {
		p := filepath.Join(dir, "ext4.img")
		data := make([]byte, blankCheckBytes)
		// ext4 superblock magic 0xEF53 at offset 1024 + 0x38
		data[1024+0x38] = 0x53
		data[1024+0x39] = 0xEF
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		err := verifyDeviceBlankForFormat(p)
		if err == nil {
			t.Fatal("expected error refusing to format non-zero device, got nil")
		}
		if !strings.Contains(err.Error(), "non-zero data") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("xfs magic at offset 0 is refused", func(t *testing.T) {
		p := filepath.Join(dir, "xfs.img")
		data := make([]byte, blankCheckBytes)
		copy(data[0:4], "XFSB")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := verifyDeviceBlankForFormat(p); err == nil {
			t.Fatal("expected error refusing to format XFS device, got nil")
		}
	})

	t.Run("missing device is refused", func(t *testing.T) {
		if err := verifyDeviceBlankForFormat(filepath.Join(dir, "missing")); err == nil {
			t.Fatal("expected error for missing device, got nil")
		}
	})
}
