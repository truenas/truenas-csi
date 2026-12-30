package sanity

import (
	"context"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/driver"
)

// An encrypted volume is created on every supported TrueNAS. TrueNAS 27 dropped
// the encryption algorithm option and rejected the driver's, so no encrypted
// volume could be created there. A StorageClass asking for another algorithm gets
// it before TrueNAS 27, and is refused as invalid from 27 on. Controller calls
// only:
//
//	env TRUENAS_URL=... bin/sanity.test -test.run 'TestEncryptedVolume' -test.v
func TestEncryptedVolume(t *testing.T) {
	cc, tc := startControllerTestDriver(t)
	encrypted := map[string]string{"encryption": "true"}

	for _, protocol := range []string{driver.ProtocolNFS, driver.ProtocolISCSI} {
		id := createTestVolume(t, cc, "sanity-encrypted-"+protocol, protocol, nil, encrypted)
		if f := datasetFields(t, tc, id, "encrypted", "encryption_root"); f["encrypted"] != true || f["encryption_root"] != id {
			t.Errorf("%s: encrypted = %v, root %v, want encrypted under its own key", id, f["encrypted"], f["encryption_root"])
		}
	}

	ccm := map[string]string{"encryption": "true", "encryption.algorithm": "AES-128-CCM"}
	id, err := tryCreateTestVolume(context.Background(), cc, "sanity-encrypted-ccm", driver.ProtocolNFS, nil, ccm)
	if err != nil {
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("CreateVolume with AES-128-CCM = %v, want it created, or InvalidArgument on TrueNAS 27 and later", err)
		}
		return
	}
	t.Cleanup(func() { _, _ = cc.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id}) })
	f := datasetFields(t, tc, id, "encryption_algorithm")
	if alg, _ := f["encryption_algorithm"].(map[string]any); !strings.EqualFold(alg["rawvalue"].(string), "aes-128-ccm") {
		t.Errorf("algorithm = %v, want AES-128-CCM", f["encryption_algorithm"])
	}
}
