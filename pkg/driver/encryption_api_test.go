package driver

import (
	"context"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// On TrueNAS 27 an encrypted volume is created without the algorithm option, which
// 27 rejects, and a StorageClass asking for another algorithm is refused as
// invalid before anything is created.
func TestCreateVolume_EncryptedOnTrueNAS27(t *testing.T) {
	f := newFakeTrueNAS(t)
	f.mu.Lock()
	f.apiVersion = "v27.0.0"
	f.mu.Unlock()
	s := f.controller()
	s.driver.defaultPool = "tank"
	s.driver.volumeCaps = []*csi.VolumeCapability_AccessMode{{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}
	f.seed("pool", map[string]any{"name": "tank"})
	create := func(name string, params map[string]string) error {
		parameters := map[string]string{paramProtocol: ProtocolNFS, paramPool: "tank", paramEncryption: "true"}
		for k, v := range params {
			parameters[k] = v
		}
		_, err := s.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:               name,
			CapacityRange:      &csi.CapacityRange{RequiredBytes: minVolumeSize},
			VolumeCapabilities: []*csi.VolumeCapability{nfsVolumeCapability()},
			Parameters:         parameters,
		})
		return err
	}

	if err := create("pvc-enc", nil); err != nil {
		t.Fatalf("CreateVolume() with encryption = %v", err)
	}
	enc, _ := f.find("pool.dataset", "tank/pvc-enc")["encryption_options"].(map[string]any)
	if _, ok := enc["algorithm"]; ok || enc == nil {
		t.Errorf("encryption options sent = %v, want them without the algorithm", enc)
	}

	err := create("pvc-enc-ccm", map[string]string{paramEncryptionAlgorithm: "AES-128-CCM"})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateVolume() with AES-128-CCM = %v, want InvalidArgument", err)
	}
	if f.find("pool.dataset", "tank/pvc-enc-ccm") != nil {
		t.Error("dataset created despite the refusal")
	}
}
