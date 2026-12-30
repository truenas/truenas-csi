package client

import (
	"reflect"
	"testing"
)

// A dataset's own user properties are kept; those it inherits from a parent are
// not its own, and a clone's origin is read in the case ZFS has it (TrueNAS 27
// upper-cases "value").
func TestParseDatasetResponse_OwnUserPropertiesAndOrigin(t *testing.T) {
	ds := parseDatasetResponse(map[string]any{
		"name": "tank/pvc-clone",
		"origin": map[string]any{
			"parsed": "tank/pvc-src@snap-1", "rawvalue": "tank/pvc-src@snap-1", "value": "TANK/PVC-SRC@SNAP-1", "source": "NONE",
		},
		"user_properties": map[string]any{
			"truenas-csi:deleted": map[string]any{"rawvalue": "2026-12-30T00:00:00Z", "value": "2026-12-30T00:00:00Z", "source": "LOCAL"},
			"org:inherited":       map[string]any{"rawvalue": "x", "value": "x", "source": "INHERITED"},
		},
	})
	if ds.Origin != "tank/pvc-src@snap-1" {
		t.Errorf("Origin = %q", ds.Origin)
	}
	if want := map[string]string{"truenas-csi:deleted": "2026-12-30T00:00:00Z"}; !reflect.DeepEqual(ds.UserProperties, want) {
		t.Errorf("UserProperties = %v, want %v", ds.UserProperties, want)
	}
}
