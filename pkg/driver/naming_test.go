package driver

import (
	"strings"
	"testing"
)

func TestValidateNamingParameters(t *testing.T) {
	tests := []struct {
		name       string
		parameters map[string]string
		wantErr    bool
	}{
		{
			name:       "empty parameters",
			parameters: map[string]string{},
			wantErr:    false,
		},
		{
			name:       "valid namePrefix and nameSuffix",
			parameters: map[string]string{paramNamePrefix: "pre-", paramNameSuffix: "-post"},
			wantErr:    false,
		},
		{
			name:       "adoptExisting true",
			parameters: map[string]string{paramAdoptExisting: "true"},
			wantErr:    false,
		},
		{
			name:       "adoptExisting false",
			parameters: map[string]string{paramAdoptExisting: "false"},
			wantErr:    false,
		},
		{
			name:       "adoptExisting invalid",
			parameters: map[string]string{paramAdoptExisting: "yes"},
			wantErr:    true,
		},
		{
			name:       "valid flat nameTemplate",
			parameters: map[string]string{paramNameTemplate: "{{ .PVCNamespace }}-{{ .PVCName }}"},
			wantErr:    false,
		},
		{
			name:       "valid nested nameTemplate",
			parameters: map[string]string{paramNameTemplate: "{{ .PVCNamespace }}/{{ .PVCName }}"},
			wantErr:    false,
		},
		{
			name:       "invalid template syntax",
			parameters: map[string]string{paramNameTemplate: "{{ .PVCNamespace }"},
			wantErr:    true,
		},
		{
			name:       "path traversal in template",
			parameters: map[string]string{paramNameTemplate: "{{ .PVCNamespace }}/../{{ .PVCName }}"},
			wantErr:    true,
		},
		{
			name:       "leading slash in template",
			parameters: map[string]string{paramNameTemplate: "/{{ .PVCName }}"},
			wantErr:    true,
		},
		{
			name:       "trailing slash in template",
			parameters: map[string]string{paramNameTemplate: "{{ .PVCName }}/"},
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateNamingParameters(tt.parameters)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateNamingParameters() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestResolveVolumeName(t *testing.T) {
	t.Run("default naming", func(t *testing.T) {
		name, det, err := resolveVolumeName("pvc-abc123", map[string]string{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if det {
			t.Errorf("expected deterministic=false, got true")
		}
		if name != "pvc-abc123" {
			t.Errorf("got %q, want %q", name, "pvc-abc123")
		}
	})

	t.Run("default naming with prefix and suffix", func(t *testing.T) {
		name, det, err := resolveVolumeName("pvc-abc123", map[string]string{
			paramNamePrefix: "pre-",
			paramNameSuffix: "-suf",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if det {
			t.Errorf("expected deterministic=false, got true")
		}
		if name != "pre-pvc-abc123-suf" {
			t.Errorf("got %q, want %q", name, "pre-pvc-abc123-suf")
		}
	})

	t.Run("deterministic flat template", func(t *testing.T) {
		name, det, err := resolveVolumeName("pvc-abc123", map[string]string{
			paramNameTemplate: "{{ .PVCNamespace }}-{{ .PVCName }}",
			paramPVCNamespace: "postgresql",
			paramPVCName:      "pgdata",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !det {
			t.Errorf("expected deterministic=true, got false")
		}
		if name != "postgresql-pgdata" {
			t.Errorf("got %q, want %q", name, "postgresql-pgdata")
		}
	})

	t.Run("deterministic nested template", func(t *testing.T) {
		name, det, err := resolveVolumeName("pvc-abc123", map[string]string{
			paramNameTemplate: "{{ .PVCNamespace }}/{{ .PVCName }}",
			paramPVCNamespace: "postgresql",
			paramPVCName:      "pgdata",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !det {
			t.Errorf("expected deterministic=true, got false")
		}
		if name != "postgresql/pgdata" {
			t.Errorf("got %q, want %q", name, "postgresql/pgdata")
		}
	})

	t.Run("deterministic template with prefix and suffix", func(t *testing.T) {
		name, det, err := resolveVolumeName("pvc-abc123", map[string]string{
			paramNameTemplate: "{{ .PVCNamespace }}-{{ .PVCName }}",
			paramPVCNamespace: "postgresql",
			paramPVCName:      "pgdata",
			paramNamePrefix:   "k8s-",
			paramNameSuffix:   "-vol",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !det {
			t.Errorf("expected deterministic=true, got false")
		}
		if name != "k8s-postgresql-pgdata-vol" {
			t.Errorf("got %q, want %q", name, "k8s-postgresql-pgdata-vol")
		}
	})

	t.Run("deterministic template rejects path traversal", func(t *testing.T) {
		_, _, err := resolveVolumeName("pvc-abc123", map[string]string{
			paramNameTemplate: "{{ .PVCNamespace }}/../{{ .PVCName }}",
			paramPVCNamespace: "ns",
			paramPVCName:      "vol",
		})
		if err == nil {
			t.Fatalf("expected error for path traversal, got nil")
		}
	})
}

func TestIsAdoptExistingEnabled(t *testing.T) {
	if isAdoptExistingEnabled(map[string]string{}) {
		t.Error("expected false when unset")
	}
	if !isAdoptExistingEnabled(map[string]string{paramAdoptExisting: "true"}) {
		t.Error("expected true for 'true'")
	}
	if !isAdoptExistingEnabled(map[string]string{paramAdoptExisting: "TRUE"}) {
		t.Error("expected true for 'TRUE'")
	}
	if isAdoptExistingEnabled(map[string]string{paramAdoptExisting: "false"}) {
		t.Error("expected false for 'false'")
	}
}

func TestFormatComments(t *testing.T) {
	withMeta := map[string]string{
		paramPVCNamespace: "home-assistant",
		paramPVCName:      "config",
	}
	if got := formatDatasetComment(withMeta); got != "home-assistant/config" {
		t.Errorf("formatDatasetComment = %q, want %q", got, "home-assistant/config")
	}
	if got := formatDatasetComment(map[string]string{}); got != "" {
		t.Errorf("formatDatasetComment(empty) = %q, want empty", got)
	}
	if got := formatVolumeComment("default/k8s/volumes/home-assistant-config", withMeta); got != "CSI volume default/k8s/volumes/home-assistant-config (home-assistant/config)" {
		t.Errorf("formatVolumeComment = %q", got)
	}
	if got := formatVolumeComment("default/k8s/volumes/pvc-123", map[string]string{}); got != "CSI volume default/k8s/volumes/pvc-123" {
		t.Errorf("formatVolumeComment(empty) = %q", got)
	}
}

func TestTruncateWithHash_NoCollision(t *testing.T) {
	prefix := strings.Repeat("a", 70)
	v1 := prefix + "-one"
	v2 := prefix + "-two"

	e1 := makeISCSIExtentName(v1)
	e2 := makeISCSIExtentName(v2)
	if len(e1) != maxISCSIExtentNameLength || len(e2) != maxISCSIExtentNameLength {
		t.Fatalf("expected length %d, got %d and %d", maxISCSIExtentNameLength, len(e1), len(e2))
	}
	if e1 == e2 {
		t.Errorf("expected distinct extent names for distinct long volume IDs, both got %q", e1)
	}
	if e1 != makeISCSIExtentName(v1) {
		t.Errorf("expected deterministic extent name across calls")
	}

	longPrefix := strings.Repeat("b", 130)
	t1 := makeISCSITargetSuffix(longPrefix + "-one")
	t2 := makeISCSITargetSuffix(longPrefix + "-two")
	if len(t1) != maxISCSITargetNameLength || len(t2) != maxISCSITargetNameLength {
		t.Fatalf("expected target suffix length %d, got %d and %d", maxISCSITargetNameLength, len(t1), len(t2))
	}
	if t1 == t2 {
		t.Errorf("expected distinct target suffixes for distinct long volume IDs, both got %q", t1)
	}
}
