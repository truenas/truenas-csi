package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"text/template"
)

const (
	// Deterministic volume naming and adoption StorageClass parameters.
	paramNameTemplate  = "nameTemplate"
	paramNamePrefix    = "namePrefix"
	paramNameSuffix    = "nameSuffix"
	paramAdoptExisting = "adoptExisting"

	// Standard Kubernetes csi-provisioner --extra-create-metadata keys.
	paramPVCNamespace = "csi.storage.k8s.io/pvc/namespace"
	paramPVCName      = "csi.storage.k8s.io/pvc/name"
)

// VolumeNameData holds the template variables available to nameTemplate.
// Keep this a plain data struct with no methods so text/template cannot invoke
// arbitrary behavior.
type VolumeNameData struct {
	PVCNamespace string
	PVCName      string
	PVName       string
}

// validateNamingParameters validates nameTemplate, namePrefix, nameSuffix, and
// adoptExisting StorageClass parameters.
func validateNamingParameters(parameters map[string]string) error {
	if val, ok := parameters[paramAdoptExisting]; ok && val != "" {
		lower := strings.ToLower(val)
		if lower != "true" && lower != "false" {
			return fmt.Errorf("invalid %s value: %s (valid: true, false)", paramAdoptExisting, val)
		}
	}

	if tmplStr, ok := parameters[paramNameTemplate]; ok && tmplStr != "" {
		rendered, err := renderNameTemplate(tmplStr, VolumeNameData{
			PVCNamespace: "ns",
			PVCName:      "pvc",
			PVName:       "pvc-00000000-0000-0000-0000-000000000000",
		})
		if err != nil {
			return fmt.Errorf("invalid %s: %w", paramNameTemplate, err)
		}
		full := parameters[paramNamePrefix] + rendered + parameters[paramNameSuffix]
		if _, err := sanitizeDatasetRelativeName(full); err != nil {
			return fmt.Errorf("invalid %s output %q: %w", paramNameTemplate, full, err)
		}
	}

	return nil
}

// renderNameTemplate parses and executes a Go text/template for volume naming.
func renderNameTemplate(tmplStr string, data VolumeNameData) (string, error) {
	tmpl, err := template.New("volumeName").Option("missingkey=error").Parse(tmplStr)
	if err != nil {
		return "", fmt.Errorf("parse error: %w", err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("execute error: %w", err)
	}
	return strings.TrimSpace(buf.String()), nil
}

// sanitizeDatasetRelativeName validates and sanitizes a relative ZFS dataset
// name (single segment or '/'-separated nested path such as "ns/pvc").
func sanitizeDatasetRelativeName(name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("volume name must not be empty")
	}
	if strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") {
		return "", fmt.Errorf("volume name must not start or end with '/'")
	}

	segments := strings.Split(name, "/")
	out := make([]string, 0, len(segments))
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("volume name contains invalid path segment %q", seg)
		}
		if len(seg) > 255 {
			return "", fmt.Errorf("volume name segment exceeds 255 characters (%d)", len(seg))
		}
		var b strings.Builder
		b.Grow(len(seg))
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
				b.WriteByte(c)
			} else {
				b.WriteByte('-')
			}
		}
		cleaned := b.String()
		if cleaned == "" || cleaned == "." || cleaned == ".." {
			return "", fmt.Errorf("volume name segment %q sanitized to invalid value", seg)
		}
		out = append(out, cleaned)
	}

	return strings.Join(out, "/"), nil
}

// resolveVolumeName determines the ZFS dataset relative name for CreateVolume.
// When nameTemplate is unset, it preserves the default SanitizeVolumeName(reqName)
// behavior (with optional namePrefix/nameSuffix). When nameTemplate is set, it
// renders the template from PVC metadata and returns deterministic=true.
func resolveVolumeName(reqName string, parameters map[string]string) (string, bool, error) {
	prefix := parameters[paramNamePrefix]
	suffix := parameters[paramNameSuffix]

	if tmplStr := parameters[paramNameTemplate]; tmplStr != "" {
		data := VolumeNameData{
			PVCNamespace: parameters[paramPVCNamespace],
			PVCName:      parameters[paramPVCName],
			PVName:       reqName,
		}
		rendered, err := renderNameTemplate(tmplStr, data)
		if err != nil {
			return "", false, fmt.Errorf("failed to render %s: %w", paramNameTemplate, err)
		}
		sanitized, err := sanitizeDatasetRelativeName(prefix + rendered + suffix)
		if err != nil {
			return "", false, fmt.Errorf("invalid rendered volume name: %w", err)
		}
		return sanitized, true, nil
	}

	base := SanitizeVolumeName(reqName)
	if prefix != "" || suffix != "" {
		sanitized, err := sanitizeDatasetRelativeName(prefix + base + suffix)
		if err != nil {
			return "", false, fmt.Errorf("invalid volume name with prefix/suffix: %w", err)
		}
		return sanitized, false, nil
	}
	return base, false, nil
}

// isAdoptExistingEnabled reports whether the StorageClass opts into adopting
// pre-existing TrueNAS datasets on CreateVolume.
func isAdoptExistingEnabled(parameters map[string]string) bool {
	return strings.EqualFold(parameters[paramAdoptExisting], "true")
}

// pvcLabel returns "<namespace>/<pvc-name>" when Kubernetes extra-create-metadata
// is present in StorageClass/CreateVolume parameters, or "" otherwise.
func pvcLabel(parameters map[string]string) string {
	ns := parameters[paramPVCNamespace]
	name := parameters[paramPVCName]
	if ns != "" && name != "" {
		return ns + "/" + name
	}
	return ""
}

// formatDatasetComment returns the human-readable ZFS dataset/zvol comment
// (TrueNAS "Comments" field) derived from PVC metadata, or "" if unavailable.
func formatDatasetComment(parameters map[string]string) string {
	return pvcLabel(parameters)
}

// formatVolumeComment returns the human-readable comment/alias for NFS shares,
// iSCSI targets, and iSCSI extents, including "<namespace>/<pvc-name>" when
// available.
func formatVolumeComment(volumeID string, parameters map[string]string) string {
	if label := pvcLabel(parameters); label != "" {
		return fmt.Sprintf("CSI volume %s (%s)", volumeID, label)
	}
	return fmt.Sprintf("CSI volume %s", volumeID)
}

// truncateWithHash bounds s to maxLen characters. When truncation is needed,
// it appends an 8-character deterministic SHA-256 hex suffix ("-<hash>") so
// distinct long names sharing a common prefix do not collide.
func truncateWithHash(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	hash := hex.EncodeToString(sum[:4]) // 8 hex chars
	if maxLen <= len(hash)+1 {
		return hash[:maxLen]
	}
	return s[:maxLen-len(hash)-1] + "-" + hash
}
