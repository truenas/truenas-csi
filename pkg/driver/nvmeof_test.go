package driver

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"
)

// recordedCmd captures an invocation of nvmeExecCommand.
type recordedCmd struct {
	name string
	args []string
}

// mockNVMeExec replaces nvmeExecCommand with a fake that records invocations and
// returns a command that exits 0. Restored automatically at test cleanup.
func mockNVMeExec(t *testing.T) *[]recordedCmd {
	t.Helper()
	var calls []recordedCmd
	orig := nvmeExecCommand
	nvmeExecCommand = func(ctx context.Context, name string, args ...string) *exec.Cmd {
		calls = append(calls, recordedCmd{name: name, args: args})
		return exec.CommandContext(ctx, "true")
	}
	t.Cleanup(func() { nvmeExecCommand = orig })
	return &calls
}

func hasFlag(args []string, flag, val string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag && args[i+1] == val {
			return true
		}
	}
	return false
}

func hasArg(args []string, a string) bool {
	for _, v := range args {
		if v == a {
			return true
		}
	}
	return false
}

func TestParseNVMeOFConfig(t *testing.T) {
	publish := map[string]string{
		PublishContextNVMeSubNQN:    "nqn.2011-06.com.truenas:csi-pvc-abc",
		PublishContextNVMePortAddr:  "10.0.0.136",
		PublishContextNVMePortSvcID: "4420",
		PublishContextNVMeNSUUID:    "e1f2a3b4-0000-1111-2222-333344445555",
		// transport intentionally omitted to exercise the default
	}
	volume := map[string]string{
		paramNVMeOFHostNQN:       "nqn.2014-08.org.nvmexpress:uuid:node-a",
		paramNVMeOFDHCHAPKey:     "DHHC-1:01:key:",
		paramNVMeOFDHCHAPCtrlKey: "DHHC-1:01:ctrl:",
	}

	cfg := parseNVMeOFConfig(publish, volume)
	if cfg.SubNQN != "nqn.2011-06.com.truenas:csi-pvc-abc" {
		t.Errorf("SubNQN = %q", cfg.SubNQN)
	}
	if cfg.PortAddr != "10.0.0.136" || cfg.PortSvcID != "4420" {
		t.Errorf("portal = %q:%q", cfg.PortAddr, cfg.PortSvcID)
	}
	if cfg.Transport != defaultNVMeOFTransport {
		t.Errorf("Transport = %q, want default %q", cfg.Transport, defaultNVMeOFTransport)
	}
	if cfg.NamespaceUUID != "e1f2a3b4-0000-1111-2222-333344445555" {
		t.Errorf("NamespaceUUID = %q", cfg.NamespaceUUID)
	}
	if cfg.HostNQN != "nqn.2014-08.org.nvmexpress:uuid:node-a" {
		t.Errorf("HostNQN = %q", cfg.HostNQN)
	}
	if cfg.DHCHAPKey != "DHHC-1:01:key:" || cfg.DHCHAPCtrlKey != "DHHC-1:01:ctrl:" {
		t.Errorf("dhchap = %q / %q", cfg.DHCHAPKey, cfg.DHCHAPCtrlKey)
	}
}

func TestNVMeControllerForDevice(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"/dev/nvme0n1", "/dev/nvme0"},
		{"/dev/nvme10n2", "/dev/nvme10"},
		{"/dev/nvme0n1p1", ""}, // partition suffix is not a plain namespace device
		{"/dev/sda", ""},
		{"/dev/nvme0", ""},
		{"", ""},
	}
	for _, tt := range tests {
		if got := nvmeControllerForDevice(tt.in); got != tt.want {
			t.Errorf("nvmeControllerForDevice(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestIsAllDigits(t *testing.T) {
	tests := []struct {
		in   string
		want bool
	}{
		{"0", true},
		{"123", true},
		{"", false},
		{"1a", false},
		{"n1", false},
	}
	for _, tt := range tests {
		if got := isAllDigits(tt.in); got != tt.want {
			t.Errorf("isAllDigits(%q) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

func TestNVMeByIDCandidates(t *testing.T) {
	// Mixed-case UUID yields both the original and a lowercased candidate.
	got := nvmeByIDCandidates("ABCdef-12")
	if len(got) != 2 {
		t.Fatalf("expected 2 candidates, got %v", got)
	}
	if got[0] != nvmeByIDPrefix+"ABCdef-12" {
		t.Errorf("candidate[0] = %q", got[0])
	}
	if got[1] != nvmeByIDPrefix+"abcdef-12" {
		t.Errorf("candidate[1] = %q", got[1])
	}

	// Already-lowercase UUID yields a single candidate.
	if got := nvmeByIDCandidates("abc-12"); len(got) != 1 {
		t.Errorf("expected 1 candidate for lowercase uuid, got %v", got)
	}
}

func TestNVMeConnectorPath(t *testing.T) {
	p := nvmeConnectorPath("tank/k8s/pvc-abc")
	if got := p[len(p)-len(nvmeConnectorExt):]; got != nvmeConnectorExt {
		t.Errorf("connector path %q does not end with %q", p, nvmeConnectorExt)
	}
	// Slashes from the volume ID must be sanitized out of the filename.
	base := p[len(connectorDir)+1:]
	if containsSlash(base) {
		t.Errorf("connector filename %q contains a slash", base)
	}
}

func containsSlash(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			return true
		}
	}
	return false
}

// fakeNVMeSysfs points nvmeSysClassDir at a temporary directory holding one
// subdirectory per controller, each with the given attribute files. Restored
// automatically at test cleanup.
func fakeNVMeSysfs(t *testing.T, ctrls map[string]map[string]string) {
	t.Helper()
	dir := t.TempDir()
	for ctrl, attrs := range ctrls {
		if err := os.Mkdir(filepath.Join(dir, ctrl), 0o755); err != nil {
			t.Fatal(err)
		}
		for name, value := range attrs {
			if err := os.WriteFile(filepath.Join(dir, ctrl, name), []byte(value+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	orig := nvmeSysClassDir
	nvmeSysClassDir = dir
	t.Cleanup(func() { nvmeSysClassDir = orig })
}

func TestNVMeHostID_Derived(t *testing.T) {
	fakeNVMeSysfs(t, nil)
	const hostNQN = "nqn.2026-10.org.example:k8s:cluster1"
	nodeA := &NVMeOFHandler{nodeID: "node-a", log: logr.Discard()}

	id := nodeA.nvmeHostID(hostNQN)
	// Pinned: a changed derivation gives every node a new host ID.
	if id != "ec264679-f139-5da6-a536-b6d54011ee84" {
		t.Errorf("nvmeHostID() = %s, want the pinned derived ID", id)
	}
	if again := nodeA.nvmeHostID(hostNQN); again != id {
		t.Errorf("nvmeHostID() = %s then %s, want the same ID every time", id, again)
	}
	if other := nodeA.nvmeHostID(hostNQN + "-2"); other == id {
		t.Errorf("two host NQNs on one node share host ID %s", id)
	}
	nodeB := &NVMeOFHandler{nodeID: "node-b", log: logr.Discard()}
	if other := nodeB.nvmeHostID(hostNQN); other == id {
		t.Errorf("two nodes share host ID %s", id)
	}
}

func TestNVMeHostID_ReusesConnectedHostID(t *testing.T) {
	const (
		hostNQN = "nqn.2026-10.org.example:k8s:cluster1"
		inUse   = "11111111-2222-3333-4444-555555555555"
	)
	fakeNVMeSysfs(t, map[string]map[string]string{
		"nvme0": {"subsysnqn": "nqn.pcie"}, // a PCIe controller has no host attributes
		"nvme1": {nvmeSysHostNQN: "nqn.2014-08.org.nvmexpress:uuid:other", nvmeSysHostID: "99999999-0000-0000-0000-000000000000"},
		"nvme2": {nvmeSysHostNQN: hostNQN, nvmeSysHostID: inUse},
	})
	h := &NVMeOFHandler{nodeID: "node-a", log: logr.Discard()}

	if got := h.nvmeHostID(hostNQN); got != inUse {
		t.Errorf("nvmeHostID() = %s, want the connected controller's %s", got, inUse)
	}
	if got := h.nvmeHostID(hostNQN + "-2"); got == inUse {
		t.Errorf("nvmeHostID() for an unconnected NQN = %s, want a derived ID", got)
	}
}

// fakeBlockDev is a block device for fakeNVMeSysBlock: its subsystem NQN (none if
// empty) and request size in KiB.
type fakeBlockDev struct {
	subnqn       string
	maxSectorsKB string
}

// fakeNVMeSysBlock points nvmeSysBlockDir at a temporary directory holding the
// given block devices. Restored automatically at test cleanup.
func fakeNVMeSysBlock(t *testing.T, devs map[string]fakeBlockDev) {
	t.Helper()
	dir := t.TempDir()
	for name, d := range devs {
		files := map[string]string{nvmeSysBlockMaxSectorsKB: d.maxSectorsKB}
		if d.subnqn != "" {
			files[nvmeSysBlockSubsysNQN] = d.subnqn
		}
		for rel, value := range files {
			path := filepath.Join(dir, name, rel)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(value+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	orig := nvmeSysBlockDir
	nvmeSysBlockDir = dir
	t.Cleanup(func() { nvmeSysBlockDir = orig })
}

// checkMaxSectorsKB fails t unless each device's request size is as wanted.
func checkMaxSectorsKB(t *testing.T, want map[string]string) {
	t.Helper()
	for dev, kb := range want {
		data, err := os.ReadFile(filepath.Join(nvmeSysBlockDir, dev, nvmeSysBlockMaxSectorsKB))
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.TrimSpace(string(data)); got != kb {
			t.Errorf("%s max_sectors_kb = %s, want %s", dev, got, kb)
		}
	}
}

func TestCapNVMeRequestSize(t *testing.T) {
	const subnqn = "nqn.2011-06.com.truenas:csi-pvc-a"
	fakeNVMeSysBlock(t, map[string]fakeBlockDev{
		"nvme0n1":   {subnqn, "32768"}, // the namespace device
		"nvme0c0n1": {subnqn, "32768"}, // a multipath path device behind it
		"nvme0c1n1": {subnqn, "512"},   // already below the cap
		"nvme1n1":   {"nqn.2011-06.com.truenas:csi-pvc-b", "32768"},
		"sda":       {"", "32768"},
	})
	h := &NVMeOFHandler{log: logr.Discard()}

	if err := h.capNVMeRequestSize("pvc-a", subnqn, "/dev/nvme0n1"); err != nil {
		t.Fatalf("capNVMeRequestSize() = %v", err)
	}
	checkMaxSectorsKB(t, map[string]string{
		"nvme0n1":   "1024",
		"nvme0c0n1": "1024",
		"nvme0c1n1": "512",
		"nvme1n1":   "32768",
		"sda":       "32768",
	})
}

func TestCapNVMeRequestSize_StagedDevice(t *testing.T) {
	// A staged device that cannot be matched to its subsystem is capped anyway.
	fakeNVMeSysBlock(t, map[string]fakeBlockDev{"nvme3n1": {"", "32768"}})
	h := &NVMeOFHandler{log: logr.Discard()}

	if err := h.capNVMeRequestSize("pvc-a", "nqn.2011-06.com.truenas:csi-pvc-a", "/dev/nvme3n1"); err != nil {
		t.Fatalf("capNVMeRequestSize() = %v", err)
	}
	checkMaxSectorsKB(t, map[string]string{"nvme3n1": "1024"})

	// One whose request size cannot be read fails staging rather than risk the
	// volume's writes.
	if err := h.capNVMeRequestSize("pvc-a", "nqn.2011-06.com.truenas:csi-pvc-a", "/dev/nvme9n1"); err == nil {
		t.Error("capNVMeRequestSize() for a device without a request size = nil, want an error")
	}
}

// At startup every connected volume is capped, found by its subsystem's name: a
// volume staged by a driver version that kept connector files inside the container
// has none.
func TestCapStagedRequestSizes(t *testing.T) {
	const (
		withConnector    = "nqn.2011-06.com.truenas:csi-pvc-a"
		withoutConnector = "nqn.2011-06.com.truenas:csi-pvc-b"
	)
	orig := connectorDir
	connectorDir = t.TempDir()
	t.Cleanup(func() { connectorDir = orig })
	fakeNVMeSysBlock(t, map[string]fakeBlockDev{
		"nvme0n1":   {withConnector, "32768"},
		"nvme0c0n1": {withConnector, "32768"}, // a multipath path device behind it
		"nvme1n1":   {withoutConnector, "32768"},
		"nvme2n1":   {"nqn.2014.08.org.nvmexpress:local-disk", "32768"},
		"nvme3n1":   {"nqn.2011-06.com.other:data", "32768"},
		"sda":       {"", "32768"},
	})
	h := &NVMeOFHandler{log: logr.Discard()}
	h.persistConnector("pvc-a", &NVMeOFConfig{SubNQN: withConnector}, "/dev/nvme0n1")

	h.capStagedRequestSizes()
	checkMaxSectorsKB(t, map[string]string{
		"nvme0n1":   "1024",
		"nvme0c0n1": "1024",
		"nvme1n1":   "1024",
		"nvme2n1":   "32768",
		"nvme3n1":   "32768",
		"sda":       "32768",
	})
}

func TestNVMeConnectArgs_WithDHCHAP(t *testing.T) {
	calls := mockNVMeExec(t)
	fakeNVMeSysfs(t, nil)
	h := &NVMeOFHandler{nodeID: "node-a", log: logr.Discard()}

	cfg := &NVMeOFConfig{
		SubNQN:        "nqn.x:vol",
		PortAddr:      "10.0.0.136",
		PortSvcID:     "4420",
		Transport:     "tcp",
		HostNQN:       "nqn.host",
		DHCHAPKey:     "DHHC-1:01:key:",
		DHCHAPCtrlKey: "DHHC-1:01:ctrl:",
	}
	if err := h.nvmeConnect(context.Background(), cfg); err != nil {
		t.Fatalf("nvmeConnect: %v", err)
	}

	if len(*calls) != 1 || (*calls)[0].name != "nvme" {
		t.Fatalf("expected one nvme call, got %+v", *calls)
	}
	args := (*calls)[0].args
	if len(args) == 0 || args[0] != "connect" {
		t.Fatalf("expected connect subcommand, got %v", args)
	}
	for _, fv := range [][2]string{
		{"-t", "tcp"},
		{"-n", "nqn.x:vol"},
		{"-a", "10.0.0.136"},
		{"-s", "4420"},
		{"-l", nvmeCtrlLossTmo},
		{"--hostnqn", "nqn.host"},
		{"--hostid", h.nvmeHostID("nqn.host")},
		{"--dhchap-secret", "DHHC-1:01:key:"},
		{"--dhchap-ctrl-secret", "DHHC-1:01:ctrl:"},
	} {
		if !hasFlag(args, fv[0], fv[1]) {
			t.Errorf("missing %s %s in args %v", fv[0], fv[1], args)
		}
	}
}

func TestNVMeConnectArgs_NoAuth(t *testing.T) {
	calls := mockNVMeExec(t)
	h := &NVMeOFHandler{log: logr.Discard()}

	cfg := &NVMeOFConfig{SubNQN: "nqn.x:vol", PortAddr: "10.0.0.136", PortSvcID: "4420", Transport: "tcp"}
	if err := h.nvmeConnect(context.Background(), cfg); err != nil {
		t.Fatalf("nvmeConnect: %v", err)
	}

	args := (*calls)[0].args
	for _, flag := range []string{"--hostnqn", "--hostid", "--dhchap-secret", "--dhchap-ctrl-secret"} {
		if hasArg(args, flag) {
			t.Errorf("did not expect %s in no-auth args %v", flag, args)
		}
	}
}

func TestNVMeDisconnectArgs(t *testing.T) {
	calls := mockNVMeExec(t)
	h := &NVMeOFHandler{log: logr.Discard()}

	if err := h.nvmeDisconnect(context.Background(), "nqn.x:vol"); err != nil {
		t.Fatalf("nvmeDisconnect: %v", err)
	}
	args := (*calls)[0].args
	if !(len(args) >= 1 && args[0] == "disconnect") || !hasFlag(args, "-n", "nqn.x:vol") {
		t.Errorf("unexpected disconnect args %v", args)
	}
}

func TestNVMeRescanNamespace(t *testing.T) {
	calls := mockNVMeExec(t)
	h := &NVMeOFHandler{log: logr.Discard()}

	if err := h.nvmeRescanNamespace(context.Background(), "/dev/nvme3n1"); err != nil {
		t.Fatalf("nvmeRescanNamespace: %v", err)
	}
	args := (*calls)[0].args
	if len(args) != 2 || args[0] != "ns-rescan" || args[1] != "/dev/nvme3" {
		t.Errorf("expected [ns-rescan /dev/nvme3], got %v", args)
	}

	// A non-namespace device path is rejected without invoking nvme.
	*calls = nil
	if err := h.nvmeRescanNamespace(context.Background(), "/dev/sda"); err == nil {
		t.Error("expected error for non-NVMe device path")
	}
	if len(*calls) != 0 {
		t.Errorf("expected no nvme call for invalid device, got %v", *calls)
	}
}

func TestLoadKernelModules(t *testing.T) {
	calls := mockNVMeExec(t)
	h := &NVMeOFHandler{log: logr.Discard()}

	if err := h.loadKernelModules(context.Background()); err != nil {
		t.Fatalf("loadKernelModules: %v", err)
	}
	if len(*calls) != 2 {
		t.Fatalf("expected 2 modprobe calls, got %v", *calls)
	}
	for i, mod := range []string{"nvme_tcp", "nvme_fabrics"} {
		c := (*calls)[i]
		if c.name != "modprobe" || len(c.args) != 1 || c.args[0] != mod {
			t.Errorf("call %d = %s %v, want modprobe %s", i, c.name, c.args, mod)
		}
	}
}

func TestLoadConnector_Missing(t *testing.T) {
	h := &NVMeOFHandler{log: logr.Discard()}
	if info := h.loadConnector("nonexistent-volume-xyz"); info != nil {
		t.Errorf("expected nil for missing connector, got %+v", info)
	}
}
