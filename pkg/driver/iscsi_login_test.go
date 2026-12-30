package driver

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

// slowISCSIAdm is a stand-in iscsiadm on PATH with just enough state for a login:
// a login takes loginDelay and exits with loginExit, and a session exists once one
// has succeeded (exit 0 or 15). A logout takes logoutDelay and exits with
// logoutExit. A call exiting 6 prints iscsiadm's database failure. Every call is
// recorded, one line each.
type slowISCSIAdm struct {
	dir         string
	loginDelay  string // seconds, as sleep takes them
	loginExit   int
	logoutDelay string
	logoutExit  int
	newExit     int
	updateExit  int
	deleteExit  int
}

func (f slowISCSIAdm) install(t *testing.T) {
	t.Helper()
	logoutDelay := f.logoutDelay
	if logoutDelay == "" {
		logoutDelay = "0"
	}
	script := `#!/bin/sh
dir="` + f.dir + `"
echo "$@" >> "$dir/calls"
finish() {
  if [ "$1" = 6 ]; then echo 'iscsiadm: Could not execute operation on all records: encountered iSCSI database failure' >&2; fi
  exit "$1"
}
case "$*" in
  *"-m iface"*) echo 'iface.transport_name = tcp' ;;
  *"-m session"*)
    if [ -f "$dir/session" ]; then cat "$dir/session"; else echo 'iscsiadm: No active sessions.' >&2; exit 21; fi ;;
  *"-o new"*) finish ` + strconv.Itoa(f.newExit) + ` ;;
  *"-o update"*) finish ` + strconv.Itoa(f.updateExit) + ` ;;
  *"-o delete"*) finish ` + strconv.Itoa(f.deleteExit) + ` ;;
  *" -u")
    sleep ` + logoutDelay + `
    finish ` + strconv.Itoa(f.logoutExit) + ` ;;
  *" -l"*)
    sleep ` + f.loginDelay + `
    code=` + strconv.Itoa(f.loginExit) + `
    if [ "$code" = 0 ] || [ "$code" = 15 ]; then
      echo "tcp: [1] 10.0.0.1:3260,1 ` + connectTestIQN + ` (non-flash)" > "$dir/session"
    fi
    if [ "$code" = 24 ]; then echo 'iscsiadm: Login failed to authenticate with target' >&2; fi
    exit "$code" ;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(f.dir, "iscsiadm"), []byte(script), 0o755); err != nil {
		t.Fatalf("failed to write the stand-in iscsiadm: %v", err)
	}
	t.Setenv("PATH", f.dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func (f slowISCSIAdm) calls(t *testing.T) []string {
	t.Helper()
	out, err := os.ReadFile(filepath.Join(f.dir, "calls"))
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

func loginTestConfig() *ISCSIConfig {
	return &ISCSIConfig{TargetPortal: connectTestPortal, TargetIQN: connectTestIQN}
}

func countCalls(calls []string, want string) int {
	n := 0
	for _, c := range calls {
		if strings.Contains(c, want) {
			n++
		}
	}
	return n
}

// A login can take longer than the 3 seconds csi-lib-iscsi gave iscsiadm, after
// which its connect failed every time.
func TestEnsureISCSISession_WaitsForASlowLogin(t *testing.T) {
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "4"}
	f.install(t)
	h := &ISCSIHandler{log: logr.Discard()}
	if err := h.ensureISCSISession(context.Background(), loginTestConfig(), iscsiLoginTimeout); err != nil {
		t.Fatalf("ensureISCSISession() with a 4-second login = %v", err)
	}
	if n := countCalls(f.calls(t), " -l"); n != 1 {
		t.Errorf("logins = %d, want 1; calls:\n%s", n, strings.Join(f.calls(t), "\n"))
	}
}

// Without CHAP the node record is still created directly, not through discovery.
func TestEnsureISCSISession_WithoutCHAP(t *testing.T) {
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
	f.install(t)
	if err := (&ISCSIHandler{log: logr.Discard()}).ensureISCSISession(context.Background(), loginTestConfig(), iscsiLoginTimeout); err != nil {
		t.Fatalf("ensureISCSISession() = %v", err)
	}

	calls := f.calls(t)
	node := "-m node -T " + connectTestIQN + " -p " + connectTestPortal
	create := indexOf(calls, node+" -I default -o new")
	login := indexOf(calls, node+" -l")
	if create < 0 || login < 0 || create > login {
		t.Fatalf("want the node record created, then logged in; iscsiadm calls:\n%s", strings.Join(calls, "\n"))
	}
	if i := indexOf(calls, "node.session.auth"); i >= 0 {
		t.Errorf("session CHAP set for a volume without it: %s", calls[i])
	}
	assertNoDiscovery(t, calls)
}

func TestEnsureISCSISession_ReusesAnExistingSession(t *testing.T) {
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
	f.install(t)
	// Listed by address although the portal below is a host name.
	if err := os.WriteFile(filepath.Join(f.dir, "session"), []byte("tcp: [1] 10.0.0.1:3260,1 "+connectTestIQN+" (non-flash)\n"), 0o600); err != nil {
		t.Fatalf("failed to write the session: %v", err)
	}

	config := loginTestConfig()
	config.TargetPortal = "truenas.internal:3260"
	if err := (&ISCSIHandler{log: logr.Discard()}).ensureISCSISession(context.Background(), config, iscsiLoginTimeout); err != nil {
		t.Fatalf("ensureISCSISession() = %v", err)
	}
	if n := countCalls(f.calls(t), " -l") + countCalls(f.calls(t), "-o new"); n != 0 {
		t.Errorf("logged in again over an existing session; calls:\n%s", strings.Join(f.calls(t), "\n"))
	}
}

func TestEnsureISCSISession_Failures(t *testing.T) {
	h := &ISCSIHandler{log: logr.Discard()}

	t.Run("login that does not finish", func(t *testing.T) {
		f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "3"}
		f.install(t)
		err := h.ensureISCSISession(context.Background(), loginTestConfig(), time.Second)
		if err == nil || !strings.Contains(err.Error(), "did not finish within") {
			t.Fatalf("ensureISCSISession() = %v, want a login timeout naming the time it took", err)
		}
		// The login may still finish; its record has to be there for the next try.
		if n := countCalls(f.calls(t), "-o delete"); n != 0 {
			t.Errorf("the node record was deleted after a timed-out login")
		}
	})

	t.Run("login refused", func(t *testing.T) {
		f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0", loginExit: 24}
		f.install(t)
		err := h.ensureISCSISession(context.Background(), loginTestConfig(), iscsiLoginTimeout)
		if err == nil || !strings.Contains(err.Error(), "failed to authenticate") {
			t.Fatalf("ensureISCSISession() = %v, want iscsiadm's reason", err)
		}
	})

	t.Run("login already done in the background", func(t *testing.T) {
		f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0", loginExit: 15}
		f.install(t)
		if err := h.ensureISCSISession(context.Background(), loginTestConfig(), iscsiLoginTimeout); err != nil {
			t.Errorf("ensureISCSISession() with the session already up = %v, want success", err)
		}
	})
}

// csi-lib-iscsi gave a logout a fixed 3 seconds and killed iscsiadm when they ran
// out, which a logout from a slow or briefly unreachable portal outlasts.
func TestLogoutISCSITarget_OutlastsTheLibraryLimit(t *testing.T) {
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0", logoutDelay: "4"}
	f.install(t)

	if err := logoutISCSITarget(connectTestIQN, []string{connectTestPortal}); err != nil {
		t.Fatalf("logoutISCSITarget() with a 4-second logout = %v", err)
	}
	want := []string{
		"-m node -T " + connectTestIQN + " -p " + connectTestPortal + " -u",
		"-m node -T " + connectTestIQN + " -o delete",
	}
	if got := f.calls(t); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("calls:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestLogoutISCSITarget_NothingToLogOut(t *testing.T) {
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0", logoutExit: iscsiadmExitNoObjsFound, deleteExit: iscsiadmExitNoObjsFound}
	f.install(t)

	if err := logoutISCSITarget(connectTestIQN, []string{connectTestPortal}); err != nil {
		t.Errorf("logoutISCSITarget() with no session or record = %v, want success", err)
	}
}

// A node iSCSI database iscsiadm cannot write fails every later stage and unstage
// on the node, and iscsiadm's own message does not say why.
func TestISCSIDatabaseFailure_NamesTheUsualCauses(t *testing.T) {
	for name, tc := range map[string]struct {
		f   slowISCSIAdm
		run func() error
	}{
		"stage": {
			f: slowISCSIAdm{loginDelay: "0", newExit: iscsiadmExitDBFailure},
			run: func() error {
				return (&ISCSIHandler{log: logr.Discard()}).ensureISCSISession(context.Background(), loginTestConfig(), iscsiLoginTimeout)
			},
		},
		"unstage": {
			f:   slowISCSIAdm{loginDelay: "0", deleteExit: iscsiadmExitDBFailure},
			run: func() error { return logoutISCSITarget(connectTestIQN, []string{connectTestPortal}) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			tc.f.dir = t.TempDir()
			tc.f.install(t)
			err := tc.run()
			if err == nil {
				t.Fatal("got no error from a failed iSCSI database")
			}
			for _, want := range []string{"encountered iSCSI database failure", "/run/lock/iscsi/lock.write", "/var/lib/iscsi/nodes"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
		})
	}
}

// iscsiadm has to be left to report a database lock it cannot get, rather than be
// killed first: killing it while it holds the lock leaves the lock behind.
func TestISCSIAdmTimeout_OutlastsTheDatabaseLockWait(t *testing.T) {
	if iscsiadmTimeout <= iscsiadmDBLockWait {
		t.Errorf("iscsiadmTimeout = %s, want more than iscsiadm's %s wait for the database lock", iscsiadmTimeout, iscsiadmDBLockWait)
	}
}

func TestEnsureISCSISession_CHAP(t *testing.T) {
	config := loginTestConfig()
	config.CHAPUsername, config.CHAPPassword = "openshift", "testtesttest1"
	config.CHAPUsernameIn, config.CHAPPasswordIn = "openshift-target", "testtesttest2"
	h := &ISCSIHandler{log: logr.Discard()}

	t.Run("credentials are set before the login", func(t *testing.T) {
		f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0"}
		f.install(t)
		if err := h.ensureISCSISession(context.Background(), config, iscsiLoginTimeout); err != nil {
			t.Fatalf("ensureISCSISession() = %v", err)
		}
		calls := f.calls(t)
		update, login := indexOf(calls, "-o update"), indexOf(calls, " -l")
		if update < 0 || login < 0 || update > login {
			t.Fatalf("want the CHAP update before the login; calls:\n%s", strings.Join(calls, "\n"))
		}
		for _, want := range []string{
			"node.session.auth.username -v openshift ",
			"node.session.auth.password -v testtesttest1",
			"node.session.auth.username_in -v openshift-target",
			"node.session.auth.password_in -v testtesttest2",
		} {
			if !strings.Contains(calls[update], want) {
				t.Errorf("CHAP update lacks %q: %s", want, calls[update])
			}
		}
		assertNoDiscovery(t, calls)
	})

	t.Run("a failed update keeps the secrets out of the error", func(t *testing.T) {
		f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "0", updateExit: 1}
		f.install(t)
		err := h.ensureISCSISession(context.Background(), config, iscsiLoginTimeout)
		if err == nil {
			t.Fatal("ensureISCSISession() succeeded with the CHAP update failing")
		}
		if strings.Contains(err.Error(), "testtesttest") {
			t.Errorf("error exposes a CHAP secret: %v", err)
		}
	})
}

// stageTestDisk is the disk of the session fakeStagedSession makes, a name no
// machine running the tests has.
const stageTestDisk = "sdzv"

// fakeStagedSession makes the node's sysfs hold session 1, to connectTestIQN, with
// stageTestDisk as the disk of LUN 0, and the disk's device file.
func fakeStagedSession(t *testing.T) {
	t.Helper()
	fakeISCSISysfs(t, map[string]fakeISCSISession{
		"1": {targetIQN: connectTestIQN, portals: [][2]string{{"10.0.0.1", "3260"}}, disks: map[int]string{0: stageTestDisk}},
	})
	fakeISCSIDevices(t, stageTestDisk)
}

// fakeISCSIDevices points iscsiDevDir at a temporary directory holding device files
// with the given names, none of them mounted. Restored automatically at test
// cleanup.
func fakeISCSIDevices(t *testing.T, names ...string) {
	t.Helper()
	dir := t.TempDir()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	orig := iscsiDevDir
	iscsiDevDir = dir
	t.Cleanup(func() { iscsiDevDir = orig })
	fakeDiskMounts(t, nil)
}

// Staging logs in itself, with time for a slow login, then finds the LUN's disk
// from the session and records it, with no CHAP secret, in the connector file.
func TestStage_FindsTheDiskOfTheSession(t *testing.T) {
	useTempConnectorDir(t)
	f := slowISCSIAdm{dir: t.TempDir(), loginDelay: "4"}
	f.install(t)
	fakeStagedSession(t)

	h := &ISCSIHandler{log: logr.Discard()}
	result, err := h.Stage(context.Background(), &StageRequest{
		VolumeID:    "tank/pvc-abc",
		StagingPath: filepath.Join(t.TempDir(), "staging"),
		PublishContext: map[string]string{
			PublishContextTargetPortal: connectTestPortal,
			PublishContextTargetIQN:    connectTestIQN,
			PublishContextLUN:          "0",
		},
		VolumeContext: map[string]string{paramCHAPUsername: "openshift", paramCHAPPassword: "testtesttest1"},
		IsBlockVolume: true,
	})
	if err != nil {
		t.Fatalf("Stage() = %v", err)
	}
	if want := filepath.Join(iscsiDevDir, stageTestDisk); result.DevicePath != want {
		t.Errorf("device = %s, want %s", result.DevicePath, want)
	}
	if n := countCalls(f.calls(t), " -l"); n != 1 {
		t.Errorf("logins = %d, want 1; calls:\n%s", n, strings.Join(f.calls(t), "\n"))
	}

	data, err := os.ReadFile(connectorPath("tank/pvc-abc"))
	if err != nil {
		t.Fatalf("connector file: %v", err)
	}
	if !strings.Contains(string(data), stageTestDisk) {
		t.Errorf("connector file does not name the disk: %s", data)
	}
	if strings.Contains(string(data), "testtesttest1") {
		t.Errorf("connector file holds the CHAP secret: %s", data)
	}
}

// rescanningISCSIAdm installs a stand-in iscsiadm on PATH that records its calls
// and, when asked to rescan a session, runs onRescan. It returns the calls.
func rescanningISCSIAdm(t *testing.T, onRescan string) func() []string {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\necho \"$@\" >> " + dir + "/calls\ncase \"$*\" in *' -R'*) " + onRescan + " ;; esac\nexit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "iscsiadm"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return func() []string {
		out, _ := os.ReadFile(filepath.Join(dir, "calls"))
		return strings.Split(strings.TrimSpace(string(out)), "\n")
	}
}

// A LUN mapped after the session logged in appears once the session is rescanned.
func TestWaitForTargetDevice_RescansTheSession(t *testing.T) {
	fakeISCSISysfs(t, map[string]fakeISCSISession{"1": {targetIQN: connectTestIQN}})
	fakeISCSIDevices(t, stageTestDisk)
	disk := filepath.Join(iscsiSysSessionDir, "session1", "device", "target7:0:0", "7:0:0:0", "block", stageTestDisk)
	calls := rescanningISCSIAdm(t, "mkdir -p "+disk)

	h := &ISCSIHandler{log: logr.Discard()}
	device, err := h.waitForTargetDevice(context.Background(), connectTestIQN, iscsiVolumeLUN)
	if err != nil {
		t.Fatalf("waitForTargetDevice() = %v", err)
	}
	if want := filepath.Join(iscsiDevDir, stageTestDisk); device != want {
		t.Errorf("device = %s, want %s", device, want)
	}
	if indexOf(calls(), "-m session -r 1 -R") < 0 {
		t.Errorf("session 1 was not rescanned; calls: %v", calls())
	}
}

func TestWaitForTargetDevice_Failures(t *testing.T) {
	orig := iscsiDeviceWaitInterval
	iscsiDeviceWaitInterval = time.Millisecond
	t.Cleanup(func() { iscsiDeviceWaitInterval = orig })
	h := &ISCSIHandler{log: logr.Discard()}

	t.Run("no disk ever appears", func(t *testing.T) {
		fakeISCSISysfs(t, map[string]fakeISCSISession{"1": {targetIQN: connectTestIQN}})
		calls := rescanningISCSIAdm(t, ":")
		if _, err := h.waitForTargetDevice(context.Background(), connectTestIQN, iscsiVolumeLUN); err == nil {
			t.Fatal("waitForTargetDevice() = nil error, want one")
		}
		if n := countCalls(calls(), " -R"); n != 1 {
			t.Errorf("rescans = %d, want 1; calls: %v", n, calls())
		}
	})

	t.Run("only another LUN's disk", func(t *testing.T) {
		fakeISCSISysfs(t, map[string]fakeISCSISession{"1": {targetIQN: connectTestIQN, disks: map[int]string{1: stageTestDisk}}})
		fakeISCSIDevices(t, stageTestDisk)
		rescanningISCSIAdm(t, ":")
		if device, err := h.waitForTargetDevice(context.Background(), connectTestIQN, iscsiVolumeLUN); err == nil {
			t.Fatalf("waitForTargetDevice() = %s, want an error", device)
		}
	})

	t.Run("a disk with no device file yet", func(t *testing.T) {
		fakeISCSISysfs(t, map[string]fakeISCSISession{"1": {targetIQN: connectTestIQN, disks: map[int]string{0: stageTestDisk}}})
		fakeISCSIDevices(t)
		rescanningISCSIAdm(t, ":")
		if device, err := h.waitForTargetDevice(context.Background(), connectTestIQN, iscsiVolumeLUN); err == nil {
			t.Fatalf("waitForTargetDevice() = %s, want an error", device)
		}
	})

	t.Run("no session", func(t *testing.T) {
		fakeISCSISysfs(t, map[string]fakeISCSISession{"1": {targetIQN: connectTestIQN + "-other", disks: map[int]string{0: stageTestDisk}}})
		fakeISCSIDevices(t, stageTestDisk)
		if device, err := h.waitForTargetDevice(context.Background(), connectTestIQN, iscsiVolumeLUN); err == nil {
			t.Fatalf("waitForTargetDevice() = %s, want an error", device)
		}
	})
}

const (
	connectTestIQN    = "iqn.2005-10.org.freenas.ctl:csi-pvc-abc"
	connectTestPortal = "10.0.0.1:3260"
)

func indexOf(calls []string, want string) int {
	return slices.IndexFunc(calls, func(c string) bool { return strings.Contains(c, want) })
}

// SendTargets discovery fails on an appliance that requires discovery
// authentication, which TrueNAS turns on for every initiator once any auth entry
// asks for it, so the node must never depend on it.
func assertNoDiscovery(t *testing.T, calls []string) {
	t.Helper()
	for _, c := range calls {
		if strings.Contains(c, "discovery") {
			t.Errorf("iscsiadm ran discovery: %s", c)
		}
	}
}
