package driver

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/truenas/truenas-csi/pkg/client"
)

const startupTestPool = "tank"

// reachableFake is the fake TrueNAS behind a server that can be taken down: while
// down it answers every request 503, as a TrueNAS that is unreachable or restarting
// does for the driver's purposes. It counts the requests it gets.
type reachableFake struct {
	*fakeTrueNAS
	url      string
	down     atomic.Bool
	requests atomic.Int32
}

func newReachableFake(t *testing.T) *reachableFake {
	t.Helper()
	r := &reachableFake{fakeTrueNAS: newFakeTrueNAS(t)}
	r.seed("pool", map[string]any{"name": startupTestPool, "guid": "1234"})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.requests.Add(1)
		if r.down.Load() {
			http.Error(w, "TrueNAS is down", http.StatusServiceUnavailable)
			return
		}
		r.serve(w, req)
	}))
	t.Cleanup(srv.Close)
	r.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return r
}

// startupConfig is a driver configuration for mode against the TrueNAS at url.
func startupConfig(t *testing.T, mode DriverMode, url string) *DriverConfig {
	t.Helper()
	return &DriverConfig{
		NodeID:        "node-a",
		Endpoint:      "unix://" + filepath.Join(t.TempDir(), "csi.sock"),
		TrueNASURL:    url,
		TrueNASAPIKey: "test-api-key",
		DefaultPool:   startupTestPool,
		Mode:          mode,
		Logger:        logr.Discard(),
	}
}

// shortInitialConnectWait keeps a test from waiting the full first-connect bound.
func shortInitialConnectWait(t *testing.T) {
	t.Helper()
	orig := initialConnectWait
	initialConnectWait = 300 * time.Millisecond
	t.Cleanup(func() { initialConnectWait = orig })
}

func probeReady(t *testing.T, d *Driver) bool {
	t.Helper()
	resp, err := d.identityServer.Probe(context.Background(), &csi.ProbeRequest{})
	if err != nil {
		t.Fatalf("Probe() = %v", err)
	}
	return resp.GetReady().GetValue()
}

// A node plugin never uses TrueNAS, so it starts without connecting, whether or not
// TrueNAS is up, and is ready at once: during an outage it has to unstage the
// volumes of pods that are gone.
func TestNewDriver_NodeModeNeverConnects(t *testing.T) {
	useTempConnectorDir(t)
	fakeNVMeSysBlock(t, nil)
	f := newReachableFake(t)
	f.down.Store(true)

	start := time.Now()
	d, err := NewDriver(startupConfig(t, DriverModeNode, f.url))
	if err != nil {
		t.Fatalf("NewDriver(node) = %v", err)
	}
	t.Cleanup(d.Stop)
	if took := time.Since(start); took > time.Second {
		t.Errorf("NewDriver(node) took %s, want no wait for TrueNAS", took)
	}
	if d.client != nil {
		t.Error("node plugin has a TrueNAS client, want none")
	}
	if n := f.requests.Load(); n != 0 {
		t.Errorf("node plugin made %d requests to TrueNAS, want none", n)
	}
	if !probeReady(t, d) {
		t.Error("Probe() not ready, want ready")
	}
}

// A controller that starts while TrueNAS is down serves anyway, reports ready, fails
// the calls that need TrueNAS with Unavailable, and connects and checks the
// appliance once TrueNAS is back.
func TestNewDriver_ControllerStartsWhileTrueNASIsDown(t *testing.T) {
	shortInitialConnectWait(t)
	f := newReachableFake(t)
	f.down.Store(true)

	d, err := NewDriver(startupConfig(t, DriverModeController, f.url))
	if err != nil {
		t.Fatalf("NewDriver(controller) with TrueNAS down = %v, want it to start", err)
	}
	t.Cleanup(d.Stop)
	if d.client.Connected() {
		t.Fatal("connected to a TrueNAS that is down")
	}
	if !probeReady(t, d) {
		t.Error("Probe() not ready while TrueNAS is down, want ready: a restart cannot bring TrueNAS back")
	}

	// A controller call that needs TrueNAS fails as Unavailable after a short wait,
	// without being run; ControllerGetCapabilities needs no TrueNAS and runs.
	orig := disconnectedCallWait
	disconnectedCallWait = 100 * time.Millisecond
	t.Cleanup(func() { disconnectedCallWait = orig })
	ran := false
	handler := func(context.Context, any) (any, error) { ran = true; return nil, nil }
	create := &grpc.UnaryServerInfo{FullMethod: controllerMethodPrefix + "CreateVolume"}
	if _, err := d.unaryInterceptor(context.Background(), &csi.CreateVolumeRequest{}, create, handler); status.Code(err) != codes.Unavailable || ran {
		t.Errorf("CreateVolume while TrueNAS is down = %v (handler run: %v), want Unavailable without running it", err, ran)
	}
	capabilities := &grpc.UnaryServerInfo{FullMethod: controllerGetCapabilitiesMethod}
	if _, err := d.unaryInterceptor(context.Background(), &csi.ControllerGetCapabilitiesRequest{}, capabilities, handler); err != nil || !ran {
		t.Errorf("ControllerGetCapabilities while TrueNAS is down = %v (handler run: %v), want it run", err, ran)
	}

	f.down.Store(false)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	if err := d.client.WaitConnected(waitCtx); err != nil {
		t.Fatalf("did not connect once TrueNAS was back: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(f.callsTo("pool.query")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the default pool was not checked once TrueNAS was back")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Errors no retry fixes still stop the controller at startup, with the error.
func TestNewDriver_ControllerStopsOnPermanentErrors(t *testing.T) {
	shortInitialConnectWait(t)

	t.Run("missing default pool", func(t *testing.T) {
		f := newReachableFake(t)
		config := startupConfig(t, DriverModeController, f.url)
		config.DefaultPool = "missing"
		if _, err := NewDriver(config); err == nil || !strings.Contains(err.Error(), "missing") {
			t.Errorf("NewDriver() with a missing pool = %v, want an error naming it", err)
		}
	})

	t.Run("API version this driver does not know", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		t.Cleanup(srv.Close)
		_, err := NewDriver(startupConfig(t, DriverModeController, "ws"+strings.TrimPrefix(srv.URL, "http")))
		if !errors.Is(err, client.ErrUnsupportedAPIVersion) {
			t.Errorf("NewDriver() against a server with no API versions = %v, want ErrUnsupportedAPIVersion", err)
		}
	})
}

func TestProbe_ReadyWithoutTrueNAS(t *testing.T) {
	disconnected := client.New(client.Config{URL: "ws://127.0.0.1:1", APIKey: "k", Logger: logr.Discard()})
	closed := client.New(client.Config{URL: "ws://127.0.0.1:1", APIKey: "k", Logger: logr.Discard()})
	_ = closed.Close()

	for name, c := range map[string]*client.Client{"node plugin, no client": nil, "disconnected": disconnected} {
		s := &IdentityServer{driver: &Driver{log: logr.Discard(), client: c}}
		resp, err := s.Probe(context.Background(), &csi.ProbeRequest{})
		if err != nil || !resp.GetReady().GetValue() {
			t.Errorf("%s: Probe() = %v, %v, want ready", name, resp, err)
		}
	}
	s := &IdentityServer{driver: &Driver{log: logr.Discard(), client: closed}}
	if _, err := s.Probe(context.Background(), &csi.ProbeRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("closed client: Probe() = %v, want FailedPrecondition", err)
	}
}

// The startup sweep of leftover clone snapshots waits for TrueNAS, however long it is
// down, rather than giving up when its time runs out while TrueNAS is unreachable.
func TestSweepCloneSnapshots_WaitsForTrueNAS(t *testing.T) {
	shortInitialConnectWait(t)
	orig := cloneSnapshotSweepTimeout
	cloneSnapshotSweepTimeout = 100 * time.Millisecond
	t.Cleanup(func() { cloneSnapshotSweepTimeout = orig })

	f := newReachableFake(t)
	f.down.Store(true)
	d, err := NewDriver(startupConfig(t, DriverModeController, f.url))
	if err != nil {
		t.Fatalf("NewDriver() = %v", err)
	}
	t.Cleanup(d.Stop)

	swept := make(chan struct{})
	go func() {
		d.controllerServer.(*ControllerServer).sweepCloneSnapshots(context.Background())
		close(swept)
	}()
	time.Sleep(3 * cloneSnapshotSweepTimeout) // down for longer than the sweep may take
	f.down.Store(false)
	select {
	case <-swept:
	case <-time.After(10 * time.Second):
		t.Fatal("sweep did not finish once TrueNAS was back")
	}
	if len(f.callsTo("pool.snapshot.query")) == 0 {
		t.Error("sweep gave up while TrueNAS was down instead of sweeping once it was back")
	}
}

// Concurrent first calls resolve the shared NVMe-oF port once: resolving creates
// the port when there is none, and two creates would make two ports.
func TestNVMeOFPortID_ResolvedOnce(t *testing.T) {
	f := newFakeTrueNAS(t)
	d := f.controller().driver
	d.nvmeofPortal = "10.0.0.1:4420"

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := d.NVMeOFPortID(context.Background()); err != nil {
				t.Errorf("NVMeOFPortID() = %v", err)
			}
		})
	}
	wg.Wait()
	if n := len(f.callsTo("nvmet.port.create")); n != 1 {
		t.Errorf("nvmet.port.create called %d times, want once", n)
	}
}

func TestUnavailableWhileDisconnected(t *testing.T) {
	disconnected := &Driver{client: client.New(client.Config{URL: "ws://127.0.0.1:1", APIKey: "k", Logger: logr.Discard()})}
	connected := newFakeTrueNAS(t).controller().driver
	internal := status.Error(codes.Internal, "failed to delete volume: truenas: not connected")

	tests := []struct {
		name   string
		d      *Driver
		method string
		err    error
		want   codes.Code
	}{
		{"controller call, disconnected", disconnected, controllerMethodPrefix + "DeleteVolume", internal, codes.Unavailable},
		{"controller call, connected", connected, controllerMethodPrefix + "DeleteVolume", internal, codes.Internal},
		{"node call, disconnected", disconnected, "/csi.v1.Node/NodeStageVolume", internal, codes.Internal},
		{"not an internal error", disconnected, controllerMethodPrefix + "DeleteVolume", status.Error(codes.NotFound, "x"), codes.NotFound},
		{"node plugin, no client", &Driver{}, controllerMethodPrefix + "DeleteVolume", internal, codes.Internal},
		{"success", disconnected, controllerMethodPrefix + "DeleteVolume", nil, codes.OK},
	}
	for _, tt := range tests {
		if got := status.Code(tt.d.unavailableWhileDisconnected(tt.method, tt.err)); got != tt.want {
			t.Errorf("%s: code = %s, want %s", tt.name, got, tt.want)
		}
	}
}
