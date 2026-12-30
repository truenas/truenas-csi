package sanity

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"github.com/truenas/truenas-csi/pkg/driver"
)

// defaultISCSIPort is the port iscsiadm assumes for a portal given without one.
const defaultISCSIPort = "3260"

// Unstaging a volume served on a portal port other than 3260 must log the node out.
// Logout named the portal without its port, which iscsiadm reads as port 3260, so it
// found no session, and deleting the node record then failed with "session exists"
// on every retry. A relay on a port the system picks stands in for such a portal in
// front of the real one, so TrueNAS is left as it is. Covers an IPv6 portal, and a
// volume whose connector file is gone, whose portal comes from the session itself.
// Requires root, for example:
//
//	sudo env TRUENAS_URL=... bin/sanity.test -test.run 'NonDefaultPort' -test.v
func TestISCSIUnstageOnANonDefaultPortLogsOut(t *testing.T) {
	cc, nc, tmpDir := startISCSITestDriver(t)
	portal := os.Getenv("TRUENAS_ISCSI_PORTAL")
	if _, _, err := net.SplitHostPort(portal); err != nil {
		portal = net.JoinHostPort(portal, defaultISCSIPort)
	}
	mountCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}

	tests := []struct {
		name, listen    string
		removeConnector bool
	}{
		{"ipv4", "127.0.0.1:0", false},
		{"ipv6", "[::1]:0", false},
		{"ipv4-no-connector", "127.0.0.1:0", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Started first, so it closes after every volume's cleanup has logged out.
			relay := startRelay(t, tt.listen, portal)
			v := stageISCSIVolume(t, cc, nc, "sanity-iscsi-port-"+tt.name, filepath.Join(tmpDir, tt.name), mountCap,
				func(v *iscsiTestVolume) { v.publishContext[driver.PublishContextTargetPortal] = relay })
			_, port, _ := net.SplitHostPort(relay)
			if got := sessionPorts(v.iqn); len(got) != 1 || got[0] != port {
				t.Fatalf("session ports %v, want just the relay's %s", got, port)
			}
			if tt.removeConnector {
				removeConnectorFiles(t, v.iqn)
			}

			if _, err := nc.NodeUnstageVolume(context.Background(), &csi.NodeUnstageVolumeRequest{VolumeId: v.id, StagingTargetPath: v.stagingPath}); err != nil {
				t.Fatalf("NodeUnstageVolume with the portal on port %s: %v", port, err)
			}
			deadline := time.Now().Add(logoutWait)
			for loggedInTo(v.iqn) {
				if time.Now().After(deadline) {
					t.Fatalf("still logged in to %s after NodeUnstageVolume reported success", v.iqn)
				}
				time.Sleep(200 * time.Millisecond)
			}
			t.Logf("unstaged through portal %s and logged out", relay)
		})
	}
}

// startRelay accepts TCP connections at listen and passes each one on to target,
// both ways. It returns the address it listens on, and closes everything at test
// cleanup. Skips the test when it cannot listen, as with no IPv6 loopback.
func startRelay(t *testing.T, listen, target string) string {
	t.Helper()
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		t.Skipf("cannot listen on %s: %v", listen, err)
	}
	var (
		mu     sync.Mutex
		conns  []net.Conn
		closed bool
		wg     sync.WaitGroup
	)
	pipe := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		dst.Close()
		src.Close()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			mu.Lock()
			if closed {
				mu.Unlock()
				in.Close()
				out.Close()
				return
			}
			conns = append(conns, in, out)
			mu.Unlock()
			wg.Add(2)
			go pipe(out, in)
			go pipe(in, out)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		closed = true
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	if _, port, _ := net.SplitHostPort(ln.Addr().String()); port == defaultISCSIPort {
		t.Fatalf("relay got port %s, which would not test another port", port)
	}
	return ln.Addr().String()
}

// sessionPorts returns the target ports of the host's sessions to iqn.
func sessionPorts(iqn string) []string {
	var ports []string
	sessions, _ := filepath.Glob(filepath.Join(hostISCSISessionDir, "session*"))
	for _, s := range sessions {
		name, err := os.ReadFile(filepath.Join(s, "targetname"))
		if err != nil || strings.TrimSpace(string(name)) != iqn {
			continue
		}
		id := strings.TrimPrefix(filepath.Base(s), "session")
		if _, err := strconv.Atoi(id); err != nil {
			continue
		}
		conns, _ := filepath.Glob("/sys/class/iscsi_connection/connection" + id + ":*/persistent_port")
		for _, c := range conns {
			if port, err := os.ReadFile(c); err == nil {
				ports = append(ports, strings.TrimSpace(string(port)))
			}
		}
	}
	return ports
}
