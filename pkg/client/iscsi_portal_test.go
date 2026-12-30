package client

import "testing"

// A portal that listens on :: only serves an IPv6 portal address; before, only
// 0.0.0.0 counted as listening everywhere, and an IPv6-only appliance had no
// portal the driver would use.
func TestGetISCSIPortalByAddress_IPv6(t *testing.T) {
	mock := NewMockTrueNASServer()
	defer mock.Close()
	mock.SetResponse(methodISCSIPortalQuery, MockResponse{Result: []ISCSIPortal{
		{ID: 1, Listen: []ISCSIPortalListen{{IP: "0.0.0.0", Port: 3260}}},
		{ID: 2, Listen: []ISCSIPortalListen{{IP: "::", Port: 3260}}},
	}})
	client := connectTestClient(t, mock)

	portal, err := client.GetISCSIPortalByAddress(testContext(t), "fd97:abcd::1000")
	assertNoError(t, err)
	if portal == nil || portal.ID != 2 {
		t.Fatalf("GetISCSIPortalByAddress(fd97:abcd::1000) = %+v, want portal 2, which listens on ::", portal)
	}

	portal, err = client.GetISCSIPortalByAddress(testContext(t), "10.0.0.1")
	assertNoError(t, err)
	if portal == nil || portal.ID != 1 {
		t.Fatalf("GetISCSIPortalByAddress(10.0.0.1) = %+v, want portal 1, which listens on 0.0.0.0", portal)
	}
}

func TestPortalListensOn(t *testing.T) {
	tests := []struct {
		name      string
		listen    string
		addresses []string
		want      bool
	}{
		{"IPv4 address", "10.0.0.1", []string{"10.0.0.1"}, true},
		{"another IPv4 address", "10.0.0.2", []string{"10.0.0.1"}, false},
		{"IPv4 wildcard, IPv4 address", "0.0.0.0", []string{"10.0.0.1"}, true},
		{"IPv6 address", "fd97:abcd::1000", []string{"fd97:abcd::1000"}, true},
		{"IPv6 address written out", "fd97:abcd:0:0:0:0:0:1000", []string{"fd97:abcd::1000"}, true},
		{"IPv6 wildcard, IPv6 address", "::", []string{"fd97:abcd::1000"}, true},
		{"IPv4 wildcard, IPv6 address", "0.0.0.0", []string{"fd97:abcd::1000"}, false},
		{"IPv6 wildcard, IPv4 address", "::", []string{"10.0.0.1"}, false},
		{"host name resolved to both families", "::", []string{"truenas.example.com", "10.0.0.1", "fd97:abcd::1000"}, true},
		{"host name that did not resolve, IPv4 wildcard", "0.0.0.0", []string{"truenas.example.com"}, true},
		{"host name that did not resolve, IPv6 wildcard", "::", []string{"truenas.example.com"}, true},
		{"host name that did not resolve, an address", "10.0.0.1", []string{"truenas.example.com"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := portalListensOn(tt.listen, tt.addresses); got != tt.want {
				t.Errorf("portalListensOn(%q, %q) = %v, want %v", tt.listen, tt.addresses, got, tt.want)
			}
		})
	}
}
