package driver

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/truenas/truenas-csi/pkg/client"
)

// fakeCalls returns the calls the fake received, in order.
func fakeCalls(f *fakeTrueNAS) []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// chownCall returns the one filesystem.chown call and its position, failing t
// unless there is exactly one.
func chownCall(t *testing.T, calls []fakeCall) (map[string]any, int) {
	t.Helper()
	index := -1
	for i, call := range calls {
		if call.method == "filesystem.chown" {
			if index >= 0 {
				t.Fatal("the volume root was chowned more than once")
			}
			index = i
		}
	}
	if index < 0 {
		t.Fatal("the volume root was not chowned")
	}
	params, _ := calls[index].params[0].(map[string]any)
	return params, index
}

func callIndex(calls []fakeCall, method string) int {
	return slices.IndexFunc(calls, func(c fakeCall) bool { return c.method == method })
}

func mapAllParameters(user string) map[string]string {
	return map[string]string{paramNFSMapAllUser: user, paramNFSMapAllGroup: "apps"}
}

// ZFS creates a volume root:wheel 0755. A share that squashes all access to
// another account left that account unable to write its own volume, and the
// kubelet's fsGroup chown was squashed as well.
func TestCreateNFSVolume_GivesTheRootToTheMappedAccount(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()

	volInfo, err := s.createNFSVolume(context.Background(), "tank/pvc-a", "tank/pvc-a", 1<<30, mapAllParameters("apps"))
	if err != nil {
		t.Fatalf("createNFSVolume() = %v", err)
	}

	calls := fakeCalls(f)
	params, chown := chownCall(t, calls)
	want := map[string]any{"path": volInfo.NFSPath, "user": "apps", "group": "apps"}
	if len(params) != len(want) {
		t.Errorf("chown params = %v, want %v and nothing that recurses", params, want)
	}
	for k, v := range want {
		if params[k] != v {
			t.Errorf("chown params = %v, want %v", params, want)
		}
	}
	if share := callIndex(calls, "sharing.nfs.create"); share < chown {
		t.Errorf("the share was created before the volume root was chowned, so a client could see it root-owned")
	}
}

func TestCreateNFSVolume_LeavesTheRootAloneWithoutAMappedAccount(t *testing.T) {
	for name, parameters := range map[string]map[string]string{
		"default, squashed to root:wheel": {},
		"root squashing off":              {paramNFSRootSquash: "false", paramNFSMapAllUser: "apps"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeTrueNAS(t)
			s := f.controller()
			if _, err := s.createNFSVolume(context.Background(), "tank/pvc-a", "tank/pvc-a", 1<<30, parameters); err != nil {
				t.Fatalf("createNFSVolume() = %v", err)
			}
			if callIndex(fakeCalls(f), "filesystem.chown") >= 0 {
				t.Error("the volume root was chowned")
			}
		})
	}
}

func TestCreateNFSVolume_FailedChownRemovesTheDataset(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()

	_, err := s.createNFSVolume(context.Background(), "tank/pvc-a", "tank/pvc-a", 1<<30, mapAllParameters(fakeUnknownUser))
	if err == nil || !strings.Contains(err.Error(), "user does not exist") {
		t.Fatalf("createNFSVolume() = %v, want TrueNAS's reason", err)
	}
	if f.find("pool.dataset", "tank/pvc-a") != nil {
		t.Error("the dataset was left behind")
	}
	if callIndex(fakeCalls(f), "sharing.nfs.create") >= 0 {
		t.Error("a share was created for a volume its account cannot write")
	}
}

// A clone of a volume an earlier version created starts out root-owned too.
func TestCreateNFSShareForClone_GivesTheRootToTheMappedAccount(t *testing.T) {
	f := newFakeTrueNAS(t)
	s := f.controller()
	dataset := &client.Dataset{Mountpoint: "/mnt/tank/pvc-clone"}

	if _, err := s.createNFSShareForClone(context.Background(), "tank/pvc-clone", "tank/pvc-clone", dataset, mapAllParameters("apps")); err != nil {
		t.Fatalf("createNFSShareForClone() = %v", err)
	}

	calls := fakeCalls(f)
	params, chown := chownCall(t, calls)
	if params["path"] != dataset.Mountpoint || params["user"] != "apps" {
		t.Errorf("chown params = %v, want the clone's root for apps", params)
	}
	if share := callIndex(calls, "sharing.nfs.create"); share < chown {
		t.Errorf("the clone's share was created before its root was chowned")
	}
}
