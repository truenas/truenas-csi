package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/go-logr/logr"

	"github.com/truenas/truenas-csi/pkg/client"
)

// fakeTrueNAS is a stateful stand-in for the TrueNAS JSON-RPC API, enough of it
// for the iSCSI controller paths: each "<collection>.create|query|update|delete"
// method works on an in-memory collection of records, and query understands the
// filters and select option the client sends.
type fakeTrueNAS struct {
	t      *testing.T
	server *httptest.Server

	mu      sync.Mutex
	nextID  float64
	records map[string][]map[string]any
	calls   []fakeCall
	// fail makes the named method return an error, to interrupt a CreateVolume.
	fail map[string]bool
	// copies says how replication.run_onetime jobs go: at once (""), held running
	// until finishCopies (fakeCopiesHeld), or failing (fakeCopiesFail).
	copies string
	// apiVersion is the API version the fake serves; client.MinAPIVersion when
	// empty. Set it before connecting.
	apiVersion string
}

// How the fake's one-time replications go, for fakeTrueNAS.copies.
const (
	fakeCopiesHeld = "held"
	fakeCopiesFail = "fail"
)

type fakeCall struct {
	method string
	params []any
}

type fakeRPCRequest struct {
	ID     uint64 `json:"id"`
	Method string `json:"method"`
	Params []any  `json:"params"`
}

type fakeRPCResponse struct {
	ID      uint64           `json:"id"`
	JSONRPC string           `json:"jsonrpc"`
	Result  any              `json:"result"`
	Error   *client.RPCError `json:"error,omitempty"`
}

func newFakeTrueNAS(t *testing.T) *fakeTrueNAS {
	t.Helper()
	f := &fakeTrueNAS{t: t, nextID: 1, records: map[string][]map[string]any{}, fail: map[string]bool{}}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}

// controller returns a ControllerServer whose driver talks to the fake.
func (f *fakeTrueNAS) controller() *ControllerServer {
	f.t.Helper()
	c := client.New(client.Config{
		URL:    "ws" + strings.TrimPrefix(f.server.URL, "http"),
		APIKey: "test-api-key",
		Logger: logr.Discard(),
	})
	if err := c.Connect(context.Background()); err != nil {
		f.t.Fatalf("failed to connect to the fake TrueNAS: %v", err)
	}
	f.t.Cleanup(func() { _ = c.Close() })

	return &ControllerServer{driver: &Driver{
		client:        c,
		log:           logr.Discard(),
		iscsiPortal:   "10.0.0.1:3260",
		iscsiPortalID: 1,
		iscsiBasename: "iqn.2005-10.org.freenas.ctl",
	}}
}

func (f *fakeTrueNAS) serve(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/api/versions") {
		f.mu.Lock()
		version := f.apiVersion
		f.mu.Unlock()
		if version == "" {
			version = client.MinAPIVersion
		}
		_ = json.NewEncoder(w).Encode([]string{version})
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	for {
		var req fakeRPCRequest
		if err := wsjson.Read(r.Context(), conn, &req); err != nil {
			return
		}
		result, rpcErr := f.handle(req.Method, req.Params)
		if err := wsjson.Write(r.Context(), conn, fakeRPCResponse{ID: req.ID, JSONRPC: "2.0", Result: result, Error: rpcErr}); err != nil {
			return
		}
	}
}

func (f *fakeTrueNAS) handle(method string, params []any) (any, *client.RPCError) {
	switch method {
	case "auth.login_with_api_key":
		return true, nil
	case "core.ping":
		return "pong", nil
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeCall{method: method, params: params})
	if f.fail[method] {
		return nil, &client.RPCError{Code: -32001, Message: "injected failure for " + method}
	}

	if result, rpcErr, handled := f.handleSnapshot(method, params); handled {
		return result, rpcErr
	}
	if result, handled := f.handleJob(method, params); handled {
		return result, nil
	}

	dot := strings.LastIndex(method, ".")
	collection, op := method[:dot], method[dot+1:]
	switch op {
	case "create":
		record, _ := params[0].(map[string]any)
		if collection == "iscsi.auth" && record["discovery_auth"] == client.ISCSIAuthMethodCHAPMutual {
			for _, auth := range f.records[collection] {
				if auth["discovery_auth"] == client.ISCSIAuthMethodCHAPMutual {
					return nil, &client.RPCError{Code: -32602, Message: "Cannot specify CHAP_MUTUAL as only one such entry is permitted."}
				}
			}
		}
		if collection == "pool.dataset" {
			// TrueNAS 27 has no encryption algorithm option, and rejects one.
			enc, _ := record["encryption_options"].(map[string]any)
			if _, ok := enc["algorithm"]; ok && strings.HasPrefix(f.apiVersion, "v27") {
				return nil, &client.RPCError{Code: -32602, Message: "[EINVAL] data.FILESYSTEM.encryption_options.algorithm: Extra inputs are not permitted"}
			}
			// Created from a list, returned as TrueNAS returns them.
			if props, ok := record["user_properties"].([]any); ok {
				delete(record, "user_properties")
				applyUserPropertyUpdates(record, props)
			}
			record["id"] = record["name"]
		} else {
			record["id"] = f.nextID
			f.nextID++
		}
		f.records[collection] = append(f.records[collection], record)
		return record, nil
	case "get_instance":
		if record := f.find(collection, params[0]); record != nil {
			return record, nil
		}
		return nil, &client.RPCError{Code: -32001, Message: fmt.Sprintf("%v does not exist", params[0])}
	case "query":
		var filters []any
		var options map[string]any
		if len(params) > 0 {
			filters, _ = params[0].([]any)
		}
		if len(params) > 1 {
			options, _ = params[1].(map[string]any)
		}
		matched := []map[string]any{}
		for _, record := range f.records[collection] {
			if f.matches(record, filters) {
				matched = append(matched, record)
			}
		}
		return selectFields(matched, options), nil
	case "update":
		record := f.find(collection, params[0])
		if record == nil {
			return nil, &client.RPCError{Code: -32001, Message: "no such record"}
		}
		for k, v := range params[1].(map[string]any) {
			if k == "user_properties_update" {
				applyUserPropertyUpdates(record, v)
				continue
			}
			record[k] = v
		}
		return record, nil
	case "delete":
		if collection == "iscsi.auth" {
			if auth := f.find(collection, params[0]); auth != nil && f.tagInUse(auth["tag"]) {
				return nil, &client.RPCError{Code: -32001, Message: "Authorized access is being used by a target"}
			}
		}
		f.remove(collection, params[0])
		return true, nil
	}
	return nil, nil
}

// fakeUnknownUser is a user name the fake's filesystem.chown job fails on, as
// TrueNAS does for a user that does not exist.
const fakeUnknownUser = "no-such-user"

// handleJob runs filesystem.chown as TrueNAS does, as a job that core.get_jobs
// reports on. The job finishes at once.
func (f *fakeTrueNAS) handleJob(method string, params []any) (any, bool) {
	switch method {
	case "filesystem.chown":
		opts, _ := params[0].(map[string]any)
		job := map[string]any{"id": f.nextID, "state": "SUCCESS"}
		f.nextID++
		if opts["user"] == fakeUnknownUser {
			job["state"], job["error"] = "FAILED", "[EINVAL] filesystem.chown.user: "+fakeUnknownUser+": user does not exist"
		}
		f.records["core.job"] = append(f.records["core.job"], job)
		return job["id"], true
	case "replication.run_onetime":
		job := map[string]any{"id": f.nextID, "method": method, "arguments": params, "state": "RUNNING"}
		f.nextID++
		f.records["core.job"] = append(f.records["core.job"], job)
		switch f.copies {
		case fakeCopiesHeld:
		case fakeCopiesFail:
			job["state"], job["error"] = "FAILED", "[EFAULT] zfs receive failed"
		default:
			f.finishCopy(job)
		}
		return job["id"], true
	case "core.job_abort":
		for _, job := range f.records["core.job"] {
			if fmt.Sprint(job["id"]) == fmt.Sprint(params[0]) {
				job["state"] = "ABORTED"
			}
		}
		return nil, true
	case "core.get_jobs":
		filters, _ := params[0].([]any)
		matched := []map[string]any{}
		for _, job := range f.records["core.job"] {
			if f.matches(job, filters) {
				matched = append(matched, job)
			}
		}
		return matched, true
	}
	return nil, false
}

// finishCopy completes a one-time replication as TrueNAS does: the target is
// created with the snapshot it copied, no origin, and encryption when the copy
// asked for it. Called with f.mu held.
func (f *fakeTrueNAS) finishCopy(job map[string]any) {
	args, _ := job["arguments"].([]any)[0].(map[string]any)
	sources, _ := args["source_datasets"].([]any)
	target := fmt.Sprint(args["target_dataset"])
	name := strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(fmt.Sprint(args["name_regex"]), "^"), "$"), `\`, "")
	pool, _, _ := strings.Cut(target, "/")
	dataset := map[string]any{"id": target, "name": target, "pool": pool, "type": datasetTypeFilesystem, "encrypted": args["encryption"] == true}
	if source := f.find("pool.dataset", fmt.Sprint(sources[0])); source != nil {
		dataset["type"] = source["type"]
	}
	f.records["pool.dataset"] = append(f.records["pool.dataset"], dataset)
	f.records["pool.snapshot"] = append(f.records["pool.snapshot"], newFakeSnapshot(target, name))
	job["state"] = "SUCCESS"
}

// finishCopies completes the one-time replications held running.
func (f *fakeTrueNAS) finishCopies() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, job := range f.records["core.job"] {
		if job["method"] == "replication.run_onetime" && job["state"] == "RUNNING" {
			f.finishCopy(job)
		}
	}
}

// handleSnapshot gives snapshots the ZFS rules TrueNAS enforces: an immediate
// delete of a snapshot that clones depend on is refused, a deferred one marks it,
// and deleting its last clone destroys it.
func (f *fakeTrueNAS) handleSnapshot(method string, params []any) (any, *client.RPCError, bool) {
	switch method {
	case "pool.snapshot.create":
		opts, _ := params[0].(map[string]any)
		snapshot := newFakeSnapshot(fmt.Sprint(opts["dataset"]), fmt.Sprint(opts["name"]))
		f.records["pool.snapshot"] = append(f.records["pool.snapshot"], snapshot)
		return snapshot, nil, true
	case "pool.snapshot.clone":
		opts, _ := params[0].(map[string]any)
		dst := fmt.Sprint(opts["dataset_dst"])
		f.records["pool.dataset"] = append(f.records["pool.dataset"], map[string]any{
			"id": dst, "name": dst, "type": datasetTypeVolume, "origin": fakeOrigin(fmt.Sprint(opts["snapshot"])),
		})
		return true, nil, true
	case "pool.snapshot.delete":
		id := fmt.Sprint(params[0])
		opts, _ := params[1].(map[string]any)
		snapshot := f.find("pool.snapshot", id)
		if snapshot == nil {
			return nil, &client.RPCError{Code: -32001, Message: id + " does not exist"}, true
		}
		if clones := f.clonesOf(id); len(clones) > 0 {
			if opts["defer"] != true {
				return nil, &client.RPCError{Code: -32602, Message: fmt.Sprintf(
					"[EINVAL] options.defer: Please set this attribute as '%s' snapshot has dependent clones: %s", id, strings.Join(clones, ","))}, true
			}
			snapshot["properties"] = map[string]any{"defer_destroy": map[string]any{"value": "on"}}
			return true, nil, true
		}
		f.remove("pool.snapshot", id)
		return true, nil, true
	case "pool.dataset.rename":
		from := fmt.Sprint(params[0])
		opts, _ := params[1].(map[string]any)
		to := fmt.Sprint(opts["new_name"])
		dataset := f.find("pool.dataset", from)
		if dataset == nil {
			return nil, &client.RPCError{Code: -32001, Message: from + " does not exist"}, true
		}
		if opts["force"] != true {
			return nil, &client.RPCError{Code: -32602, Message: "[EINVAL] pool.dataset.rename.force: No safety checks are performed when renaming ZFS resources"}, true
		}
		dataset["id"], dataset["name"] = to, to
		for _, snapshot := range f.records["pool.snapshot"] {
			if snapshot["dataset"] == from {
				name := fmt.Sprint(snapshot["snapshot_name"])
				snapshot["dataset"], snapshot["id"], snapshot["name"] = to, to+"@"+name, to+"@"+name
			}
		}
		return nil, nil, true
	case "pool.dataset.delete":
		id := fmt.Sprint(params[0])
		opts, _ := params[1].(map[string]any)
		f.destroyDataset(id, opts["recursive"] == true)
		return true, nil, true
	}
	return nil, nil, false
}

// destroyDataset deletes dataset id as TrueNAS 26 and later do: recursively, it
// also destroys every dataset cloned from one of its snapshots.
func (f *fakeTrueNAS) destroyDataset(id string, recursive bool) {
	if recursive {
		for _, snapshot := range append([]map[string]any(nil), f.records["pool.snapshot"]...) {
			if snapshot["dataset"] == id {
				for _, clone := range f.clonesOf(fmt.Sprint(snapshot["id"])) {
					f.destroyDataset(clone, true)
				}
			}
		}
	}
	f.remove("pool.dataset", id)
	// ZFS destroys a deferred snapshot once its last clone is gone, and a
	// dataset's own snapshots go with it.
	// Runs under f.mu, so it copies the records rather than calling f.all.
	for _, snapshot := range append([]map[string]any(nil), f.records["pool.snapshot"]...) {
		pending := snapshot["properties"].(map[string]any)["defer_destroy"].(map[string]any)["value"] == "on"
		if snapshot["dataset"] == id || (pending && len(f.clonesOf(fmt.Sprint(snapshot["id"]))) == 0) {
			f.remove("pool.snapshot", snapshot["id"])
		}
	}
}

// applyUserPropertyUpdates applies a pool.dataset.update's user_properties_update
// to a dataset record, which then holds its user properties as TrueNAS returns
// them: each set on the dataset itself.
func applyUserPropertyUpdates(record map[string]any, updates any) {
	props, _ := record["user_properties"].(map[string]any)
	if props == nil {
		props = map[string]any{}
		record["user_properties"] = props
	}
	list, _ := updates.([]any)
	for _, raw := range list {
		update, _ := raw.(map[string]any)
		key := fmt.Sprint(update["key"])
		if update["remove"] == true {
			delete(props, key)
			continue
		}
		value := fmt.Sprint(update["value"])
		props[key] = map[string]any{"value": value, "rawvalue": value, "parsed": value, "source": "LOCAL"}
	}
}

// fakeOrigin is a dataset's origin property as TrueNAS returns it, for a clone of
// snapshot: TrueNAS 27 upper-cases "value", so only rawvalue and parsed hold the
// snapshot's name.
func fakeOrigin(snapshot string) map[string]any {
	return map[string]any{"rawvalue": snapshot, "parsed": snapshot, "value": strings.ToUpper(snapshot), "source": "NONE"}
}

func newFakeSnapshot(dataset, name string) map[string]any {
	return map[string]any{
		"id": dataset + "@" + name, "dataset": dataset, "name": dataset + "@" + name, "snapshot_name": name,
		"properties": map[string]any{"defer_destroy": map[string]any{"value": "off"}},
	}
}

// clonesOf returns the datasets cloned from snapshot.
func (f *fakeTrueNAS) clonesOf(snapshot string) []string {
	var clones []string
	for _, ds := range f.records["pool.dataset"] {
		if fmt.Sprint(fieldValue(ds, "origin.rawvalue")) == snapshot {
			clones = append(clones, fmt.Sprint(ds["id"]))
		}
	}
	return clones
}

// fieldValue returns a record's field as a query filter names it, following the
// dots into nested objects as TrueNAS does ("origin.rawvalue"), or nil.
func fieldValue(record map[string]any, field string) any {
	var value any = record
	for key := range strings.SplitSeq(field, ".") {
		m, ok := value.(map[string]any)
		if !ok {
			return nil
		}
		value = m[key]
	}
	return value
}

func (f *fakeTrueNAS) matches(record map[string]any, filters []any) bool {
	for _, raw := range filters {
		filter, _ := raw.([]any)
		if len(filter) != 3 {
			continue
		}
		value, want := fmt.Sprint(fieldValue(record, filter[0].(string))), fmt.Sprint(filter[2])
		switch filter[1] {
		case "=":
			if value != want {
				return false
			}
		case "^":
			if !strings.HasPrefix(value, want) {
				return false
			}
		case "$":
			if !strings.HasSuffix(value, want) {
				return false
			}
		case "in":
			list, _ := filter[2].([]any)
			if !slices.ContainsFunc(list, func(v any) bool { return fmt.Sprint(v) == value }) {
				return false
			}
		case "~":
			// TrueNAS matches the expression at the start of the value.
			if ok, _ := regexp.MatchString("^(?:"+want+")", value); !ok {
				return false
			}
		default:
			f.t.Errorf("fake TrueNAS: unsupported filter operator %v", filter[1])
			return false
		}
	}
	return true
}

// selectFields keeps only the fields options selects, as TrueNAS does.
func selectFields(records []map[string]any, options map[string]any) []map[string]any {
	fields, _ := options["select"].([]any)
	if len(fields) == 0 {
		return records
	}
	selected := make([]map[string]any, 0, len(records))
	for _, record := range records {
		entry := map[string]any{}
		for _, field := range fields {
			entry[fmt.Sprint(field)] = record[fmt.Sprint(field)]
		}
		selected = append(selected, entry)
	}
	return selected
}

func (f *fakeTrueNAS) find(collection string, id any) map[string]any {
	for _, record := range f.records[collection] {
		if fmt.Sprint(record["id"]) == fmt.Sprint(id) {
			return record
		}
	}
	return nil
}

func (f *fakeTrueNAS) remove(collection string, id any) {
	kept := f.records[collection][:0]
	for _, record := range f.records[collection] {
		if fmt.Sprint(record["id"]) != fmt.Sprint(id) {
			kept = append(kept, record)
		}
	}
	f.records[collection] = kept
}

func (f *fakeTrueNAS) tagInUse(tag any) bool {
	for _, target := range f.records["iscsi.target"] {
		for _, g := range groupsOf(target) {
			if fmt.Sprint(g["auth"]) == fmt.Sprint(tag) {
				return true
			}
		}
	}
	return false
}

func groupsOf(target map[string]any) []map[string]any {
	raw, _ := target["groups"].([]any)
	var groups []map[string]any
	for _, g := range raw {
		if group, ok := g.(map[string]any); ok {
			groups = append(groups, group)
		}
	}
	return groups
}

// seed stores a record as if something else had created it, and returns its id.
func (f *fakeTrueNAS) seed(collection string, record map[string]any) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.nextID
	f.nextID++
	record["id"] = id
	f.records[collection] = append(f.records[collection], record)
	return id
}

// all returns a snapshot of a collection.
func (f *fakeTrueNAS) all(collection string) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.records[collection]...)
}

// callsTo returns the params of every call to method.
func (f *fakeTrueNAS) callsTo(method string) [][]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out [][]any
	for _, c := range f.calls {
		if c.method == method {
			out = append(out, c.params)
		}
	}
	return out
}
