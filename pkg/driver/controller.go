package driver

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/truenas/truenas-csi/pkg/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// defaultOperationTimeout is the default timeout for TrueNAS API operations
	defaultOperationTimeout = 5 * time.Minute

	// shortOperationTimeout is used for quick operations like queries
	shortOperationTimeout = 30 * time.Second

	// nfsShareCleanupDelay is the time to wait after deleting an NFS share
	// before deleting the underlying dataset. This allows the NFS server to
	// release client state and kernel references. Similar to csi-driver-nfs's
	// timeout-based cleanup approach.
	nfsShareCleanupDelay = 2 * time.Second

	// Snapshot task defaults
	defaultSnapshotRetention     = 2
	defaultSnapshotRetentionUnit = "WEEK"
	defaultSnapshotNamingSchema  = "auto-%Y-%m-%d_%H-%M"

	// Encryption defaults
	defaultEncryptionAlgorithm = "AES-256-GCM"

	// Cron schedule field count
	cronFieldCount = 5

	// iSCSI target name length limit (TrueNAS enforces max 120 characters)
	maxISCSITargetNameLength = 120

	// iSCSI extent name length limit (TrueNAS enforces max 64 characters)
	maxISCSIExtentNameLength = 64

	// defaultISCSIBlocksize is the default logical block size for iSCSI extents
	defaultISCSIBlocksize = 512

	// defaultNFSMapAllUser and defaultNFSMapAllGroup set the NFS share user/group
	// mapping so all client operations appear as root:wheel on the server.
	defaultNFSMapAllUser  = "root"
	defaultNFSMapAllGroup = "wheel"

	// defaultNFSMapRootUser and defaultNFSMapRootGroup are used when nfs.rootSquash
	// is disabled: incoming root maps to root:wheel (no_root_squash) and other UIDs
	// are preserved, so a pod fsGroup can chown the volume root.
	defaultNFSMapRootUser  = "root"
	defaultNFSMapRootGroup = "wheel"

	// Default values
	defaultVolBlockSize = "16K"
	defaultSyncMode     = "STANDARD"

	// ZFS dataset types
	datasetTypeFilesystem = "FILESYSTEM"
	datasetTypeVolume     = "VOLUME"
)

// StorageClass parameter keys
const (
	paramProtocol     = "protocol"
	paramPool         = "pool"
	paramDatasetPath  = "datasetPath"
	paramCompression  = "compression"
	paramSync         = "sync"
	paramVolBlockSize = "volblocksize"
	paramSparse       = "sparse"

	// iSCSI parameters
	paramISCSIBlockSize      = "iscsi.blocksize"
	paramISCSIIQNBase        = "iscsi.iqn-base"
	paramISCSIIQNPrefix      = "iscsi.iqn-prefix"
	paramISCSIChapUser       = "iscsi.chapUser"
	paramISCSIChapSecret     = "iscsi.chapSecret"
	paramISCSIChapPeerUser   = "iscsi.chapPeerUser"
	paramISCSIChapPeerSecret = "iscsi.chapPeerSecret"
	paramISCSIInitiators     = "iscsi.initiators"

	// NVMe-oF parameters. DH-CHAP credentials are plaintext StorageClass params
	// (like iSCSI CHAP) and flow to the node via the volume context.
	paramNVMeOFHostNQN       = "nvmeof.hostNQN"
	paramNVMeOFDHCHAPKey     = "nvmeof.dhchapKey"
	paramNVMeOFDHCHAPCtrlKey = "nvmeof.dhchapCtrlKey"
	paramNVMeOFDHCHAPHash    = "nvmeof.dhchapHash"
	paramNVMeOFDHCHAPDHGroup = "nvmeof.dhchapDHGroup"

	// NVMe-oF defaults
	defaultNVMeOFTransport = "tcp"

	// Delete options
	paramForceDelete             = "forceDelete"
	paramDeleteExtentsWithTarget = "deleteExtentsWithTarget"

	// Encryption parameters
	paramEncryption            = "encryption"
	paramEncryptionAlgorithm   = "encryption.algorithm"
	paramEncryptionPassphrase  = "encryption.passphrase"
	paramEncryptionKey         = "encryption.key"
	paramEncryptionGenerateKey = "encryption.generateKey"
	paramEncryptionPBKDF2Iters = "encryption.pbkdf2iters"

	// Snapshot parameters
	paramSnapshotSchedule      = "snapshot.schedule"
	paramSnapshotNaming        = "snapshot.naming"
	paramSnapshotRetention     = "snapshot.retention"
	paramSnapshotRetentionUnit = "snapshot.retentionUnit"
	paramSnapshotRecursive     = "snapshot.recursive"
)

const (
	_   = iota
	KiB = 1 << (10 * iota)
	MiB
	GiB
	TiB

	// minVolumeSize is the minimum volume size accepted by TrueNAS SCALE API.
	// The API rejects refquota/volsize values between 1 and 1 GiB.
	minVolumeSize = GiB
)

// Validation sets use map[T]struct{} for memory efficiency (empty struct = 0 bytes)
var (
	ValidCompressionAlgorithms = map[string]struct{}{
		"OFF": {}, "LZ4": {}, "GZIP": {}, "GZIP-1": {}, "GZIP-9": {},
		"ZSTD": {}, "ZSTD-1": {}, "ZSTD-3": {}, "ZSTD-5": {}, "ZSTD-7": {}, "ZSTD-9": {},
		"ZLE": {}, "LZJB": {},
	}

	ValidVolBlockSizes = map[string]struct{}{
		"512": {}, "1K": {}, "2K": {}, "4K": {}, "8K": {},
		"16K": {}, "32K": {}, "64K": {}, "128K": {},
	}

	ValidISCSIBlockSizes = map[int]struct{}{
		512: {}, 1024: {}, 2048: {}, 4096: {},
	}
)

// ControllerServer implements the CSI Controller service
type ControllerServer struct {
	driver *Driver
	csi.UnimplementedControllerServer

	// iscsiAuthMu serializes iSCSI auth tag allocation with the auth creation.
	iscsiAuthMu sync.Mutex

	// cloneSnapshotMu keeps a clone in progress from losing what it clones: clones
	// hold it for reading; the sweep of leftover clone snapshots, and DeleteVolume
	// between its check for clones and its delete, for writing.
	cloneSnapshotMu sync.RWMutex
}

// withTimeout wraps a context with a timeout if it doesn't already have a deadline
func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		// Context already has a deadline, don't override
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// NewControllerServer creates a new controller server
func NewControllerServer(d *Driver) *ControllerServer {
	return &ControllerServer{
		driver: d,
	}
}

// validateVolumeCapabilities checks if the requested capabilities are supported
func (s *ControllerServer) validateVolumeCapabilities(caps []*csi.VolumeCapability) error {
	supportedModes := s.driver.VolumeCaps()
	for _, cap := range caps {
		// Must have either block or mount capability
		if cap.GetBlock() == nil && cap.GetMount() == nil {
			return fmt.Errorf("either block or mount volume capability is required")
		}
		if cap.AccessMode == nil {
			return fmt.Errorf("access mode is required")
		}
		modeSupported := false
		for _, supported := range supportedModes {
			if cap.AccessMode.Mode == supported.Mode {
				modeSupported = true
				break
			}
		}
		if !modeSupported {
			return fmt.Errorf("access mode %v not supported", cap.AccessMode.Mode)
		}
	}
	return nil
}

// validateStorageClassParameters validates StorageClass parameters
func (s *ControllerServer) validateStorageClassParameters(ctx context.Context, parameters map[string]string) error {
	// Validate compression algorithm
	if val, ok := parameters[paramCompression]; ok {
		if _, valid := ValidCompressionAlgorithms[strings.ToUpper(val)]; !valid {
			return fmt.Errorf("invalid compression algorithm: %s (valid: OFF, LZ4, GZIP, ZSTD, ZLE, LZJB)", val)
		}
	}

	// Validate protocol
	if val, ok := parameters[paramProtocol]; ok {
		val = strings.ToLower(val)
		if val != ProtocolNFS && val != ProtocolISCSI && val != ProtocolNVMeOF {
			return fmt.Errorf("invalid protocol: %s (valid: nfs, iscsi, nvmeof)", val)
		}
	}

	// Validate NVMe-oF DH-CHAP parameters
	if err := validateNVMeOFParameters(parameters); err != nil {
		return err
	}

	// Validate iSCSI CHAP parameters
	if _, err := iscsiAccessFromParameters(parameters); err != nil {
		return err
	}

	// Validate pool exists
	if pool, ok := parameters[paramPool]; ok {
		if _, err := s.driver.Client().GetPool(ctx, pool); err != nil {
			return fmt.Errorf("pool %s does not exist or is not accessible", pool)
		}
	}

	// Validate volblocksize (iSCSI)
	if val, ok := parameters[paramVolBlockSize]; ok {
		if _, valid := ValidVolBlockSizes[strings.ToUpper(val)]; !valid {
			return fmt.Errorf("invalid volblocksize: %s (valid: 512, 1K, 2K, 4K, 8K, 16K, 32K, 64K, 128K)", val)
		}
	}

	// Validate iSCSI blocksize
	if val, ok := parameters[paramISCSIBlockSize]; ok {
		bs, err := strconv.Atoi(val)
		if err != nil {
			return fmt.Errorf("invalid iscsi.blocksize: %s (valid: 512, 1024, 2048, 4096)", val)
		}
		if _, valid := ValidISCSIBlockSizes[bs]; !valid {
			return fmt.Errorf("invalid iscsi.blocksize: %s (valid: 512, 1024, 2048, 4096)", val)
		}
	}

	// Validate sparse (must be "true" or "false")
	if val, ok := parameters[paramSparse]; ok {
		lower := strings.ToLower(val)
		if lower != "true" && lower != "false" {
			return fmt.Errorf("invalid sparse value: %s (valid: true, false)", val)
		}
	}

	// Validate datasetPath (no leading/trailing slashes, no path traversal)
	if val, ok := parameters[paramDatasetPath]; ok && val != "" {
		if strings.Contains(val, "..") || strings.HasPrefix(val, "/") || strings.HasSuffix(val, "/") {
			return fmt.Errorf("invalid datasetPath: %s (must be a relative path with no '..' components)", val)
		}
	}

	// Validate snapshot schedule format
	if schedule, ok := parameters[paramSnapshotSchedule]; ok && schedule != "" {
		parts := strings.Fields(schedule)
		if len(parts) != cronFieldCount {
			return fmt.Errorf("invalid snapshot.schedule: expected %d fields (minute hour dom month dow), got %d", cronFieldCount, len(parts))
		}
	}

	// Validate snapshot retention
	if val, ok := parameters[paramSnapshotRetention]; ok && val != "" {
		days, err := strconv.Atoi(val)
		if err != nil || days < 1 || days > 365 {
			return fmt.Errorf("invalid snapshot.retention: %s (valid: 1-365 days)", val)
		}
	}

	// Validate deterministic naming and adoption parameters
	if err := validateNamingParameters(parameters); err != nil {
		return err
	}

	return nil
}

// idempotentVolumeResponse builds the CreateVolume response for a volume that
// already exists.
//
// The requested content source is echoed back. The external-provisioner rejects a
// source-backed request answered without one and calls DeleteVolume to clean up, so
// omitting it destroys the very clone the CO just asked for, mid-publish. The source
// is taken from the request rather than read back from the dataset's ZFS origin:
// provisioned names are generated per PVC, so the same name is never reused for a
// different source, and a promoted or copy-restored dataset has no origin to compare.
func idempotentVolumeResponse(volumeID string, capacityBytes int64, volumeContext map[string]string, source *csi.VolumeContentSource) *csi.CreateVolumeResponse {
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeID,
			CapacityBytes: capacityBytes,
			VolumeContext: volumeContext,
			ContentSource: source,
		},
	}
}

// CreateVolume creates a new volume on TrueNAS, either as an NFS share or iSCSI target.
func (s *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (resp *csi.CreateVolumeResponse, err error) {
	ctx, cancel := withTimeout(ctx, defaultOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("CreateVolume called", "name", req.Name)

	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}

	if len(req.VolumeCapabilities) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}

	if err := s.validateVolumeCapabilities(req.VolumeCapabilities); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume capabilities: %v", err)
	}

	var requiredBytes int64
	if req.CapacityRange != nil {
		requiredBytes = req.CapacityRange.RequiredBytes
		if requiredBytes < 0 {
			return nil, status.Error(codes.InvalidArgument, "required bytes cannot be negative")
		}
	}
	if requiredBytes > 0 && requiredBytes < minVolumeSize {
		requiredBytes = minVolumeSize
	}

	parameters := req.Parameters
	if parameters == nil {
		parameters = make(map[string]string)
	}

	// Validate StorageClass parameters
	if err := s.validateStorageClassParameters(ctx, parameters); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid storage class parameters: %v", err)
	}

	protocol := s.driver.GetProtocolFromParameters(parameters)
	pool := s.driver.GetPoolFromParameters(parameters)

	defer func() { s.driver.metrics.RecordVolumeOperation(protocol, volumeOperationCreate, err) }()

	volumeName, deterministic, err := resolveVolumeName(req.Name, parameters)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	datasetPath := pool + "/" + volumeName
	if dsPath, ok := parameters[paramDatasetPath]; ok && dsPath != "" {
		datasetPath = pool + "/" + dsPath + "/" + volumeName
	}
	volumeID := datasetPath

	// Check block volume compatibility with protocol (NFS cannot back raw block).
	// This validates the request, so it runs before the idempotency check below,
	// which would otherwise answer an invalid request with a success.
	for _, cap := range req.VolumeCapabilities {
		if cap.GetBlock() != nil && protocol != ProtocolISCSI && protocol != ProtocolNVMeOF {
			return nil, status.Error(codes.InvalidArgument, "block volume mode is not supported for NFS protocol")
		}
	}

	existingDataset, err := s.driver.Client().GetDataset(ctx, datasetPath)
	if err == nil && existingDataset != nil && volumeDeleted(existingDataset) {
		return nil, status.Errorf(codes.AlreadyExists,
			"a volume named %s was deleted and is kept until the volumes cloned from it and its VolumeSnapshots are deleted; the name cannot be reused until then",
			volumeID)
	}
	if err == nil && existingDataset != nil {
		// When deterministic naming (nameTemplate) is used, require adoptExisting=true
		// before attaching to a pre-existing dataset so a new PVC does not silently
		// bind to leftover data unless explicitly opted in.
		if deterministic && !isAdoptExistingEnabled(parameters) {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s already exists (set %s=true on the StorageClass to adopt existing volumes)",
				volumeID, paramAdoptExisting)
		}
		// Never adopt a pre-existing dataset when a volume content source
		// (snapshot restore or volume clone) was requested; otherwise the
		// requested dataSource would be silently ignored.
		if deterministic && req.VolumeContentSource != nil {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s already exists and cannot be adopted when a volume content source is specified",
				volumeID)
		}

		// Verify the existing dataset type matches the requested protocol.
		wantType := datasetTypeFilesystem
		if protocol == ProtocolISCSI || protocol == ProtocolNVMeOF {
			wantType = datasetTypeVolume
		}
		if existingDataset.Type != "" && existingDataset.Type != wantType {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s already exists with dataset type %s, incompatible with protocol %s",
				volumeID, existingDataset.Type, protocol)
		}

		// Volume already exists - check if compatible (idempotency / adoption)
		var existingCapacity int64
		if existingDataset.Type == datasetTypeVolume {
			// iSCSI/NVMe-oF ZVOL - use Volsize
			existingCapacity = existingDataset.Volsize
		} else {
			// NFS filesystem - use RefQuota
			existingCapacity = existingDataset.RefQuota
		}

		s.driver.Log().V(LogLevelDebug).Info("Checking existing volume capacity",
			"volumeId", volumeID,
			"datasetType", existingDataset.Type,
			"existingCapacity", existingCapacity,
			"requestedCapacity", requiredBytes,
			"refQuota", existingDataset.RefQuota,
			"volsize", existingDataset.Volsize)

		// If requested capacity is larger than existing, return AlreadyExists error
		// Special case: if existingCapacity is 0, it means no quota is set (unlimited)
		if requiredBytes > 0 && existingCapacity > 0 && existingCapacity < requiredBytes {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s already exists with capacity %d bytes, but %d bytes requested",
				volumeID, existingCapacity, requiredBytes)
		}

		// Return existing capacity (or requested if no quota)
		returnedCapacity := existingCapacity
		if returnedCapacity == 0 {
			returnedCapacity = requiredBytes
		}

		// Ensure the full protocol chain exists for the existing dataset/ZVOL
		// (handles both interrupted CreateVolume retries and cross-cluster adoption).
		volumeContext := copyParameters(parameters)
		if existingDataset.Type == datasetTypeVolume {
			switch protocol {
			case ProtocolISCSI:
				volumeContext, err = s.ensureISCSIChain(ctx, volumeID, datasetPath, parameters)
			case ProtocolNVMeOF:
				volumeContext, err = s.ensureNVMeOFChain(ctx, volumeID, datasetPath, parameters)
			}
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to ensure %s resources for existing volume: %v", protocol, err)
			}
		} else if protocol == ProtocolNFS {
			volumeContext, err = s.ensureNFSShare(ctx, volumeID, existingDataset, parameters)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to ensure nfs share for existing volume: %v", err)
			}
		}

		s.driver.Log().V(LogLevelDebug).Info("Volume already exists, returning existing volume",
			"volumeId", volumeID, "capacity", returnedCapacity, "protocol", protocol)
		return idempotentVolumeResponse(volumeID, returnedCapacity, volumeContext, req.VolumeContentSource), nil
	}

	if req.VolumeContentSource != nil {
		return s.createVolumeFromSource(ctx, req, volumeID, datasetPath, protocol, parameters)
	}

	var volInfo *VolumeInfo
	switch protocol {
	case ProtocolISCSI:
		volInfo, err = s.createISCSIVolume(ctx, volumeID, datasetPath, requiredBytes, parameters)
	case ProtocolNVMeOF:
		volInfo, err = s.createNVMeOFVolume(ctx, volumeID, datasetPath, requiredBytes, parameters)
	default:
		volInfo, err = s.createNFSVolume(ctx, volumeID, datasetPath, requiredBytes, parameters)
	}

	if err != nil {
		if errors.Is(err, client.ErrUnsupportedEncryption) {
			return nil, status.Errorf(codes.InvalidArgument, "invalid storage class parameters: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "failed to create volume: %v", err)
	}

	resp = &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volInfo.ID,
			CapacityBytes: volInfo.CapacityBytes,
			VolumeContext: volInfo.VolumeContext,
			ContentSource: volInfo.ContentSource,
		},
	}

	s.driver.Log().V(LogLevelDebug).Info("Volume created successfully", "volumeId", volumeID)
	return resp, nil
}

// applyNFSShareParameters configures an NFS share's user/group mapping and access
// lists from StorageClass parameters. By default all access is squashed to a
// single user via mapall (defaultNFSMapAllUser:defaultNFSMapAllGroup, overridable
// via nfs.mapAllUser/nfs.mapAllGroup). Setting nfs.rootSquash="false" instead maps
// incoming root to root:wheel (no_root_squash) and preserves other UIDs, so that a
// pod fsGroup (the driver sets CSIDriver fsGroupPolicy: File) can chown the volume
// root for ownership-sensitive non-root workloads such as PostgreSQL/CNPG. mapall
// and no_root_squash are mutually exclusive — mapall would re-squash root — so the
// mapall parameters are ignored when root squashing is disabled.
func applyNFSShareParameters(opts *client.NFSShareCreateOptions, parameters map[string]string) {
	stringPtr := func(s string) *string { return &s }

	if mapAllUser, mapAllGroup, squashed := nfsMapAll(parameters); squashed {
		opts.MapAllUser = stringPtr(mapAllUser)
		opts.MapAllGroup = stringPtr(mapAllGroup)
	} else {
		opts.MapRootUser = stringPtr(defaultNFSMapRootUser)
		opts.MapRootGroup = stringPtr(defaultNFSMapRootGroup)
	}

	if hosts, ok := parameters[paramNFSHosts]; ok {
		opts.Hosts = strings.Split(hosts, ",")
	}
	if networks, ok := parameters[paramNFSNetworks]; ok {
		opts.Networks = strings.Split(networks, ",")
	}
}

// nfsMapAll returns the user and group an NFS share squashes all access to, or
// squashed false when the StorageClass turns root squashing off and clients keep
// their own IDs.
func nfsMapAll(parameters map[string]string) (user, group string, squashed bool) {
	if val, ok := parameters[paramNFSRootSquash]; ok && strings.EqualFold(val, "false") {
		return "", "", false
	}
	user, group = defaultNFSMapAllUser, defaultNFSMapAllGroup
	if val := parameters[paramNFSMapAllUser]; val != "" {
		user = val
	}
	if val := parameters[paramNFSMapAllGroup]; val != "" {
		group = val
	}
	return user, group, true
}

// ownNFSVolumeRoot gives the root of a new NFS volume to the account its share
// squashes all access to. ZFS creates it root:wheel 0755, which that account
// cannot write, and the kubelet cannot hand it to a pod's fsGroup either, since
// its chown is squashed too. Nothing changes when access is squashed to
// root:wheel, or not squashed at all.
func (s *ControllerServer) ownNFSVolumeRoot(ctx context.Context, mountpoint string, parameters map[string]string) error {
	user, group, squashed := nfsMapAll(parameters)
	if !squashed || (user == defaultNFSMapAllUser && group == defaultNFSMapAllGroup) {
		return nil
	}
	if err := s.driver.Client().Chown(ctx, mountpoint, user, group); err != nil {
		return fmt.Errorf("failed to give the volume root to %s:%s, which its NFS share maps all access to: %w", user, group, err)
	}
	return nil
}

// createNFSVolume creates a ZFS filesystem dataset and NFS share for the volume.
func (s *ControllerServer) createNFSVolume(ctx context.Context, volumeID, datasetPath string, capacityBytes int64, parameters map[string]string) (*VolumeInfo, error) {
	compression := CompressionLZ4
	if val, ok := parameters[paramCompression]; ok {
		compression = strings.ToUpper(val)
	}

	sync := defaultSyncMode
	if val, ok := parameters[paramSync]; ok {
		sync = strings.ToUpper(val)
	}

	datasetOpts := &client.DatasetCreateOptions{
		Name:        datasetPath,
		Type:        datasetTypeFilesystem,
		RefQuota:    capacityBytes,
		Compression: compression,
		Sync:        sync,
		Properties:  make(map[string]any),
	}

	// Enable ancestor creation when datasetPath or nameTemplate places volumes in a subdirectory
	if _, ok := parameters[paramDatasetPath]; ok || strings.Count(datasetPath, "/") > 1 {
		datasetOpts.CreateAncestors = true
	}

	for key, value := range parameters {
		if propName, found := strings.CutPrefix(key, "zfs."); found {
			datasetOpts.Properties[propName] = value
		}
	}

	// Add encryption options if configured
	if encOpts := parseEncryptionOptions(parameters); encOpts != nil {
		datasetOpts.Encryption = true
		datasetOpts.EncryptionOptions = encOpts
		inheritEncryption := false
		datasetOpts.InheritEncryption = &inheritEncryption
		s.driver.Log().V(LogLevelDebug).Info("Enabling encryption for dataset", "dataset", datasetPath, "algorithm", encOpts.Algorithm)
	}
	labelNewDataset(datasetOpts, pvcOf(parameters))

	dataset, err := s.driver.Client().CreateDataset(ctx, datasetOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to create dataset: %w", err)
	}

	mountpoint := dataset.Mountpoint
	if mountpoint == "" {
		mountpoint = filepath.Join(DefaultMountpoint, datasetPath)
	}

	// Before the share exists, so the first client to mount sees the owner.
	if err := s.ownNFSVolumeRoot(ctx, mountpoint, parameters); err != nil {
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
		return nil, err
	}

	shareOpts := &client.NFSShareCreateOptions{
		Path:     mountpoint,
		Comment:  volumeDescription(volumeDescriptionVolume, volumeID, pvcOf(parameters), 0),
		Enabled:  true,
		ReadOnly: false,
	}
	applyNFSShareParameters(shareOpts, parameters)

	s.driver.Log().V(LogLevelDebug).Info("Creating NFS share", "mountpoint", mountpoint, "hosts", shareOpts.Hosts, "networks", shareOpts.Networks)
	share, err := s.driver.Client().CreateNFSShare(ctx, shareOpts)
	if err != nil {
		s.driver.Log().Error(err, "Failed to create NFS share", "mountpoint", mountpoint)
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
		return nil, fmt.Errorf("failed to create NFS share: %w", err)
	}
	s.driver.Log().V(LogLevelInfo).Info("Successfully created NFS share", "shareId", share.ID, "path", mountpoint)

	// Create snapshot task if configured in parameters
	if _, err := s.createSnapshotTaskFromParameters(ctx, datasetPath, parameters); err != nil {
		s.driver.Log().Error(err, "Failed to create snapshot task for volume", "dataset", datasetPath)
		// Don't fail volume creation if snapshot task fails
	}

	pool := client.ExtractPoolFromPath(datasetPath)
	volInfo := &VolumeInfo{
		ID:            volumeID,
		Name:          volumeID,
		CapacityBytes: capacityBytes,
		DatasetPath:   datasetPath,
		PoolName:      pool,
		Protocol:      ProtocolNFS,
		NFSPath:       mountpoint,
		NFSShareID:    share.ID,
		VolumeContext: parameters,
	}

	if s.driver.NFSServer() != "" {
		volInfo.VolumeContext[PublishContextNFSServer] = s.driver.NFSServer()
	}
	volInfo.VolumeContext[PublishContextNFSPath] = mountpoint

	return volInfo, nil
}

// volumeTargetNamePrefix starts the name of every volume's iSCSI target and NVMe-oF
// subsystem. Nodes find a volume's session by that name when no connector file
// records it, so the names must not change for existing volumes.
const volumeTargetNamePrefix = "csi-"

// ensureNFSShare verifies that an NFS share exists for an existing filesystem
// dataset (creating it if missing) and returns the populated volume context.
func (s *ControllerServer) ensureNFSShare(ctx context.Context, volumeID string, dataset *client.Dataset, parameters map[string]string) (map[string]string, error) {
	mountpoint := dataset.Mountpoint
	if mountpoint == "" {
		mountpoint = filepath.Join(DefaultMountpoint, dataset.Name)
	}

	share, err := s.driver.Client().GetNFSShareByPath(ctx, mountpoint)
	if err != nil || share == nil {
		shareOpts := &client.NFSShareCreateOptions{
			Path:     mountpoint,
			Comment:  volumeDescription(volumeDescriptionVolume, volumeID, pvcOf(parameters), 0),
			Enabled:  true,
			ReadOnly: false,
		}
		applyNFSShareParameters(shareOpts, parameters)
		if _, err := s.driver.Client().CreateNFSShare(ctx, shareOpts); err != nil {
			return nil, fmt.Errorf("failed to create NFS share for existing dataset %s: %w", dataset.Name, err)
		}
	}

	volCtx := copyParameters(parameters)
	if s.driver.NFSServer() != "" {
		volCtx[PublishContextNFSServer] = s.driver.NFSServer()
	}
	volCtx[PublishContextNFSPath] = mountpoint
	return volCtx, nil
}

// makeISCSITargetSuffix creates a valid iSCSI target name suffix from a volume ID.
// The name is converted to lowercase and non-allowed characters are replaced with
// dashes to comply with TrueNAS's requirement: lowercase alphanumeric, dot, dash,
// and colon only. Truncated to fit within TrueNAS's 120 character limit.
func makeISCSITargetSuffix(volumeID string) string {
	suffix := strings.ToLower(volumeTargetNamePrefix + volumeID)
	result := make([]byte, 0, len(suffix))
	for i := 0; i < len(suffix); i++ {
		c := suffix[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == ':' {
			result = append(result, c)
		} else {
			result = append(result, '-')
		}
	}
	suffix = string(result)
	return truncateWithHash(suffix, maxISCSITargetNameLength)
}

// makeISCSIExtentName creates a valid iSCSI extent name from a volume ID.
// TrueNAS limits extent names to 64 characters.
func makeISCSIExtentName(volumeID string) string {
	return truncateWithHash(volumeID, maxISCSIExtentNameLength)
}

// maxNVMeSubsysNameLength bounds the generated subsystem name. The full subnqn
// (basenqn + ":" + name) must stay within the NVMe 223-byte NQN limit; volume IDs
// are short (pvc-<uuid>), so this is generous.
const maxNVMeSubsysNameLength = 200

var validNVMeOFHashes = map[string]bool{"SHA-256": true, "SHA-384": true, "SHA-512": true}

var validNVMeOFDHGroups = map[string]bool{
	"2048-BIT": true, "3072-BIT": true, "4096-BIT": true, "6144-BIT": true, "8192-BIT": true,
}

// validateNVMeOFParameters validates the NVMe-oF DH-CHAP StorageClass parameters.
func validateNVMeOFParameters(parameters map[string]string) error {
	hostNQN := parameters[paramNVMeOFHostNQN]
	key := parameters[paramNVMeOFDHCHAPKey]
	ctrlKey := parameters[paramNVMeOFDHCHAPCtrlKey]

	if key != "" && hostNQN == "" {
		return fmt.Errorf("%s is required when %s is set", paramNVMeOFHostNQN, paramNVMeOFDHCHAPKey)
	}
	if ctrlKey != "" && key == "" {
		return fmt.Errorf("%s (mutual auth) requires %s", paramNVMeOFDHCHAPCtrlKey, paramNVMeOFDHCHAPKey)
	}
	if h, ok := parameters[paramNVMeOFDHCHAPHash]; ok && h != "" && !validNVMeOFHashes[h] {
		return fmt.Errorf("invalid %s: %s (valid: SHA-256, SHA-384, SHA-512)", paramNVMeOFDHCHAPHash, h)
	}
	if g, ok := parameters[paramNVMeOFDHCHAPDHGroup]; ok && g != "" && !validNVMeOFDHGroups[g] {
		return fmt.Errorf("invalid %s: %s (valid: 2048-BIT, 3072-BIT, 4096-BIT, 6144-BIT, 8192-BIT)", paramNVMeOFDHCHAPDHGroup, g)
	}
	return nil
}

// makeNVMeSubsysName creates a valid subsystem name from a volume ID. TrueNAS
// generates the subnqn from the global basenqn plus this name, so it is sanitized
// to NQN-safe characters.
func makeNVMeSubsysName(volumeID string) string {
	name := strings.ToLower(volumeTargetNamePrefix + volumeID)
	result := make([]byte, 0, len(name))
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-' {
			result = append(result, c)
		} else {
			result = append(result, '-')
		}
	}
	name = string(result)
	if len(name) > maxNVMeSubsysNameLength {
		name = name[:maxNVMeSubsysNameLength]
	}
	return name
}

// buildZVOLCreateOptions builds the dataset create options for a ZVOL, shared by
// the iSCSI and NVMe-oF volume creation paths (compression, volblocksize, sparse,
// zfs.* properties, encryption, ancestor creation).
func (s *ControllerServer) buildZVOLCreateOptions(datasetPath string, capacityBytes int64, parameters map[string]string) *client.DatasetCreateOptions {
	compression := CompressionLZ4
	if val, ok := parameters[paramCompression]; ok {
		compression = strings.ToUpper(val)
	}

	volblocksize := defaultVolBlockSize
	if val, ok := parameters[paramVolBlockSize]; ok {
		volblocksize = val
	}

	opts := &client.DatasetCreateOptions{
		Name:         datasetPath,
		Type:         datasetTypeVolume,
		Volsize:      capacityBytes,
		Volblocksize: volblocksize,
		Compression:  compression,
		Properties:   make(map[string]any),
	}

	if _, ok := parameters[paramDatasetPath]; ok || strings.Count(datasetPath, "/") > 1 {
		opts.CreateAncestors = true
	}

	if val, ok := parameters[paramSparse]; ok && strings.EqualFold(val, "true") {
		sparse := true
		opts.Sparse = &sparse
		s.driver.Log().V(LogLevelDebug).Info("Enabling sparse (thin) provisioning for ZVOL", "dataset", datasetPath)
	}

	for key, value := range parameters {
		if propName, found := strings.CutPrefix(key, "zfs."); found {
			opts.Properties[propName] = value
		}
	}

	if encOpts := parseEncryptionOptions(parameters); encOpts != nil {
		opts.Encryption = true
		opts.EncryptionOptions = encOpts
		inheritEncryption := false
		opts.InheritEncryption = &inheritEncryption
		s.driver.Log().V(LogLevelDebug).Info("Enabling encryption for ZVOL", "dataset", datasetPath, "algorithm", encOpts.Algorithm)
	}
	labelNewDataset(opts, pvcOf(parameters))

	return opts
}

// ensureNVMeHost gets or creates a shared nvmet host for the StorageClass's hostNQN.
// Hosts are shared across all volumes in a StorageClass; concurrent creation is
// tolerated by re-querying on conflict.
func (s *ControllerServer) ensureNVMeHost(ctx context.Context, parameters map[string]string) (int, error) {
	hostNQN := parameters[paramNVMeOFHostNQN]
	if hostNQN == "" {
		return 0, fmt.Errorf("nvmeof.hostNQN is required for DH-CHAP")
	}

	if host, err := s.driver.Client().GetNVMeHostByNQN(ctx, hostNQN); err == nil && host != nil {
		return host.ID, nil
	} else if err != nil && !client.IsNotFoundError(err) {
		return 0, fmt.Errorf("failed to query NVMe-oF host: %w", err)
	}

	opts := &client.NVMeHostCreateOptions{
		HostNQN:       hostNQN,
		DHCHAPKey:     parameters[paramNVMeOFDHCHAPKey],
		DHCHAPCtrlKey: parameters[paramNVMeOFDHCHAPCtrlKey],
		DHCHAPHash:    parameters[paramNVMeOFDHCHAPHash],
		DHCHAPDHGroup: parameters[paramNVMeOFDHCHAPDHGroup],
	}
	host, err := s.driver.Client().CreateNVMeHost(ctx, opts)
	if err != nil {
		// Another concurrent CreateVolume in the same StorageClass may have created it.
		if existing, qerr := s.driver.Client().GetNVMeHostByNQN(ctx, hostNQN); qerr == nil && existing != nil {
			return existing.ID, nil
		}
		return 0, fmt.Errorf("failed to create NVMe-oF host: %w", err)
	}
	return host.ID, nil
}

// createNVMeOFVolume creates a ZVOL and the NVMe-oF subsystem/namespace/port chain
// (plus DH-CHAP host authorization when configured). Cleanup on failure is reverse
// order; the shared port and shared host are never deleted here.
func (s *ControllerServer) createNVMeOFVolume(ctx context.Context, volumeID, datasetPath string, capacityBytes int64, parameters map[string]string) (*VolumeInfo, error) {
	portID, err := s.driver.NVMeOFPortID(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve NVMe-oF port: %w", err)
	}

	datasetOpts := s.buildZVOLCreateOptions(datasetPath, capacityBytes, parameters)
	if _, err := s.driver.Client().CreateDataset(ctx, datasetOpts); err != nil {
		return nil, fmt.Errorf("failed to create ZVOL: %w", err)
	}
	cleanupDataset := func() {
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
	}

	hostNQN := parameters[paramNVMeOFHostNQN]
	allowAnyHost := hostNQN == ""

	subsys, err := s.driver.Client().CreateNVMeSubsystem(ctx, makeNVMeSubsysName(volumeID), allowAnyHost)
	if err != nil {
		cleanupDataset()
		return nil, fmt.Errorf("failed to create NVMe-oF subsystem: %w", err)
	}

	zvolPath := "zvol/" + datasetPath
	ns, err := s.driver.Client().CreateNVMeNamespace(ctx, subsys.ID, client.NVMeDeviceTypeZVOL, zvolPath)
	if err != nil {
		s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
		cleanupDataset()
		return nil, fmt.Errorf("failed to create NVMe-oF namespace: %w", err)
	}

	portSubsys, err := s.driver.Client().CreateNVMePortSubsys(ctx, portID, subsys.ID)
	if err != nil {
		s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID)
		s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
		cleanupDataset()
		return nil, fmt.Errorf("failed to link NVMe-oF port to subsystem: %w", err)
	}

	var hostID, hostSubsysID int
	if hostNQN != "" {
		hostID, err = s.ensureNVMeHost(ctx, parameters)
		if err != nil {
			s.driver.Client().DeleteNVMePortSubsys(ctx, portSubsys.ID)
			s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID)
			s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
			cleanupDataset()
			return nil, err
		}
		hs, err := s.driver.Client().CreateNVMeHostSubsys(ctx, hostID, subsys.ID)
		if err != nil {
			s.driver.Client().DeleteNVMePortSubsys(ctx, portSubsys.ID)
			s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID)
			s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
			cleanupDataset()
			return nil, fmt.Errorf("failed to authorize host on NVMe-oF subsystem: %w", err)
		}
		hostSubsysID = hs.ID
	}

	// Create snapshot task if configured (best-effort, like iSCSI).
	if _, err := s.createSnapshotTaskFromParameters(ctx, datasetPath, parameters); err != nil {
		s.driver.Log().Error(err, "Failed to create snapshot task for volume", "dataset", datasetPath)
	}

	pool := client.ExtractPoolFromPath(datasetPath)
	volInfo := &VolumeInfo{
		ID:                volumeID,
		Name:              volumeID,
		CapacityBytes:     capacityBytes,
		DatasetPath:       datasetPath,
		PoolName:          pool,
		Protocol:          ProtocolNVMeOF,
		NVMeSubNQN:        subsys.SubNQN,
		NVMeNamespaceUUID: ns.DeviceUUID,
		NVMeSubsysID:      subsys.ID,
		NVMeNamespaceID:   ns.ID,
		NVMePortID:        portID,
		NVMeHostID:        hostID,
		NVMeHostSubsysID:  hostSubsysID,
		VolumeContext:     parameters,
	}
	s.driver.Log().V(LogLevelDebug).Info("Created NVMe-oF volume", "volumeId", volumeID, "subNQN", subsys.SubNQN, "nsUUID", ns.DeviceUUID)
	return volInfo, nil
}

// ensureNVMeOFChain verifies the NVMe-oF subsystem/namespace/port chain exists for
// an existing ZVOL and creates any missing pieces (mirrors ensureISCSIChain for a
// CreateVolume interrupted after the ZVOL was created). Returns the volume context.
func (s *ControllerServer) ensureNVMeOFChain(ctx context.Context, volumeID, datasetPath string, parameters map[string]string) (map[string]string, error) {
	zvolPath := "zvol/" + datasetPath

	// If the namespace already exists, the chain is complete.
	if _, err := s.driver.Client().GetNVMeNamespaceByDevice(ctx, zvolPath); err == nil {
		return parameters, nil
	} else if !client.IsNotFoundError(err) {
		return nil, fmt.Errorf("failed to query NVMe-oF namespace: %w", err)
	}

	portID, err := s.driver.NVMeOFPortID(ctx)
	if err != nil {
		return nil, err
	}

	hostNQN := parameters[paramNVMeOFHostNQN]
	allowAnyHost := hostNQN == ""

	subsysName := makeNVMeSubsysName(volumeID)
	subsys, err := s.driver.Client().GetNVMeSubsystemByName(ctx, subsysName)
	if err != nil {
		if !client.IsNotFoundError(err) {
			return nil, fmt.Errorf("failed to query NVMe-oF subsystem: %w", err)
		}
		subsys, err = s.driver.Client().CreateNVMeSubsystem(ctx, subsysName, allowAnyHost)
		if err != nil {
			return nil, fmt.Errorf("failed to create NVMe-oF subsystem: %w", err)
		}
	}

	if _, err := s.driver.Client().CreateNVMeNamespace(ctx, subsys.ID, client.NVMeDeviceTypeZVOL, zvolPath); err != nil {
		return nil, fmt.Errorf("failed to create NVMe-oF namespace: %w", err)
	}

	if links, _ := s.driver.Client().GetNVMePortSubsysBySubsystem(ctx, subsys.ID); len(links) == 0 {
		if _, err := s.driver.Client().CreateNVMePortSubsys(ctx, portID, subsys.ID); err != nil {
			return nil, fmt.Errorf("failed to link NVMe-oF port to subsystem: %w", err)
		}
	}

	if hostNQN != "" {
		hostID, err := s.ensureNVMeHost(ctx, parameters)
		if err != nil {
			return nil, err
		}
		hostLinks, _ := s.driver.Client().GetNVMeHostSubsysBySubsystem(ctx, subsys.ID)
		linked := false
		for _, hl := range hostLinks {
			if hl.Host != nil && hl.Host.ID == hostID {
				linked = true
				break
			}
		}
		if !linked {
			if _, err := s.driver.Client().CreateNVMeHostSubsys(ctx, hostID, subsys.ID); err != nil {
				return nil, fmt.Errorf("failed to authorize host on NVMe-oF subsystem: %w", err)
			}
		}
	}

	return parameters, nil
}

// deleteNVMeOFResources tears down the NVMe-oF chain for a volume children-first
// (host links → port links → namespaces → subsystem). The shared TCP port is never
// deleted; a shared DH-CHAP host is garbage-collected only when its last
// host_subsys link is removed. Best-effort: errors are logged, not returned.
func (s *ControllerServer) deleteNVMeOFResources(ctx context.Context, volInfo *VolumeInfo) {
	subsysID := volInfo.NVMeSubsysID
	if subsysID == 0 {
		s.driver.Log().V(LogLevelDebug).Info("No NVMe-oF subsystem ID for volume, skipping cleanup", "volumeId", volInfo.ID)
		return
	}

	// Remove host authorizations, GC'ing shared hosts that become unreferenced.
	hostLinks, err := s.driver.Client().GetNVMeHostSubsysBySubsystem(ctx, subsysID)
	if err != nil {
		s.driver.Log().V(LogLevelDebug).Error(err, "Failed to query NVMe-oF host links", "subsysId", subsysID)
	}
	for _, hl := range hostLinks {
		if err := s.driver.Client().DeleteNVMeHostSubsys(ctx, hl.ID); err != nil {
			s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete NVMe-oF host link", "id", hl.ID)
			continue
		}
		if hl.Host == nil {
			continue
		}
		remaining, err := s.driver.Client().GetNVMeHostSubsysByHost(ctx, hl.Host.ID)
		if err != nil {
			s.driver.Log().V(LogLevelDebug).Error(err, "Failed to query remaining host links", "hostId", hl.Host.ID)
			continue
		}
		if len(remaining) == 0 {
			if err := s.driver.Client().DeleteNVMeHost(ctx, hl.Host.ID); err != nil {
				s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete NVMe-oF host", "hostId", hl.Host.ID)
			}
		}
	}

	// Remove port associations (the shared port itself stays).
	portLinks, err := s.driver.Client().GetNVMePortSubsysBySubsystem(ctx, subsysID)
	if err != nil {
		s.driver.Log().V(LogLevelDebug).Error(err, "Failed to query NVMe-oF port links", "subsysId", subsysID)
	}
	for _, pl := range portLinks {
		if err := s.driver.Client().DeleteNVMePortSubsys(ctx, pl.ID); err != nil {
			s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete NVMe-oF port link", "id", pl.ID)
		}
	}

	// Delete namespaces, then the subsystem.
	namespaces, err := s.driver.Client().GetNVMeNamespacesBySubsystem(ctx, subsysID)
	if err != nil {
		s.driver.Log().V(LogLevelDebug).Error(err, "Failed to query NVMe-oF namespaces", "subsysId", subsysID)
	}
	for _, ns := range namespaces {
		if err := s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID); err != nil {
			s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete NVMe-oF namespace", "id", ns.ID)
		}
	}
	if err := s.driver.Client().DeleteNVMeSubsystem(ctx, subsysID); err != nil {
		s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete NVMe-oF subsystem", "subsysId", subsysID)
	}
}

// ensureISCSIChain verifies that the iSCSI target, extent, and target-extent association
// exist for an existing ZVOL. If any are missing (e.g., a previous CreateVolume was
// interrupted by a connection drop after creating the ZVOL), they are created, and
// the target is given the same access control a single-pass CreateVolume gives it.
// Returns the volume context map with targetPortal, targetIQN, and lun populated.
func (s *ControllerServer) ensureISCSIChain(ctx context.Context, volumeID, datasetPath string, parameters map[string]string) (map[string]string, error) {
	access, err := iscsiAccessFromParameters(parameters)
	if err != nil {
		return nil, err
	}

	zvolPath := fmt.Sprintf("zvol/%s", datasetPath)
	iqnBase := s.driver.ResolveISCSIIQNBase(ctx, parameters)
	targetSuffix := makeISCSITargetSuffix(volumeID)
	extentName := makeISCSIExtentName(volumeID)

	portalID, err := s.driver.ISCSIPortalID(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve iSCSI portal ID: %w", err)
	}

	blocksize := defaultISCSIBlocksize
	if val, ok := parameters[paramISCSIBlockSize]; ok {
		if bs, err := strconv.Atoi(val); err == nil {
			blocksize = bs
		}
	}

	// Check if extent already exists for this ZVOL
	extent, err := s.driver.Client().GetISCSIExtentByDisk(ctx, zvolPath)
	if err != nil {
		// Extent doesn't exist - create it along with target and association
		s.driver.Log().Info("iSCSI extent missing for existing ZVOL, completing iSCSI setup", "volumeId", volumeID, "zvolPath", zvolPath)

		target, err := s.ensureISCSITarget(ctx, volumeID, targetSuffix, portalID, access)
		if err != nil {
			return nil, err
		}

		extent, err = s.driver.Client().CreateISCSIExtent(ctx, extentName, zvolPath, blocksize,
			volumeDescription(volumeDescriptionVolume, volumeID, access.pvc, 0))
		if err != nil {
			return nil, fmt.Errorf("failed to create iSCSI extent: %w", err)
		}

		_, err = s.driver.Client().CreateISCSITargetExtent(ctx, target.ID, extent.ID, iscsiVolumeLUN)
		if err != nil {
			return nil, fmt.Errorf("failed to associate target and extent: %w", err)
		}

		return s.iscsiVolumeContext(parameters, fmt.Sprintf("%s:%s", iqnBase, target.Name), 0), nil
	}

	// Extent exists - look up the target via target-extent association
	targetExtent, err := s.driver.Client().GetISCSITargetExtentByExtent(ctx, extent.ID)
	if err != nil {
		// Association missing - extent exists but wasn't linked to a target yet.
		// Find or create the target, then create the association.
		s.driver.Log().Info("iSCSI target-extent association missing, completing setup", "volumeId", volumeID, "extentId", extent.ID)

		target, err := s.ensureISCSITarget(ctx, volumeID, targetSuffix, portalID, access)
		if err != nil {
			return nil, err
		}

		_, err = s.driver.Client().CreateISCSITargetExtent(ctx, target.ID, extent.ID, iscsiVolumeLUN)
		if err != nil {
			return nil, fmt.Errorf("failed to associate target and extent: %w", err)
		}

		return s.iscsiVolumeContext(parameters, fmt.Sprintf("%s:%s", iqnBase, target.Name), 0), nil
	}

	target, err := s.driver.Client().GetISCSITargetByID(ctx, targetExtent.Target)
	if err != nil {
		return nil, fmt.Errorf("failed to find iSCSI target: %w", err)
	}
	if err := s.enforceISCSIAccess(ctx, volumeID, target, portalID, access); err != nil {
		return nil, err
	}

	return s.iscsiVolumeContext(parameters, fmt.Sprintf("%s:%s", iqnBase, target.Name), targetExtent.LunID), nil
}

// copyParameters returns a shallow copy of the map.
func copyParameters(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// createISCSIVolume creates a ZVOL with iSCSI target, extent, and optional CHAP authentication.
// bridgeISCSICHAPParams copies the controller-side CHAP StorageClass parameters
// (used to create the TrueNAS target auth) into the node-side names the node reads
// from the volume context to authenticate the session, so a StorageClass only
// needs to specify the credentials once. Standard CHAP (iscsi.chapUser/chapSecret)
// maps to the initiator's outgoing credentials (iscsi.chapUsername/chapPassword);
// mutual CHAP (iscsi.chapPeerUser/chapPeerSecret) maps to the incoming credentials
// the initiator expects the target to present (iscsi.chapUsernameIn/chapPasswordIn).
// An explicitly-set node-side value is left untouched.
func bridgeISCSICHAPParams(parameters map[string]string) {
	copyIfUnset := func(dst, src string) {
		if parameters[dst] == "" && parameters[src] != "" {
			parameters[dst] = parameters[src]
		}
	}
	copyIfUnset(paramCHAPUsername, paramISCSIChapUser)
	copyIfUnset(paramCHAPPassword, paramISCSIChapSecret)
	copyIfUnset(paramCHAPUsernameIn, paramISCSIChapPeerUser)
	copyIfUnset(paramCHAPPasswordIn, paramISCSIChapPeerSecret)
}

func (s *ControllerServer) createISCSIVolume(ctx context.Context, volumeID, datasetPath string, capacityBytes int64, parameters map[string]string) (*VolumeInfo, error) {
	access, err := iscsiAccessFromParameters(parameters)
	if err != nil {
		return nil, err
	}

	portalID, err := s.driver.ISCSIPortalID(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve iSCSI portal ID: %w", err)
	}

	datasetOpts := s.buildZVOLCreateOptions(datasetPath, capacityBytes, parameters)

	_, err = s.driver.Client().CreateDataset(ctx, datasetOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to create ZVOL: %w", err)
	}

	// The auth entry and initiator group the StorageClass asks for, referenced by
	// the target's portal group.
	group, undoAccess, err := s.createISCSIAccess(ctx, volumeID, portalID, access)
	if err != nil {
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
		return nil, err
	}

	iqnBase := s.driver.ResolveISCSIIQNBase(ctx, parameters)

	targetSuffix := makeISCSITargetSuffix(volumeID)
	target, err := s.driver.Client().CreateISCSITargetWithGroup(ctx, targetSuffix,
		volumeDescription(volumeDescriptionVolume, volumeID, access.pvc, maxISCSITargetAliasLength), group)
	if err != nil {
		undoAccess()
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
		return nil, fmt.Errorf("failed to create iSCSI target: %w", err)
	}

	zvolPath := fmt.Sprintf("zvol/%s", datasetPath)
	blocksize := defaultISCSIBlocksize
	if val, ok := parameters[paramISCSIBlockSize]; ok {
		if bs, err := strconv.Atoi(val); err == nil {
			blocksize = bs
		}
	}

	extent, err := s.driver.Client().CreateISCSIExtent(ctx, makeISCSIExtentName(volumeID), zvolPath, blocksize,
		volumeDescription(volumeDescriptionVolume, volumeID, access.pvc, 0))
	if err != nil {
		// Full cleanup: target, initiator, auth, dataset
		s.driver.Client().DeleteISCSITarget(ctx, target.ID, &client.ISCSITargetDeleteOptions{Force: true})
		undoAccess()
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
		return nil, fmt.Errorf("failed to create iSCSI extent: %w", err)
	}

	_, err = s.driver.Client().CreateISCSITargetExtent(ctx, target.ID, extent.ID, iscsiVolumeLUN)
	if err != nil {
		// Full cleanup: extent, target, initiator, auth, dataset
		s.driver.Client().DeleteISCSIExtent(ctx, extent.ID, &client.ISCSIExtentDeleteOptions{Force: true})
		s.driver.Client().DeleteISCSITarget(ctx, target.ID, &client.ISCSITargetDeleteOptions{Force: true})
		undoAccess()
		s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
		return nil, fmt.Errorf("failed to associate target and extent: %w", err)
	}

	// Create snapshot task if configured in parameters
	if _, err := s.createSnapshotTaskFromParameters(ctx, datasetPath, parameters); err != nil {
		s.driver.Log().Error(err, "Failed to create snapshot task for volume", "dataset", datasetPath)
		// Don't fail volume creation if snapshot task fails
	}

	fullIQN := fmt.Sprintf("%s:%s", iqnBase, target.Name)

	pool := client.ExtractPoolFromPath(datasetPath)
	volInfo := &VolumeInfo{
		ID:                volumeID,
		Name:              volumeID,
		CapacityBytes:     capacityBytes,
		DatasetPath:       datasetPath,
		PoolName:          pool,
		Protocol:          ProtocolISCSI,
		TargetIQN:         fullIQN,
		TargetPortal:      s.driver.ISCSIPortal(),
		LUN:               iscsiVolumeLUN,
		ISCSITargetID:     target.ID,
		ISCSIExtentID:     extent.ID,
		ISCSITargetGroups: []client.ISCSITargetGroup{group},
		VolumeContext:     s.iscsiVolumeContext(parameters, fullIQN, 0),
	}

	return volInfo, nil
}

// createVolumeFromSource creates a volume from a snapshot or existing volume by cloning.
func (s *ControllerServer) createVolumeFromSource(ctx context.Context, req *csi.CreateVolumeRequest, volumeID, datasetPath, protocol string, parameters map[string]string) (*csi.CreateVolumeResponse, error) {
	s.driver.Log().V(LogLevelDebug).Info("Creating volume from content source", "volumeId", volumeID)
	contentSource := req.VolumeContentSource

	switch {
	case contentSource.GetSnapshot() != nil:
		snapshot := contentSource.GetSnapshot()
		if snapshot.SnapshotId == "" {
			return nil, status.Error(codes.InvalidArgument, "snapshot ID is required")
		}

		var err error
		if detachedRequested(parameters, paramDetachedVolumesFromSnapshots) {
			if err := s.copySnapshotDetached(ctx, volumeID, snapshot.SnapshotId, datasetPath, parameters); err != nil {
				return nil, err
			}
		} else {
			s.driver.Log().V(LogLevelDebug).Info("Cloning snapshot", "snapshotId", snapshot.SnapshotId, "datasetPath", datasetPath)
			s.cloneSnapshotMu.RLock()
			_, err = s.driver.Client().CloneSnapshot(ctx, snapshot.SnapshotId, datasetPath)
			s.cloneSnapshotMu.RUnlock()
			if err != nil {
				if client.IsNotFoundError(err) {
					return nil, status.Errorf(codes.NotFound, "source snapshot %s not found", snapshot.SnapshotId)
				}
				return nil, status.Errorf(codes.Internal, "failed to clone snapshot: %v", err)
			}
		}
		s.labelDataset(ctx, datasetPath, pvcOf(parameters))

		requiredBytes := req.CapacityRange.RequiredBytes
		if requiredBytes > 0 && requiredBytes < minVolumeSize {
			requiredBytes = minVolumeSize
		}
		if requiredBytes > 0 {
			updateOpts := &client.DatasetUpdateOptions{}
			if isZVOLProtocol(protocol) {
				updateOpts.Volsize = &requiredBytes
				clonedDs, err := s.driver.Client().GetDataset(ctx, datasetPath)
				if err != nil {
					return nil, status.Errorf(codes.Internal, "failed to query cloned dataset for sparse detection: %v", err)
				}
				if clonedDs.RefReservation > 0 {
					updateOpts.RefReservation = &requiredBytes
				}
			} else {
				updateOpts.RefQuota = &requiredBytes
			}
			err = s.driver.Client().UpdateDataset(ctx, datasetPath, updateOpts)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to set capacity on restored volume: %v", err)
			}
		}

		dataset, err := s.driver.Client().GetDataset(ctx, datasetPath)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to get cloned dataset: %v", err)
		}

		var volInfo *VolumeInfo
		switch protocol {
		case ProtocolISCSI:
			volInfo, err = s.createISCSITargetForClone(ctx, volumeID, datasetPath, requiredBytes, parameters)
		case ProtocolNVMeOF:
			volInfo, err = s.createNVMeOFTargetForClone(ctx, volumeID, datasetPath, requiredBytes, parameters)
		default:
			volInfo, err = s.createNFSShareForClone(ctx, volumeID, datasetPath, dataset, parameters)
		}

		if err != nil {
			s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
			return nil, status.Errorf(codes.Internal, "failed to create share for clone: %v", err)
		}

		volInfo.ContentSource = contentSource

		capacityBytes := dataset.RefQuota
		if isZVOLProtocol(protocol) {
			capacityBytes = requiredBytes
		}

		return &csi.CreateVolumeResponse{
			Volume: &csi.Volume{
				VolumeId:      volumeID,
				CapacityBytes: capacityBytes,
				VolumeContext: volInfo.VolumeContext,
				ContentSource: contentSource,
			},
		}, nil

	case contentSource.GetVolume() != nil:
		sourceVolume := contentSource.GetVolume()
		if sourceVolume.VolumeId == "" {
			return nil, status.Error(codes.InvalidArgument, "source volume ID is required")
		}

		sourceInfo, err := s.driver.GetVolumeInfo(sourceVolume.VolumeId)
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "source volume not found: %v", err)
		}

		if detachedRequested(parameters, paramDetachedVolumesFromVolumes) {
			err = s.copyVolumeDetached(ctx, volumeID, sourceInfo.DatasetPath, datasetPath, parameters)
		} else {
			err = s.cloneFromVolume(ctx, volumeID, sourceInfo.DatasetPath, datasetPath)
		}
		if err != nil {
			return nil, err
		}
		s.labelDataset(ctx, datasetPath, pvcOf(parameters))

		requiredBytes := req.CapacityRange.RequiredBytes
		if requiredBytes > 0 && requiredBytes < minVolumeSize {
			requiredBytes = minVolumeSize
		}
		if requiredBytes > 0 {
			updateOpts := &client.DatasetUpdateOptions{}
			if isZVOLProtocol(protocol) {
				updateOpts.Volsize = &requiredBytes
				clonedDs, err := s.driver.Client().GetDataset(ctx, datasetPath)
				if err != nil {
					return nil, status.Errorf(codes.Internal, "failed to query cloned dataset for sparse detection: %v", err)
				}
				if clonedDs.RefReservation > 0 {
					updateOpts.RefReservation = &requiredBytes
				}
			} else {
				updateOpts.RefQuota = &requiredBytes
			}
			err = s.driver.Client().UpdateDataset(ctx, datasetPath, updateOpts)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to set capacity on cloned volume: %v", err)
			}
		}

		dataset, err := s.driver.Client().GetDataset(ctx, datasetPath)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to get cloned dataset: %v", err)
		}

		var volInfo *VolumeInfo
		switch protocol {
		case ProtocolISCSI:
			volInfo, err = s.createISCSITargetForClone(ctx, volumeID, datasetPath, requiredBytes, parameters)
		case ProtocolNVMeOF:
			volInfo, err = s.createNVMeOFTargetForClone(ctx, volumeID, datasetPath, requiredBytes, parameters)
		default:
			volInfo, err = s.createNFSShareForClone(ctx, volumeID, datasetPath, dataset, parameters)
		}

		if err != nil {
			s.driver.Client().DeleteDataset(ctx, datasetPath, &client.DatasetDeleteOptions{Recursive: true, Force: true})
			return nil, status.Errorf(codes.Internal, "failed to create share for clone: %v", err)
		}

		volInfo.ContentSource = contentSource

		capacityBytes := dataset.RefQuota
		if isZVOLProtocol(protocol) {
			capacityBytes = requiredBytes
		}

		return &csi.CreateVolumeResponse{
			Volume: &csi.Volume{
				VolumeId:      volumeID,
				CapacityBytes: capacityBytes,
				VolumeContext: volInfo.VolumeContext,
				ContentSource: contentSource,
			},
		}, nil

	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported volume content source")
	}
}

// createNFSShareForClone creates an NFS share for a cloned dataset.
func (s *ControllerServer) createNFSShareForClone(ctx context.Context, volumeID, datasetPath string, dataset *client.Dataset, parameters map[string]string) (*VolumeInfo, error) {
	mountpoint := dataset.Mountpoint
	if mountpoint == "" {
		mountpoint = fmt.Sprintf("/mnt/%s", datasetPath)
	}

	// A clone of a volume an earlier version created has a root:wheel root too.
	if err := s.ownNFSVolumeRoot(ctx, mountpoint, parameters); err != nil {
		return nil, err
	}

	shareOpts := &client.NFSShareCreateOptions{
		Path:     mountpoint,
		Comment:  volumeDescription(volumeDescriptionClone, volumeID, pvcOf(parameters), 0),
		Enabled:  true,
		ReadOnly: false,
	}
	applyNFSShareParameters(shareOpts, parameters)

	share, err := s.driver.Client().CreateNFSShare(ctx, shareOpts)
	if err != nil {
		return nil, err
	}

	volInfo := &VolumeInfo{
		ID:            volumeID,
		Name:          volumeID,
		CapacityBytes: dataset.RefQuota,
		DatasetPath:   datasetPath,
		PoolName:      client.ExtractPoolFromPath(datasetPath),
		Protocol:      ProtocolNFS,
		NFSPath:       mountpoint,
		NFSShareID:    share.ID,
		VolumeContext: parameters,
	}

	if s.driver.NFSServer() != "" {
		volInfo.VolumeContext[PublishContextNFSServer] = s.driver.NFSServer()
	}
	volInfo.VolumeContext[PublishContextNFSPath] = mountpoint

	return volInfo, nil
}

// createISCSITargetForClone creates iSCSI target and extent for a cloned ZVOL, with
// the access control its StorageClass asks for, just as for a new volume.
func (s *ControllerServer) createISCSITargetForClone(ctx context.Context, volumeID, datasetPath string, capacityBytes int64, parameters map[string]string) (*VolumeInfo, error) {
	access, err := iscsiAccessFromParameters(parameters)
	if err != nil {
		return nil, err
	}

	portalID, err := s.driver.ISCSIPortalID(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve iSCSI portal ID: %w", err)
	}

	iqnBase := s.driver.ResolveISCSIIQNBase(ctx, parameters)

	group, undoAccess, err := s.createISCSIAccess(ctx, volumeID, portalID, access)
	if err != nil {
		return nil, err
	}

	targetSuffix := makeISCSITargetSuffix(volumeID)
	target, err := s.driver.Client().CreateISCSITargetWithGroup(ctx, targetSuffix,
		volumeDescription(volumeDescriptionClone, volumeID, access.pvc, maxISCSITargetAliasLength), group)
	if err != nil {
		undoAccess()
		return nil, err
	}

	zvolPath := fmt.Sprintf("zvol/%s", datasetPath)
	extent, err := s.driver.Client().CreateISCSIExtent(ctx, makeISCSIExtentName(volumeID), zvolPath, defaultISCSIBlocksize,
		volumeDescription(volumeDescriptionClone, volumeID, access.pvc, 0))
	if err != nil {
		s.driver.Client().DeleteISCSITarget(ctx, target.ID, &client.ISCSITargetDeleteOptions{Force: true})
		undoAccess()
		return nil, err
	}

	_, err = s.driver.Client().CreateISCSITargetExtent(ctx, target.ID, extent.ID, iscsiVolumeLUN)
	if err != nil {
		s.driver.Client().DeleteISCSIExtent(ctx, extent.ID, &client.ISCSIExtentDeleteOptions{Force: true})
		s.driver.Client().DeleteISCSITarget(ctx, target.ID, &client.ISCSITargetDeleteOptions{Force: true})
		undoAccess()
		return nil, err
	}

	fullIQN := fmt.Sprintf("%s:%s", iqnBase, target.Name)

	pool := client.ExtractPoolFromPath(datasetPath)
	volInfo := &VolumeInfo{
		ID:                volumeID,
		Name:              volumeID,
		CapacityBytes:     capacityBytes,
		DatasetPath:       datasetPath,
		PoolName:          pool,
		Protocol:          ProtocolISCSI,
		TargetIQN:         fullIQN,
		TargetPortal:      s.driver.ISCSIPortal(),
		LUN:               iscsiVolumeLUN,
		ISCSITargetID:     target.ID,
		ISCSIExtentID:     extent.ID,
		ISCSITargetGroups: []client.ISCSITargetGroup{group},
		VolumeContext:     s.iscsiVolumeContext(parameters, fullIQN, 0),
	}

	return volInfo, nil
}

// isZVOLProtocol reports whether the protocol is backed by a ZVOL (iSCSI or NVMe-oF).
func isZVOLProtocol(protocol string) bool {
	return protocol == ProtocolISCSI || protocol == ProtocolNVMeOF
}

// createNVMeOFTargetForClone builds the NVMe-oF chain for an already-cloned ZVOL
// (subsystem + namespace + port link, plus DH-CHAP host authorization when set).
// Mirrors createISCSITargetForClone; the dataset already exists (it was cloned).
func (s *ControllerServer) createNVMeOFTargetForClone(ctx context.Context, volumeID, datasetPath string, capacityBytes int64, parameters map[string]string) (*VolumeInfo, error) {
	portID, err := s.driver.NVMeOFPortID(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve NVMe-oF port: %w", err)
	}

	hostNQN := parameters[paramNVMeOFHostNQN]
	allowAnyHost := hostNQN == ""

	subsys, err := s.driver.Client().CreateNVMeSubsystem(ctx, makeNVMeSubsysName(volumeID), allowAnyHost)
	if err != nil {
		return nil, err
	}

	zvolPath := fmt.Sprintf("zvol/%s", datasetPath)
	ns, err := s.driver.Client().CreateNVMeNamespace(ctx, subsys.ID, client.NVMeDeviceTypeZVOL, zvolPath)
	if err != nil {
		s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
		return nil, err
	}

	portSubsys, err := s.driver.Client().CreateNVMePortSubsys(ctx, portID, subsys.ID)
	if err != nil {
		s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID)
		s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
		return nil, err
	}

	var hostID, hostSubsysID int
	if hostNQN != "" {
		hostID, err = s.ensureNVMeHost(ctx, parameters)
		if err != nil {
			s.driver.Client().DeleteNVMePortSubsys(ctx, portSubsys.ID)
			s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID)
			s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
			return nil, err
		}
		hs, err := s.driver.Client().CreateNVMeHostSubsys(ctx, hostID, subsys.ID)
		if err != nil {
			s.driver.Client().DeleteNVMePortSubsys(ctx, portSubsys.ID)
			s.driver.Client().DeleteNVMeNamespace(ctx, ns.ID)
			s.driver.Client().DeleteNVMeSubsystem(ctx, subsys.ID)
			return nil, err
		}
		hostSubsysID = hs.ID
	}

	pool := client.ExtractPoolFromPath(datasetPath)
	volInfo := &VolumeInfo{
		ID:                volumeID,
		Name:              volumeID,
		CapacityBytes:     capacityBytes,
		DatasetPath:       datasetPath,
		PoolName:          pool,
		Protocol:          ProtocolNVMeOF,
		NVMeSubNQN:        subsys.SubNQN,
		NVMeNamespaceUUID: ns.DeviceUUID,
		NVMeSubsysID:      subsys.ID,
		NVMeNamespaceID:   ns.ID,
		NVMePortID:        portID,
		NVMeHostID:        hostID,
		NVMeHostSubsysID:  hostSubsysID,
		VolumeContext:     parameters,
	}
	return volInfo, nil
}

// DeleteVolume deletes a volume and all its associated resources (NFS share or iSCSI target/extent).
func (s *ControllerServer) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (resp *csi.DeleteVolumeResponse, err error) {
	ctx, cancel := withTimeout(ctx, defaultOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("DeleteVolume called", "volumeId", req.VolumeId)

	if req.VolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	pool, name, err := s.driver.ParseVolumeID(req.VolumeId)
	if err != nil {
		// Invalid volume ID format means volume doesn't exist - return success (idempotent)
		s.driver.Log().V(LogLevelDebug).Info("Invalid volume ID format, treating as already deleted", "volumeId", req.VolumeId)
		return &csi.DeleteVolumeResponse{}, nil
	}

	datasetPath := fmt.Sprintf("%s/%s", pool, name)

	// Check if dataset exists - return success if already deleted (idempotent)
	existing, err := s.driver.Client().GetDataset(ctx, datasetPath)
	if err != nil {
		if client.IsNotFoundError(err) {
			s.driver.Log().V(LogLevelDebug).Info("Volume already deleted", "volumeId", req.VolumeId)
			// The CO deletes a volume whose claim went while CreateVolume was
			// still copying it; the copy is given up on.
			s.discardDetachedCopy(ctx, req.VolumeId, datasetPath)
			return &csi.DeleteVolumeResponse{}, nil
		}
	}
	// Deleted before and kept for what still needs it, with nothing left to tear
	// down. Its dataset goes now if nothing needs it any more.
	if err == nil && volumeDeleted(existing) {
		s.cloneSnapshotMu.Lock()
		s.reapDeletedVolume(ctx, datasetPath)
		s.cloneSnapshotMu.Unlock()
		return &csi.DeleteVolumeResponse{}, nil
	}

	// Get volume info for resource cleanup
	volInfo, _ := s.driver.GetVolumeInfo(req.VolumeId)

	protocol := protocolUnknown
	if volInfo != nil {
		protocol = volInfo.Protocol
	}
	defer func() { s.driver.metrics.RecordVolumeOperation(protocol, volumeOperationDelete, err) }()

	// Clean up protocol-specific resources (iSCSI target/extent/auth or NFS share)
	if volInfo != nil && volInfo.Protocol == ProtocolISCSI {
		deleteOpts := s.driver.GetISCSIDeleteOptionsFromParameters(volInfo.VolumeContext)

		targetDeleteOpts := &client.ISCSITargetDeleteOptions{
			Force:         deleteOpts.ForceDelete,
			DeleteExtents: deleteOpts.DeleteExtentsWithTarget,
		}
		extentDeleteOpts := &client.ISCSIExtentDeleteOptions{
			Force: deleteOpts.ForceDelete,
		}

		if volInfo.ISCSITargetID > 0 {
			if err := s.driver.Client().DeleteISCSITarget(ctx, volInfo.ISCSITargetID, targetDeleteOpts); err != nil {
				s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete iSCSI target", "targetId", volInfo.ISCSITargetID)
			}
		}
		if volInfo.ISCSIExtentID > 0 && !deleteOpts.DeleteExtentsWithTarget {
			if err := s.driver.Client().DeleteISCSIExtent(ctx, volInfo.ISCSIExtentID, extentDeleteOpts); err != nil {
				s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete iSCSI extent", "extentId", volInfo.ISCSIExtentID)
			}
		}
		// The auth and initiator groups go only once no other target uses them.
		s.releaseISCSIAccess(ctx, volInfo.ISCSITargetGroups)
	}

	// Clean up NVMe-oF resources (children-first; never delete the shared port).
	if volInfo != nil && volInfo.Protocol == ProtocolNVMeOF {
		s.deleteNVMeOFResources(ctx, volInfo)
	}

	// Always try to delete NFS share by path to ensure cleanup before dataset deletion
	// This handles cases where volInfo is nil or NFSShareID wasn't stored
	nfsPath := fmt.Sprintf("%s/%s", DefaultMountpoint, datasetPath)
	if share, err := s.driver.Client().GetNFSShareByPath(ctx, nfsPath); err == nil && share != nil {
		s.driver.Log().V(LogLevelDebug).Info("Deleting NFS share before dataset", "shareId", share.ID, "path", nfsPath)
		if err := s.driver.Client().DeleteNFSShare(ctx, share.ID); err != nil {
			s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete NFS share", "shareId", share.ID)
		} else {
			// Allow NFS server time to release client state before dataset deletion
			// Similar to csi-driver-nfs's timeout-based cleanup approach
			time.Sleep(nfsShareCleanupDelay)
		}
	}

	// Delete snapshot tasks
	s.deleteSnapshotTaskForDataset(ctx, datasetPath)

	if err = s.deleteOrKeepVolumeDataset(ctx, req.VolumeId, datasetPath); err != nil {
		return nil, err
	}

	s.driver.Log().V(LogLevelDebug).Info("Volume deleted successfully", "volumeId", req.VolumeId)
	return &csi.DeleteVolumeResponse{}, nil
}

// ControllerPublishVolume returns the connection info needed for node staging (portal, IQN, or NFS path).
func (s *ControllerServer) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	ctx, cancel := withTimeout(ctx, shortOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("ControllerPublishVolume called", "volumeId", req.VolumeId, "nodeId", req.NodeId)

	// Validate required parameters
	if req.VolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if req.NodeId == "" {
		return nil, status.Error(codes.InvalidArgument, "node ID is required")
	}
	if req.VolumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}

	// Validate node exists — only enforced when the node service is co-located
	// (e.g., sanity tests with mode=all). In production controller-only mode,
	// no nodes are registered so all node IDs are accepted.
	if !s.driver.IsNodeRegistered(req.NodeId) {
		return nil, status.Errorf(codes.NotFound, "node %s not found", req.NodeId)
	}

	// Parse volume ID to get dataset path
	pool, name, err := s.driver.ParseVolumeID(req.VolumeId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume not found: invalid volume ID format")
	}
	datasetPath := fmt.Sprintf("%s/%s", pool, name)

	// Check if volume exists by querying TrueNAS
	dataset, err := s.driver.Client().GetDataset(ctx, datasetPath)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume %s not found: %v", req.VolumeId, err)
	}

	// Validate volume capability
	isBlockVolume := req.VolumeCapability.GetBlock() != nil
	if !isBlockVolume && req.VolumeCapability.GetMount() == nil {
		return nil, status.Error(codes.InvalidArgument, "either block or mount volume capability is required")
	}

	publishContext := make(map[string]string)

	// Try to get volume info from TrueNAS for complete publish context
	volInfo, volInfoErr := s.driver.GetVolumeInfo(req.VolumeId)
	if volInfoErr != nil {
		s.driver.Log().Info("GetVolumeInfo failed", "volumeId", req.VolumeId, "error", volInfoErr)
	} else if volInfo != nil {
		s.driver.Log().Info("GetVolumeInfo returned", "volumeId", req.VolumeId, "protocol", volInfo.Protocol, "targetIQN", volInfo.TargetIQN, "nfsPath", volInfo.NFSPath)
	}

	// Check if we got valid volume info with complete iSCSI details
	// (reconstructVolumeFromTrueNAS may return volInfo with empty TargetIQN if extent lookup failed)
	hasValidISCSIInfo := volInfo != nil && volInfo.Protocol == ProtocolISCSI && volInfo.TargetIQN != ""
	hasValidNVMeInfo := volInfo != nil && volInfo.Protocol == ProtocolNVMeOF && volInfo.NVMeSubNQN != ""
	hasValidNFSInfo := volInfo != nil && volInfo.Protocol == ProtocolNFS && volInfo.NFSPath != ""

	if hasValidISCSIInfo {
		publishContext[PublishContextProtocol] = volInfo.Protocol
		publishContext[PublishContextTargetPortal] = volInfo.TargetPortal
		publishContext[PublishContextTargetIQN] = volInfo.TargetIQN
		publishContext[PublishContextLUN] = fmt.Sprintf("%d", volInfo.LUN)
	} else if hasValidNVMeInfo {
		publishContext[PublishContextProtocol] = ProtocolNVMeOF
		publishContext[PublishContextNVMeSubNQN] = volInfo.NVMeSubNQN
		publishContext[PublishContextNVMePortAddr] = s.driver.NVMeOFPortAddr()
		publishContext[PublishContextNVMePortSvcID] = fmt.Sprintf("%d", s.driver.NVMeOFPortSvcID())
		publishContext[PublishContextNVMeTransport] = defaultNVMeOFTransport
		publishContext[PublishContextNVMeNSUUID] = volInfo.NVMeNamespaceUUID
	} else if hasValidNFSInfo {
		publishContext[PublishContextProtocol] = volInfo.Protocol
		publishContext[PublishContextNFSServer] = volInfo.VolumeContext[PublishContextNFSServer]
		publishContext[PublishContextNFSPath] = volInfo.NFSPath
	} else {
		// Volume exists in TrueNAS but reconstruction returned incomplete info.
		// A ZVOL may back iSCSI or NVMe-oF; probe both before defaulting.
		if dataset.Type == datasetTypeVolume {
			zvolPath := fmt.Sprintf("zvol/%s", datasetPath)
			if extent, err := s.driver.Client().GetISCSIExtentByDisk(ctx, zvolPath); err == nil && extent != nil {
				publishContext[PublishContextProtocol] = ProtocolISCSI
				publishContext[PublishContextTargetPortal] = s.driver.ISCSIPortal()
				if targetExtent, err := s.driver.Client().GetISCSITargetExtentByExtent(ctx, extent.ID); err == nil {
					if target, err := s.driver.Client().GetISCSITargetByID(ctx, targetExtent.Target); err == nil {
						fullIQN := fmt.Sprintf("%s:%s", s.driver.ResolveISCSIIQNBase(ctx, nil), target.Name)
						publishContext[PublishContextTargetIQN] = fullIQN
						publishContext[PublishContextLUN] = fmt.Sprintf("%d", targetExtent.LunID)
						s.driver.Log().Info("Reconstructed iSCSI info from TrueNAS", "volumeId", req.VolumeId, "targetIQN", fullIQN, "lun", targetExtent.LunID)
					}
				}
			} else if ns, err := s.driver.Client().GetNVMeNamespaceByDevice(ctx, zvolPath); err == nil && ns != nil {
				publishContext[PublishContextProtocol] = ProtocolNVMeOF
				publishContext[PublishContextNVMePortAddr] = s.driver.NVMeOFPortAddr()
				publishContext[PublishContextNVMePortSvcID] = fmt.Sprintf("%d", s.driver.NVMeOFPortSvcID())
				publishContext[PublishContextNVMeTransport] = defaultNVMeOFTransport
				publishContext[PublishContextNVMeNSUUID] = ns.DeviceUUID
				if ns.Subsys != nil {
					publishContext[PublishContextNVMeSubNQN] = ns.Subsys.SubNQN
				}
				s.driver.Log().Info("Reconstructed NVMe-oF info from TrueNAS", "volumeId", req.VolumeId, "subNQN", publishContext[PublishContextNVMeSubNQN])
			} else {
				// No protocol resources found — default to iSCSI portal.
				publishContext[PublishContextProtocol] = ProtocolISCSI
				publishContext[PublishContextTargetPortal] = s.driver.ISCSIPortal()
				s.driver.Log().Info("No iSCSI/NVMe resources found for ZVOL", "volumeId", req.VolumeId, "zvolPath", zvolPath)
			}
		} else {
			// NFS filesystem - block volumes not supported
			if isBlockVolume {
				return nil, status.Error(codes.InvalidArgument, "block volume capability only supported for iSCSI")
			}
			publishContext[PublishContextProtocol] = ProtocolNFS
			mountpoint := dataset.Mountpoint
			if mountpoint == "" {
				mountpoint = filepath.Join(DefaultMountpoint, datasetPath)
			}
			publishContext[PublishContextNFSServer] = s.driver.NFSServer()
			publishContext[PublishContextNFSPath] = mountpoint
		}
	}

	s.driver.Log().Info("ControllerPublishVolume returning", "volumeId", req.VolumeId, "publishContext", publishContext)
	return &csi.ControllerPublishVolumeResponse{
		PublishContext: publishContext,
	}, nil
}

// ControllerUnpublishVolume is a no-op for this driver since cleanup happens at node level.
func (s *ControllerServer) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	s.driver.Log().V(LogLevelDebug).Info("ControllerUnpublishVolume called", "volumeId", req.VolumeId, "nodeId", req.NodeId)

	if req.VolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

// ValidateVolumeCapabilities checks if the requested capabilities are supported for a volume.
func (s *ControllerServer) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	s.driver.Log().V(LogLevelDebug).Info("ValidateVolumeCapabilities called", "volumeId", req.VolumeId)

	if req.VolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	if len(req.VolumeCapabilities) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}

	pool, name, err := s.driver.ParseVolumeID(req.VolumeId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume not found: invalid volume ID format")
	}

	datasetPath := fmt.Sprintf("%s/%s", pool, name)
	_, err = s.driver.Client().GetDataset(ctx, datasetPath)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume not found: %v", err)
	}

	// Validate the requested capabilities
	if err := s.validateVolumeCapabilities(req.VolumeCapabilities); err != nil {
		return &csi.ValidateVolumeCapabilitiesResponse{
			Message: err.Error(),
		}, nil
	}

	// All capabilities validated successfully
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeContext:      req.VolumeContext,
			VolumeCapabilities: req.VolumeCapabilities,
			Parameters:         req.Parameters,
		},
	}, nil
}

// ListVolumes returns all volumes in the default pool.
func (s *ControllerServer) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	ctx, cancel := withTimeout(ctx, shortOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("ListVolumes called", "startingToken", req.StartingToken, "maxEntries", req.MaxEntries)

	// Validate starting_token - we don't use pagination, so any non-empty token is invalid
	if req.StartingToken != "" {
		return nil, status.Error(codes.Aborted, "invalid starting_token")
	}

	// Query TrueNAS for all datasets in the default pool
	pool := s.driver.DefaultPool()
	datasets, err := s.driver.Client().ListDatasets(ctx, pool)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list volumes: %v", err)
	}

	entries := make([]*csi.ListVolumesResponse_Entry, 0, len(datasets))
	for _, dataset := range datasets {
		// Skip the pool itself
		if dataset.Name == pool {
			continue
		}

		// Only include direct children (single slash after pool name)
		if strings.Count(dataset.Name, "/") != 1 {
			continue
		}
		// Deleted, and kept only for its clones and VolumeSnapshots, or a copy
		// still being made for a detached volume.
		if volumeDeleted(&dataset) || strings.HasSuffix(dataset.Name, detachedCopySuffix) {
			continue
		}

		// Determine capacity based on dataset type
		var capacityBytes int64
		if dataset.Type == datasetTypeVolume {
			// iSCSI ZVOL - use volsize
			capacityBytes = dataset.Volsize
		} else {
			// NFS filesystem - use refquota
			capacityBytes = dataset.RefQuota
		}

		entry := &csi.ListVolumesResponse_Entry{
			Volume: &csi.Volume{
				VolumeId:      dataset.Name,
				CapacityBytes: capacityBytes,
			},
		}
		entries = append(entries, entry)
	}

	return &csi.ListVolumesResponse{
		Entries: entries,
	}, nil
}

// GetCapacity returns the available storage capacity for the pool.
func (s *ControllerServer) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	ctx, cancel := withTimeout(ctx, shortOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("GetCapacity called")

	pool := s.driver.DefaultPool()

	// Pool comes from the StorageClass parameter (storage is network-attached, so
	// there is no pool-based topology constraint).
	if req.Parameters != nil {
		if p, ok := req.Parameters["pool"]; ok {
			pool = p
		}
	}

	available, err := s.driver.Client().GetAvailableSpace(ctx, pool)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get capacity: %v", err)
	}

	return &csi.GetCapacityResponse{
		AvailableCapacity: available,
	}, nil
}

// ControllerGetCapabilities returns the capabilities of the controller service.
func (s *ControllerServer) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	s.driver.Log().V(LogLevelDebug).Info("ControllerGetCapabilities called")

	return &csi.ControllerGetCapabilitiesResponse{
		Capabilities: s.driver.ControllerCaps(),
	}, nil
}

// CreateSnapshot creates a ZFS snapshot of the source volume.
func (s *ControllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (resp *csi.CreateSnapshotResponse, err error) {
	ctx, cancel := withTimeout(ctx, defaultOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("CreateSnapshot called", "sourceVolumeId", req.SourceVolumeId, "name", req.Name)

	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot name is required")
	}

	if req.SourceVolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "source volume ID is required")
	}

	volInfo, err := s.driver.GetVolumeInfo(req.SourceVolumeId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume not found: %v", err)
	}

	defer func() { s.driver.metrics.RecordVolumeOperation(volInfo.Protocol, volumeOperationSnapshot, err) }()

	snapshotName := SanitizeVolumeName(req.Name)
	expectedSnapshotID := fmt.Sprintf("%s@%s", volInfo.DatasetPath, snapshotName)

	// A retry of a snapshot already cut on the source volume returns it.
	existingSnapshot, err := s.driver.Client().GetSnapshot(ctx, expectedSnapshotID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to look for snapshot %s: %v", expectedSnapshotID, err)
	}
	if existingSnapshot != nil {
		s.driver.Log().V(LogLevelDebug).Info("Snapshot already exists on source volume", "snapshotId", existingSnapshot.ID)
		return &csi.CreateSnapshotResponse{
			Snapshot: &csi.Snapshot{
				SnapshotId:     existingSnapshot.ID,
				SourceVolumeId: req.SourceVolumeId,
				CreationTime:   timestamppb.Now(),
				ReadyToUse:     true,
				SizeBytes:      volInfo.CapacityBytes,
			},
		}, nil
	}

	// CSI requires snapshot names to be unique across volumes.
	ids, err := s.driver.Client().FindSnapshotIDsByName(ctx, snapshotName)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to look for snapshots named %s: %v", snapshotName, err)
	}
	for _, id := range ids {
		// The source volume's own snapshot of that name is pending destruction,
		// since the lookup above did not return it; creating it again fails below.
		if id == expectedSnapshotID {
			continue
		}
		s.driver.Log().V(LogLevelDebug).Info("Snapshot name already exists on different volume",
			"requestedName", snapshotName,
			"existingSnapshotId", id,
			"requestedSourceVolume", req.SourceVolumeId)
		return nil, status.Errorf(codes.AlreadyExists,
			"snapshot name %s already exists on a different source volume (existing: %s)", req.Name, id)
	}

	// Create the new snapshot
	snapshot, err := s.driver.Client().CreateSnapshot(ctx, volInfo.DatasetPath, snapshotName, false)
	if err != nil {
		if strings.Contains(err.Error(), "already exists") {
			// Snapshot with this name exists but on a different volume
			return nil, status.Errorf(codes.AlreadyExists,
				"snapshot name %s already exists on a different source volume", req.Name)
		}
		return nil, status.Errorf(codes.Internal, "failed to create snapshot: %v", err)
	}

	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     snapshot.ID,
			SourceVolumeId: req.SourceVolumeId,
			CreationTime:   timestamppb.Now(),
			ReadyToUse:     true,
			SizeBytes:      volInfo.CapacityBytes,
		},
	}, nil
}

// DeleteSnapshot deletes a ZFS snapshot.
func (s *ControllerServer) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	ctx, cancel := withTimeout(ctx, shortOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("DeleteSnapshot called", "snapshotId", req.SnapshotId)

	if req.SnapshotId == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot ID is required")
	}

	// Validate snapshot ID format (should contain @)
	if !strings.Contains(req.SnapshotId, "@") {
		// Invalid format - treat as already deleted (idempotent)
		s.driver.Log().V(LogLevelDebug).Info("Invalid snapshot ID format, treating as already deleted", "snapshotId", req.SnapshotId)
		return &csi.DeleteSnapshotResponse{}, nil
	}

	// A volume restored from the snapshot may still depend on it. The delete is
	// deferred, so ZFS destroys the snapshot once that volume is gone.
	err := s.driver.Client().DeleteSnapshot(ctx, req.SnapshotId)
	if err != nil && !client.IsNotFoundError(err) {
		// Reported rather than swallowed: the snapshot still exists, and the
		// snapshotter retries a failed delete.
		return nil, status.Errorf(codes.Internal, "failed to delete snapshot %s: %v", req.SnapshotId, err)
	}

	// The snapshot's volume may have been deleted and kept only for it.
	dataset, _, _ := strings.Cut(req.SnapshotId, "@")
	s.cloneSnapshotMu.Lock()
	s.reapDeletedVolume(ctx, dataset)
	s.cloneSnapshotMu.Unlock()

	return &csi.DeleteSnapshotResponse{}, nil
}

// ListSnapshots returns snapshots, optionally filtered by source volume or snapshot ID.
func (s *ControllerServer) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	ctx, cancel := withTimeout(ctx, shortOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("ListSnapshots called", "sourceVolumeId", req.SourceVolumeId, "snapshotId", req.SnapshotId,
		"maxEntries", req.MaxEntries, "startingToken", req.StartingToken)

	entries := []*csi.ListSnapshotsResponse_Entry{}

	// Parse starting token for pagination (format: "offset")
	startOffset := 0
	if req.StartingToken != "" {
		var err error
		startOffset, err = strconv.Atoi(req.StartingToken)
		if err != nil || startOffset < 0 {
			return nil, status.Error(codes.Aborted, "invalid starting_token")
		}
	}

	// If snapshot ID is specified, look up that specific snapshot
	if req.SnapshotId != "" {
		// Snapshot ID format: dataset@snapshotname (e.g., tank/pvc-123@snap-456)
		datasetPath, _, found := strings.Cut(req.SnapshotId, "@")
		if found {
			snap, err := s.driver.Client().GetSnapshot(ctx, req.SnapshotId)
			if err != nil {
				s.driver.Log().V(LogLevelDebug).Info("Failed to look up snapshot", "snapshotId", req.SnapshotId, "error", err)
				return &csi.ListSnapshotsResponse{Entries: entries}, nil
			}
			if snap != nil {
				entries = append(entries, &csi.ListSnapshotsResponse_Entry{
					Snapshot: &csi.Snapshot{
						SnapshotId:     snap.ID,
						SourceVolumeId: datasetPath,
						CreationTime:   timestamppb.Now(),
						ReadyToUse:     true,
					},
				})
			}
		}
		return &csi.ListSnapshotsResponse{Entries: entries}, nil
	}

	// If source volume ID is specified, list all snapshots for that volume
	if req.SourceVolumeId != "" {
		// Try cache first, then parse volume ID directly
		var datasetPath string
		volInfo, err := s.driver.GetVolumeInfo(req.SourceVolumeId)
		if err == nil {
			datasetPath = volInfo.DatasetPath
		} else {
			// Volume not in cache - parse volume ID directly
			pool, name, parseErr := s.driver.ParseVolumeID(req.SourceVolumeId)
			if parseErr != nil {
				// Invalid volume ID format - return empty (volume doesn't exist)
				return &csi.ListSnapshotsResponse{Entries: entries}, nil
			}
			datasetPath = fmt.Sprintf("%s/%s", pool, name)
		}

		snapshots, err := s.driver.Client().ListSnapshots(ctx, datasetPath)
		if err != nil {
			// Return empty list if dataset doesn't exist
			s.driver.Log().V(LogLevelDebug).Info("Failed to list snapshots for volume", "volumeId", req.SourceVolumeId, "error", err)
			return &csi.ListSnapshotsResponse{Entries: entries}, nil
		}

		// Apply pagination
		totalSnapshots := len(snapshots)
		if startOffset > totalSnapshots {
			return nil, status.Error(codes.Aborted, "invalid starting_token: offset exceeds total snapshots")
		}

		paginatedSnapshots := snapshots[startOffset:]
		maxEntries := int(req.MaxEntries)
		var nextToken string
		if maxEntries > 0 && len(paginatedSnapshots) > maxEntries {
			paginatedSnapshots = paginatedSnapshots[:maxEntries]
			nextToken = strconv.Itoa(startOffset + maxEntries)
		}

		for _, snap := range paginatedSnapshots {
			entry := &csi.ListSnapshotsResponse_Entry{
				Snapshot: &csi.Snapshot{
					SnapshotId:     snap.ID,
					SourceVolumeId: req.SourceVolumeId,
					CreationTime:   timestamppb.Now(),
					ReadyToUse:     true,
				},
			}
			entries = append(entries, entry)
		}
		return &csi.ListSnapshotsResponse{Entries: entries, NextToken: nextToken}, nil
	}

	// Neither snapshot ID nor source volume ID specified - list all snapshots
	s.driver.Log().V(LogLevelDebug).Info("Listing all snapshots")
	allSnapshots, err := s.driver.Client().ListAllSnapshots(ctx)
	if err != nil {
		s.driver.Log().V(LogLevelDebug).Info("Failed to list all snapshots", "error", err)
		return &csi.ListSnapshotsResponse{Entries: entries}, nil
	}

	// Apply pagination
	totalSnapshots := len(allSnapshots)

	// Validate starting offset
	if startOffset > totalSnapshots {
		return nil, status.Error(codes.Aborted, "invalid starting_token: offset exceeds total snapshots")
	}

	// Slice from offset
	paginatedSnapshots := allSnapshots[startOffset:]

	// Apply max_entries limit
	maxEntries := int(req.MaxEntries)
	var nextToken string
	if maxEntries > 0 && len(paginatedSnapshots) > maxEntries {
		paginatedSnapshots = paginatedSnapshots[:maxEntries]
		nextToken = strconv.Itoa(startOffset + maxEntries)
	}

	for _, snap := range paginatedSnapshots {
		// Use the dataset as the source volume ID
		sourceVolumeID := snap.Dataset
		entry := &csi.ListSnapshotsResponse_Entry{
			Snapshot: &csi.Snapshot{
				SnapshotId:     snap.ID,
				SourceVolumeId: sourceVolumeID,
				CreationTime:   timestamppb.Now(),
				ReadyToUse:     true,
			},
		}
		entries = append(entries, entry)
	}

	return &csi.ListSnapshotsResponse{
		Entries:   entries,
		NextToken: nextToken,
	}, nil
}

// ControllerExpandVolume expands the ZFS dataset or ZVOL capacity.
func (s *ControllerServer) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (resp *csi.ControllerExpandVolumeResponse, err error) {
	ctx, cancel := withTimeout(ctx, defaultOperationTimeout)
	defer cancel()

	s.driver.Log().V(LogLevelDebug).Info("ControllerExpandVolume called", "volumeId", req.VolumeId)

	if req.VolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	if req.CapacityRange == nil || req.CapacityRange.RequiredBytes == 0 {
		return nil, status.Error(codes.InvalidArgument, "capacity range is required")
	}

	volInfo, err := s.driver.GetVolumeInfo(req.VolumeId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume not found: %v", err)
	}

	defer func() { s.driver.metrics.RecordVolumeOperation(volInfo.Protocol, volumeOperationExpand, err) }()

	newSize := req.CapacityRange.RequiredBytes
	if newSize > 0 && newSize < minVolumeSize {
		newSize = minVolumeSize
	}
	if newSize <= volInfo.CapacityBytes {
		return &csi.ControllerExpandVolumeResponse{
			CapacityBytes:         volInfo.CapacityBytes,
			NodeExpansionRequired: false,
		}, nil
	}

	// iSCSI and NVMe-oF are both ZVOL-backed: grow volsize (and refreservation for
	// thick zvols). NFS is a filesystem dataset: grow refquota.
	isZVOL := volInfo.Protocol == ProtocolISCSI || volInfo.Protocol == ProtocolNVMeOF

	updates := &client.DatasetUpdateOptions{}
	if isZVOL {
		updates.Volsize = &newSize

		dataset, err := s.driver.Client().GetDataset(ctx, volInfo.DatasetPath)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to query dataset for sparse detection: %v", err)
		}
		// Sparse (thin) zvols have refreservation == 0; only update reservation for thick zvols
		if dataset.RefReservation > 0 {
			updates.RefReservation = &newSize
		}
	} else {
		updates.RefQuota = &newSize
	}

	err = s.driver.Client().UpdateDataset(ctx, volInfo.DatasetPath, updates)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to expand volume: %v", err)
	}

	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         newSize,
		NodeExpansionRequired: isZVOL,
	}, nil
}

// ControllerGetVolume returns volume information including health status.
func (s *ControllerServer) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (*csi.ControllerGetVolumeResponse, error) {
	s.driver.Log().V(LogLevelDebug).Info("ControllerGetVolume called", "volumeId", req.VolumeId)

	if req.VolumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	volInfo, err := s.driver.GetVolumeInfo(req.VolumeId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "volume not found: %v", err)
	}

	dataset, err := s.driver.Client().GetDataset(ctx, volInfo.DatasetPath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get volume info: %v", err)
	}
	if volumeDeleted(dataset) {
		return nil, status.Errorf(codes.NotFound, "volume %s was deleted", req.VolumeId)
	}

	abnormal := false
	message := "Volume is healthy"

	if dataset.Used > dataset.Available {
		abnormal = true
		message = "Volume is running out of space"
	}

	return &csi.ControllerGetVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volInfo.ID,
			CapacityBytes: volInfo.CapacityBytes,
			VolumeContext: volInfo.VolumeContext,
		},
		Status: &csi.ControllerGetVolumeResponse_VolumeStatus{
			VolumeCondition: &csi.VolumeCondition{
				Abnormal: abnormal,
				Message:  message,
			},
		},
	}, nil
}

// parseEncryptionOptions extracts encryption configuration from StorageClass parameters.
// Parameters:
//   - encryption: "true" to enable encryption
//   - encryption.algorithm: AES-256-GCM (default), AES-128-CCM, AES-192-CCM, AES-256-CCM, AES-128-GCM, AES-192-GCM
//   - encryption.passphrase: Passphrase for encryption (min 8 chars)
//   - encryption.key: Hex-encoded key (64 chars) - alternative to passphrase
//   - encryption.generateKey: "true" to auto-generate key
//   - encryption.pbkdf2iters: PBKDF2 iterations (default 350000, min 100000)
//
// Returns nil if encryption is not enabled.
func parseEncryptionOptions(parameters map[string]string) *client.EncryptionOptions {
	enabled, ok := parameters[paramEncryption]
	if !ok || !strings.EqualFold(enabled, "true") {
		return nil
	}

	opts := &client.EncryptionOptions{
		Algorithm: defaultEncryptionAlgorithm,
	}

	// Algorithm
	if val, ok := parameters[paramEncryptionAlgorithm]; ok && val != "" {
		opts.Algorithm = strings.ToUpper(val)
	}

	// Passphrase
	if val, ok := parameters[paramEncryptionPassphrase]; ok && val != "" {
		opts.Passphrase = &val
	}

	// Key (hex-encoded, 64 chars)
	if val, ok := parameters[paramEncryptionKey]; ok && val != "" {
		opts.Key = &val
	}

	// Generate key automatically
	if val, ok := parameters[paramEncryptionGenerateKey]; ok && strings.EqualFold(val, "true") {
		opts.GenerateKey = true
	}

	// PBKDF2 iterations
	if val, ok := parameters[paramEncryptionPBKDF2Iters]; ok {
		if iters, err := strconv.Atoi(val); err == nil && iters >= 100000 {
			opts.Pbkdf2iters = iters
		}
	}

	// If no key source is specified, default to generating a key
	if opts.Passphrase == nil && opts.Key == nil && !opts.GenerateKey {
		opts.GenerateKey = true
	}

	return opts
}

// createSnapshotTaskFromParameters creates a periodic snapshot task based on StorageClass parameters.
// Parameters:
//   - snapshot.schedule: Cron schedule (e.g., "0 */6 * * *" for every 6 hours)
//   - snapshot.naming: Naming schema using strftime format (default: "auto-%Y-%m-%d_%H-%M")
//   - snapshot.retention: Number of retention units (default: 2)
//   - snapshot.retentionUnit: Retention unit - HOUR, DAY, WEEK, MONTH, YEAR (default: WEEK)
//   - snapshot.recursive: Whether to snapshot child datasets (default: false)
//
// Returns nil if no snapshot.schedule is specified.
func (s *ControllerServer) createSnapshotTaskFromParameters(ctx context.Context, datasetPath string, parameters map[string]string) (*client.SnapshotTask, error) {
	schedule, ok := parameters[paramSnapshotSchedule]
	if !ok || schedule == "" {
		return nil, nil // No snapshot schedule configured
	}

	// Parse cron schedule (minute hour dom month dow)
	parts := strings.Fields(schedule)
	if len(parts) < cronFieldCount {
		return nil, fmt.Errorf("invalid snapshot schedule format: expected 'minute hour dom month dow'")
	}

	taskSchedule := &client.SnapshotTaskSchedule{
		Minute: parts[0],
		Hour:   parts[1],
		Dom:    parts[2],
		Month:  parts[3],
		Dow:    parts[4],
		Begin:  "00:00",
		End:    "23:59",
	}

	// Naming schema
	namingSchema := defaultSnapshotNamingSchema
	if val, ok := parameters[paramSnapshotNaming]; ok && val != "" {
		namingSchema = val
	}

	// Retention value
	retentionValue := defaultSnapshotRetention
	if val, ok := parameters[paramSnapshotRetention]; ok {
		if parsed, err := strconv.Atoi(val); err == nil && parsed > 0 {
			retentionValue = parsed
		}
	}

	// Retention unit
	retentionUnit := defaultSnapshotRetentionUnit
	if val, ok := parameters[paramSnapshotRetentionUnit]; ok {
		unit := strings.ToUpper(val)
		switch unit {
		case "HOUR", "DAY", "WEEK", "MONTH", "YEAR":
			retentionUnit = unit
		}
	}

	// Recursive (default: false)
	recursive := false
	if val, ok := parameters[paramSnapshotRecursive]; ok {
		recursive = strings.EqualFold(val, "true")
	}

	opts := &client.SnapshotTaskCreateOptions{
		Dataset:       datasetPath,
		Recursive:     recursive,
		LifetimeValue: retentionValue,
		LifetimeUnit:  retentionUnit,
		Enabled:       true,
		NamingSchema:  namingSchema,
		AllowEmpty:    true,
		Schedule:      taskSchedule,
	}

	task, err := s.driver.Client().CreateSnapshotTask(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot task: %w", err)
	}

	s.driver.Log().V(LogLevelDebug).Info("Created snapshot task for volume", "dataset", datasetPath, "taskId", task.ID, "schedule", schedule)
	return task, nil
}

// deleteSnapshotTaskForDataset deletes any snapshot tasks associated with a dataset.
func (s *ControllerServer) deleteSnapshotTaskForDataset(ctx context.Context, datasetPath string) {
	task, err := s.driver.Client().GetSnapshotTaskByDataset(ctx, datasetPath)
	if err != nil {
		// Task not found or error - nothing to delete
		return
	}

	if err := s.driver.Client().DeleteSnapshotTask(ctx, task.ID, nil); err != nil {
		s.driver.Log().V(LogLevelDebug).Error(err, "Failed to delete snapshot task", "taskId", task.ID, "dataset", datasetPath)
	} else {
		s.driver.Log().V(LogLevelDebug).Info("Deleted snapshot task for volume", "taskId", task.ID, "dataset", datasetPath)
	}
}

// ControllerModifyVolume is a no-op since volume modification is not currently supported.
func (s *ControllerServer) ControllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
	s.driver.Log().V(LogLevelDebug).Info("ControllerModifyVolume called", "volumeId", req.VolumeId)
	return &csi.ControllerModifyVolumeResponse{}, nil
}
