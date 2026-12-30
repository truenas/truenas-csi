package driver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"github.com/truenas/truenas-csi/pkg/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/mount-utils"
)

// DRIVER_VERSION is set at build time via ldflags.
var DRIVER_VERSION = "dev"

// certificateVerificationHint follows a failed TLS verification of the TrueNAS
// certificate, naming the setting for each way the driver is deployed.
const certificateVerificationHint = "The driver does not trust the TrueNAS TLS certificate. Either trust the CA " +
	"that issued it (TRUENAS_CA_BUNDLE, trustedCA on the TrueNASCSI resource, or truenas.caBundle in the Helm " +
	"chart) and make sure the certificate is issued for the host in the TrueNAS URL, or, for the self-signed " +
	"certificate TrueNAS ships with, turn verification off (TRUENAS_INSECURE_SKIP_VERIFY, insecureSkipTLS, or " +
	"truenas.insecureSkipTLS)."

// usernameRequiredHint follows a login refused for want of the API key's username,
// naming the setting for each way the driver is deployed.
const usernameRequiredHint = "This TrueNAS version logs in API keys only together with the username that owns " +
	"the key. Set it as the username key of the credentials Secret (the Secret the TrueNASCSI resource names, or " +
	"truenas.apiUser in the Helm chart), or as TRUENAS_API_USER."

const (
	DRIVER_NAME = "csi.truenas.io"

	DEFAULT_IQN_BASE = "iqn.2000-01.io.truenas"

	// Protocol identifiers
	ProtocolISCSI  = "iscsi"
	ProtocolNFS    = "nfs"
	ProtocolNVMeOF = "nvmeof"

	// Compression defaults
	CompressionLZ4 = "LZ4"

	// Mount defaults
	DefaultMountpoint = "/mnt"

	// File permissions
	DefaultDirPermission = 0o755

	// Timeouts
	GracefulShutdownTimeout = 30 * time.Second

	// applianceCheckTimeout bounds the checks the controller makes of the appliance
	// once connected.
	applianceCheckTimeout = 30 * time.Second

	// controllerMethodPrefix starts the full gRPC name of every Controller call;
	// ControllerGetCapabilities is the one that needs no TrueNAS.
	controllerMethodPrefix          = "/csi.v1.Controller/"
	controllerGetCapabilitiesMethod = controllerMethodPrefix + "ControllerGetCapabilities"

	// Logging verbosity levels (for klog.V())
	// V(0) - Always logged (critical errors, startup/shutdown)
	// V(2) - General operational info (volume created, deleted)
	// V(4) - Detailed diagnostics (API calls, parameters)
	// V(5) - Trace level (full request/response payloads)
	LogLevelInfo  = 2
	LogLevelDebug = 4
	LogLevelTrace = 5

	// Volume defaults
	DefaultFSType         = "ext4"
	DefaultVolBlockSize   = "16K"
	DefaultISCSIBlockSize = 512
	DefaultLUN            = 0

	// IQN validation
	iqnMinParts       = 3   // iqn.YYYY-MM.domain
	iqnDateFieldLen   = 7   // YYYY-MM
	iqnDateSeparator  = 4   // position of '-' in YYYY-MM
	volumeIDSeparator = "/" // separator in volume IDs (pool/name)

	// Publish context keys (used in ControllerPublishVolume -> NodeStageVolume)
	PublishContextProtocol     = "protocol"
	PublishContextTargetIQN    = "targetIQN"
	PublishContextTargetPortal = "targetPortal"
	PublishContextLUN          = "lun"
	PublishContextNFSServer    = "nfsServer"
	PublishContextNFSPath      = "nfsPath"
	PublishContextCHAPUser     = "chapUser"
	PublishContextCHAPSecret   = "chapSecret"

	// NVMe-oF publish context keys. DH-CHAP credentials are NOT carried here;
	// they ride the volume context (StorageClass parameters), like iSCSI CHAP.
	PublishContextNVMeSubNQN    = "nvmeSubNQN"
	PublishContextNVMePortAddr  = "nvmePortAddr"
	PublishContextNVMePortSvcID = "nvmePortSvcID"
	PublishContextNVMeTransport = "nvmeTransport"
	PublishContextNVMeNSUUID    = "nvmeNamespaceUUID"
)

// VolumeInfo holds metadata about a provisioned volume
type VolumeInfo struct {
	ID            string
	Name          string
	CapacityBytes int64
	VolumeContext map[string]string
	ContentSource *csi.VolumeContentSource

	DatasetPath string
	PoolName    string
	Protocol    string // "nfs", "iscsi", or "nvmeof"

	NFSPath    string
	NFSShareID int

	TargetIQN     string
	TargetPortal  string
	LUN           int
	ISCSITargetID int
	ISCSIExtentID int
	// ISCSITargetGroups is the target's access control: the auth group tag and
	// initiator group each portal group references.
	ISCSITargetGroups []client.ISCSITargetGroup

	// NVMe-oF resource IDs and identifiers
	NVMeSubNQN        string // generated subsystem NQN (read back from TrueNAS)
	NVMeNamespaceUUID string // server-generated namespace UUID (for by-id node discovery)
	NVMeSubsysID      int
	NVMeNamespaceID   int
	NVMePortID        int
	NVMeHostID        int // shared per hostNQN; 0 when no DH-CHAP
	NVMeHostSubsysID  int
}

// ISCSIDeleteOptions holds parsed delete options from StorageClass parameters.
type ISCSIDeleteOptions struct {
	ForceDelete             bool
	DeleteExtentsWithTarget bool
}

// StageRequest contains all information needed to stage a volume
type StageRequest struct {
	VolumeID         string
	StagingPath      string
	FSType           string
	MountFlags       []string
	VolumeCapability *csi.VolumeCapability
	PublishContext   map[string]string
	VolumeContext    map[string]string
	IsBlockVolume    bool // true for raw block volumes (no filesystem)
}

// UnstageRequest contains all information needed to unstage a volume
type UnstageRequest struct {
	VolumeID    string
	StagingPath string
}

// PublishRequest contains all information needed to publish a volume
type PublishRequest struct {
	VolumeID         string
	StagingPath      string
	TargetPath       string
	FSType           string
	MountFlags       []string
	ReadOnly         bool
	VolumeCapability *csi.VolumeCapability
	PublishContext   map[string]string
	VolumeContext    map[string]string
	IsBlockVolume    bool // true for raw block volumes
}

// UnpublishRequest contains all information needed to unpublish a volume
type UnpublishRequest struct {
	VolumeID   string
	TargetPath string
}

// ExpandRequest contains all information needed to expand a volume
type ExpandRequest struct {
	VolumeID      string
	VolumePath    string
	CapacityBytes int64
	IsBlockVolume bool // true for raw block volumes (no filesystem to grow)
}

// StageResult contains the result of staging a volume
type StageResult struct {
	DevicePath string
}

// ExpandResult contains the result of expanding a volume
type ExpandResult struct {
	CapacityBytes int64
}

// ProtocolHandler defines the interface for protocol-specific volume operations
type ProtocolHandler interface {
	// Protocol returns the protocol name (e.g., "iscsi", "nfs")
	Protocol() string

	// Stage prepares a volume for use on the node (e.g., iSCSI login, device formatting)
	Stage(ctx context.Context, req *StageRequest) (*StageResult, error)

	// Unstage cleans up a staged volume (e.g., iSCSI logout)
	Unstage(ctx context.Context, req *UnstageRequest) error

	// Publish mounts a volume to the target path
	Publish(ctx context.Context, req *PublishRequest) error

	// Unpublish unmounts a volume from the target path
	Unpublish(ctx context.Context, req *UnpublishRequest) error

	// Expand grows the volume's filesystem to use newly allocated space
	Expand(ctx context.Context, req *ExpandRequest) (*ExpandResult, error)
}

type Driver struct {
	name     string
	version  string
	nodeID   string
	endpoint string

	log    logr.Logger
	client *client.Client

	defaultPool  string
	nfsServer    string
	iscsiPortal  string
	iscsiIQNBase string

	// NVMe-oF portal (host:port for the NVMe/TCP listener).
	nvmeofPortal string

	// applianceMu guards the appliance settings resolved from TrueNAS on first use,
	// which concurrent calls may race to resolve: the iSCSI portal ID, the shared
	// NVMe-oF port ID (which resolving may create), and the iSCSI global basename.
	// TrueNAS advertises every target as <basename>:<target-name>, so the basename
	// is authoritative over iscsiIQNBase (which is only a fallback).
	applianceMu   sync.Mutex
	iscsiPortalID int
	nvmeofPortID  int
	iscsiBasename string

	identityServer   csi.IdentityServer
	controllerServer csi.ControllerServer
	nodeServer       csi.NodeServer

	server *grpc.Server

	// metrics is always collected; metricsAddr decides whether it is also served
	// over HTTP. Empty means no listener is opened.
	metrics     *Metrics
	metricsAddr string

	controllerCaps []*csi.ControllerServiceCapability
	nodeCaps       []*csi.NodeServiceCapability
	pluginCaps     []*csi.PluginCapability
	volumeCaps     []*csi.VolumeCapability_AccessMode

	// registeredNodes tracks nodes that have called NodeGetInfo.
	// Used by ControllerPublishVolume to validate node IDs when both
	// controller and node services run in the same process (e.g., sanity tests).
	// In production controller-only mode, this stays empty and validation is skipped,
	// allowing any node to mount volumes (fixes multi-node NFS scheduling).
	registeredNodes sync.Map
}

// DriverMode represents the operating mode of the CSI driver
type DriverMode string

const (
	// DriverModeController runs only the controller service (provisioning, attach/detach)
	DriverModeController DriverMode = "controller"
	// DriverModeNode runs only the node service (stage/unstage, mount/unmount)
	DriverModeNode DriverMode = "node"
	// DriverModeAll runs both controller and node services (default, for testing)
	DriverModeAll DriverMode = "all"
)

type DriverConfig struct {
	DriverName    string
	DriverVersion string
	NodeID        string
	Endpoint      string

	// Mode determines which services to run: "controller", "node", or "all"
	Mode DriverMode

	TrueNASURL    string
	TrueNASAPIKey string
	// TrueNASUsername is the TrueNAS user the API key belongs to. TrueNAS 28
	// requires it, and with it the client logs in with SCRAM where TrueNAS
	// supports it.
	TrueNASUsername string
	TrueNASInsecure bool
	// TrueNASCABundle is a PEM file of CA certificates to trust for the TrueNAS
	// API in addition to the system's, for a certificate from a private CA.
	TrueNASCABundle string

	DefaultPool  string
	NFSServer    string
	ISCSIPortal  string
	ISCSIIQNBase string
	NVMeOFPortal string

	// MetricsAddr is the listen address for the Prometheus endpoint (for example
	// ":8080"). Empty leaves the endpoint disabled.
	MetricsAddr string

	// Logger is the structured logger for the driver and client.
	// If not set, logging for the client will be disabled.
	Logger logr.Logger
}

// NewDriver creates a new TrueNAS CSI driver with the given configuration.
// It validates the configuration, establishes a connection to TrueNAS,
// and initializes the controller and node services.
func NewDriver(config *DriverConfig) (*Driver, error) {
	if config.DriverName == "" {
		config.DriverName = DRIVER_NAME
	}

	config.DriverVersion = DRIVER_VERSION

	// Initialize logger (use discard if not provided)
	log := config.Logger
	if log.GetSink() == nil {
		log = logr.Discard()
	}

	if config.NodeID == "" {
		return nil, fmt.Errorf("node ID is required")
	}
	if config.Endpoint == "" {
		return nil, fmt.Errorf("endpoint is required")
	}
	if config.TrueNASURL == "" {
		return nil, fmt.Errorf("TrueNAS URL is required")
	}
	if config.TrueNASAPIKey == "" {
		return nil, fmt.Errorf("TrueNAS API key is required")
	}
	if config.DefaultPool == "" {
		return nil, fmt.Errorf("default pool is required")
	}

	if config.ISCSIIQNBase == "" {
		config.ISCSIIQNBase = DEFAULT_IQN_BASE
	}

	if err := validateIQNFormat(config.ISCSIIQNBase); err != nil {
		return nil, fmt.Errorf("invalid iSCSI IQN base format: %w", err)
	}

	// Derive NFS server from TrueNAS URL if not explicitly set
	if config.NFSServer == "" {
		if parsedURL, err := url.Parse(config.TrueNASURL); err == nil {
			host := parsedURL.Hostname()
			if host != "" {
				config.NFSServer = host
				log.V(LogLevelInfo).Info("Derived NFS server from TrueNAS URL", "nfsServer", host)
			}
		}
	}

	// Derive the iSCSI and NVMe-oF portals from the TrueNAS URL if not set
	if config.ISCSIPortal == "" {
		if config.ISCSIPortal = portalFromURL(config.TrueNASURL, iscsiDefaultPort); config.ISCSIPortal != "" {
			log.V(LogLevelInfo).Info("Derived iSCSI portal from TrueNAS URL", "iscsiPortal", config.ISCSIPortal)
		}
	}
	if config.NVMeOFPortal == "" {
		if config.NVMeOFPortal = portalFromURL(config.TrueNASURL, strconv.Itoa(client.NVMeDefaultPort)); config.NVMeOFPortal != "" {
			log.V(LogLevelInfo).Info("Derived NVMe-oF portal from TrueNAS URL", "nvmeofPortal", config.NVMeOFPortal)
		}
	}

	// Default to "all" mode if not specified
	mode := config.Mode
	if mode == "" {
		mode = DriverModeAll
	}

	log.V(LogLevelInfo).Info("Initializing driver", "mode", mode)

	d := &Driver{
		name:         config.DriverName,
		version:      config.DriverVersion,
		nodeID:       config.NodeID,
		endpoint:     config.Endpoint,
		log:          log,
		defaultPool:  config.DefaultPool,
		nfsServer:    config.NFSServer,
		iscsiPortal:  config.ISCSIPortal,
		iscsiIQNBase: config.ISCSIIQNBase,
		nvmeofPortal: config.NVMeOFPortal,
		metrics:      NewMetrics(),
		metricsAddr:  config.MetricsAddr,
	}

	// Node plugins never call the TrueNAS API: staging, publishing and undoing them
	// work on the node alone. Without a connection of their own they start and serve
	// whether or not TrueNAS is reachable, which a node needs during an outage to
	// unstage the volumes of pods that are gone.
	if mode == DriverModeController || mode == DriverModeAll {
		if err := d.connect(config); err != nil {
			return nil, err
		}
	}

	d.initializeCapabilities()

	// Identity server is always created
	d.identityServer = NewIdentityServer(d)

	// Create controller server only in controller or all mode
	if mode == DriverModeController || mode == DriverModeAll {
		log.V(LogLevelInfo).Info("Creating controller server")
		d.controllerServer = NewControllerServer(d)
	}

	// Create node server only in node or all mode
	if mode == DriverModeNode || mode == DriverModeAll {
		log.V(LogLevelInfo).Info("Creating node server")
		mounter := mount.New("")
		nodeServer, err := NewNodeServer(&NodeServerConfig{
			Driver:  d,
			Mounter: mounter,
		})
		if err != nil {
			if d.client != nil {
				d.client.Close()
			}
			return nil, fmt.Errorf("failed to create node server: %w", err)
		}
		d.nodeServer = nodeServer
		d.RegisterNode(config.NodeID)
	}

	return d, nil
}

var (
	// initialConnectWait bounds the controller's first attempt to connect to
	// TrueNAS before it starts serving; overridable in tests.
	initialConnectWait = 10 * time.Second

	// disconnectedCallWait is how long a controller call that needs TrueNAS waits
	// for a lost connection to come back before failing as Unavailable;
	// overridable in tests.
	disconnectedCallWait = 5 * time.Second
)

// connect creates the TrueNAS client and makes a first attempt to connect, bounded
// by initialConnectWait. Errors that no retry fixes (a certificate that fails
// verification, a refused API key, a missing username, an API this driver does
// not know, a missing default pool) stop the driver with a hint. An unreachable
// TrueNAS does not: the driver starts and serves, calls that need TrueNAS fail
// with Unavailable, and the client keeps connecting in the background.
func (d *Driver) connect(config *DriverConfig) error {
	tlsConfig, err := client.NewTLSConfig(config.TrueNASInsecure, config.TrueNASCABundle)
	if err != nil {
		return fmt.Errorf("invalid TrueNAS CA bundle: %w", err)
	}
	switch {
	case config.TrueNASInsecure && config.TrueNASCABundle != "":
		d.log.Info("TLS verification is disabled, so the CA bundle is not used", "caBundle", config.TrueNASCABundle)
	case config.TrueNASCABundle != "":
		d.log.V(LogLevelInfo).Info("Trusting the CA certificates in the CA bundle for TrueNAS", "caBundle", config.TrueNASCABundle)
	}

	d.client = client.New(client.Config{
		URL:          config.TrueNASURL,
		APIKey:       config.TrueNASAPIKey,
		Username:     config.TrueNASUsername,
		TLSConfig:    tlsConfig,
		Logger:       config.Logger,
		CallObserver: d.metrics.RecordAPICall,
	})
	if err := d.metrics.RegisterConnectionState(d.client.Connected, d.client.Reconnects); err != nil {
		d.log.Error(err, "TrueNAS connection metrics are unavailable")
	}

	ctx, cancel := context.WithTimeout(context.Background(), initialConnectWait)
	defer cancel()
	err = d.client.Connect(ctx)
	switch {
	case err == nil:
		checkCtx, checkCancel := context.WithTimeout(context.Background(), applianceCheckTimeout)
		defer checkCancel()
		if err := d.checkAppliance(checkCtx); err != nil {
			if d.client.Connected() {
				d.client.Close()
				return err
			}
			d.log.Info("Lost the connection to TrueNAS while checking it; checking again once reconnected", "error", err)
			go d.checkApplianceWhenConnected()
		}
		return nil
	case errors.Is(err, client.ErrNotConnected):
		d.log.Info("TrueNAS is not reachable yet; serving CSI calls and connecting in the background",
			"url", config.TrueNASURL, "waited", initialConnectWait.String())
		go d.checkApplianceWhenConnected()
		return nil
	}

	d.client.Close()
	switch {
	case errors.Is(err, client.ErrCertificateVerification):
		return fmt.Errorf("failed to connect to TrueNAS: %w\n\n%s", err, certificateVerificationHint)
	case errors.Is(err, client.ErrUsernameRequired):
		return fmt.Errorf("failed to connect to TrueNAS: %w\n\n%s", err, usernameRequiredHint)
	default:
		return fmt.Errorf("failed to connect to TrueNAS: %w", err)
	}
}

// checkAppliance checks that the default pool exists, and resolves and caches the
// appliance settings volume creation needs. A missing pool is an error; the
// settings are resolved again on first use if they fail here.
func (d *Driver) checkAppliance(ctx context.Context) error {
	d.log.V(LogLevelInfo).Info("Validating pool exists in TrueNAS", "pool", d.defaultPool)
	pool, err := d.client.GetPool(ctx, d.defaultPool)
	if err != nil {
		return fmt.Errorf("failed to validate pool '%s': %w\n\nPlease create the pool in TrueNAS UI (Storage → Create Pool) before using the CSI driver", d.defaultPool, err)
	}
	d.log.V(LogLevelInfo).Info("Pool validated successfully", "pool", d.defaultPool, "guid", pool.GUID)

	// Resolved now rather than by the first volume to need them, so concurrent
	// first creates do not each wait on TrueNAS for them.
	if d.iscsiPortal != "" {
		if _, err := d.ISCSIPortalID(ctx); err != nil {
			d.log.V(LogLevelInfo).Info("Failed to resolve iSCSI portal ID, will retry on first use", "portal", d.iscsiPortal, "error", err)
		}
	}
	if d.nvmeofPortal != "" {
		if _, err := d.NVMeOFPortID(ctx); err != nil {
			d.log.V(LogLevelInfo).Info("Failed to resolve/create NVMe-oF port, will retry on first use", "portal", d.nvmeofPortal, "error", err)
		}
	}
	if gc, err := d.client.GetNVMeGlobalConfig(ctx); err != nil {
		d.log.V(LogLevelInfo).Info("Failed to read nvmet global config", "error", err)
	} else {
		d.log.V(LogLevelInfo).Info("Read nvmet base NQN", "baseNQN", gc.BaseNQN)
	}
	if basename := d.resolveISCSIBasename(ctx); basename != "" {
		d.log.V(LogLevelInfo).Info("Read iSCSI global basename", "basename", basename)
	}
	return nil
}

// checkApplianceWhenConnected runs checkAppliance once the client connects, for a
// controller that started while TrueNAS was unreachable. A missing pool can no
// longer stop the driver by then, so it is logged.
func (d *Driver) checkApplianceWhenConnected() {
	if err := d.client.WaitConnected(context.Background()); err != nil {
		return // the driver stopped
	}
	ctx, cancel := context.WithTimeout(context.Background(), applianceCheckTimeout)
	defer cancel()
	if err := d.checkAppliance(ctx); err != nil {
		d.log.Error(err, "TrueNAS check failed after connecting")
	}
}

// Run starts the CSI driver gRPC server on the configured endpoint.
// It blocks until the server is stopped or an error occurs.
func (d *Driver) Run(ctx context.Context) error {
	defer func() {
		if r := recover(); r != nil {
			d.log.V(LogLevelInfo).Info("Recovered from panic in CSI driver", "panic", r)
		}
	}()

	ctx, cancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	u, err := url.Parse(d.endpoint)
	if err != nil {
		return fmt.Errorf("failed to parse endpoint: %w", err)
	}

	var addr string
	switch u.Scheme {
	case "unix":
		addr = u.Path
		// Remove existing socket file if it exists
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("failed to remove existing socket: %w", err)
		}

		// Create directory if needed
		if err := os.MkdirAll(filepath.Dir(addr), 0o755); err != nil {
			return fmt.Errorf("failed to create socket directory: %w", err)
		}
	case "tcp":
		addr = u.Host
	default:
		return fmt.Errorf("unsupported endpoint scheme: %s", u.Scheme)
	}

	listener, err := net.Listen(u.Scheme, addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	opts := []grpc.ServerOption{
		grpc.UnaryInterceptor(d.unaryInterceptor),
	}
	d.server = grpc.NewServer(opts...)

	csi.RegisterIdentityServer(d.server, d.identityServer)
	csi.RegisterControllerServer(d.server, d.controllerServer)
	csi.RegisterNodeServer(d.server, d.nodeServer)

	// Only the controller makes clone snapshots and keeps deleted volumes, so only
	// it cleans up the clone snapshots earlier versions left and the deleted
	// volumes nothing needs any more. In the background, so volumes are served
	// meanwhile.
	if controller, ok := d.controllerServer.(*ControllerServer); ok {
		go func() {
			controller.sweepCloneSnapshots(ctx)
			controller.sweepDetachedCopies(ctx)
			controller.sweepDeletedVolumes(ctx)
		}()
	}

	// Metrics are optional and must never keep the driver from serving volumes, so
	// a listener that cannot be opened is reported and left behind.
	if d.metricsAddr != "" {
		if metricsAddr, err := d.metrics.StartServer(ctx, d.metricsAddr, d.log); err != nil {
			d.log.Error(err, "Metrics endpoint could not start, serving volumes without it", "address", d.metricsAddr)
		} else {
			d.log.Info("Serving Prometheus metrics", "address", metricsAddr.String(), "path", MetricsPath)
		}
	}

	serverErr := make(chan error, 1)

	go func() {
		defer func() {
			if r := recover(); r != nil {
				d.log.V(LogLevelInfo).Info("Recovered from panic in gRPC server", "panic", r)
				serverErr <- fmt.Errorf("server panic: %v", r)
			}
		}()

		d.log.Info("TrueNAS CSI driver starting", "name", d.name, "version", d.version, "endpoint", d.endpoint)
		if err := d.server.Serve(listener); err != nil {
			serverErr <- err
		}
	}()

	select {
	case <-ctx.Done():
		d.log.V(LogLevelInfo).Info("Shutdown signal received, stopping CSI driver")
		d.Stop()
		return nil
	case err := <-serverErr:
		d.log.V(LogLevelInfo).Error(err, "Server error occurred")
		d.Stop()
		return fmt.Errorf("server error: %v", err)
	}
}

// Stop gracefully shuts down the CSI driver with a timeout.
func (d *Driver) Stop() {
	d.log.V(LogLevelInfo).Info("Stopping CSI driver server")

	// Graceful stop with timeout; there is no server if Run never started one.
	if d.server != nil {
		done := make(chan struct{})
		go func() {
			d.server.GracefulStop()
			close(done)
		}()

		select {
		case <-done:
			d.log.V(LogLevelInfo).Info("gRPC server stopped gracefully")
		case <-time.After(GracefulShutdownTimeout):
			d.log.V(LogLevelInfo).Info("Graceful shutdown timeout, forcing stop")
			d.server.Stop()
		}
	}

	if d.client != nil {
		d.client.Close()
	}
	d.log.Info("TrueNAS CSI driver stopped")
}

type requestIDKey struct{}

var requestCounter atomic.Uint64

func generateRequestID() string {
	return fmt.Sprintf("%d", requestCounter.Add(1))
}

// trueNASReachable gives a controller call that needs TrueNAS a short wait for a
// lost connection to come back, then fails it as Unavailable. Left to itself the
// call would wait out the caller's deadline holding one of the client's call
// slots, and the sidecar would see its own timeout instead of a reason; the CSI
// sidecars retry an Unavailable call with backoff.
func (d *Driver) trueNASReachable(ctx context.Context, method string) error {
	if d.client == nil || !strings.HasPrefix(method, controllerMethodPrefix) ||
		method == controllerGetCapabilitiesMethod || d.client.Connected() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, disconnectedCallWait)
	defer cancel()
	if err := d.client.WaitConnected(ctx); err != nil {
		return status.Error(codes.Unavailable, "TrueNAS is not reachable; the call can be retried once it is")
	}
	return nil
}

// unavailableWhileDisconnected reports a controller call that failed while the
// client is not connected to TrueNAS as Unavailable rather than Internal: TrueNAS
// being unreachable is the likely cause, and the call is worth retrying once it is
// back.
func (d *Driver) unavailableWhileDisconnected(method string, err error) error {
	if err == nil || d.client == nil || !strings.HasPrefix(method, controllerMethodPrefix) ||
		status.Code(err) != codes.Internal || d.client.Connected() {
		return err
	}
	return status.Error(codes.Unavailable, status.Convert(err).Message())
}

func (d *Driver) unaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	// Generate request ID for log correlation
	requestID := generateRequestID()
	ctx = context.WithValue(ctx, requestIDKey{}, requestID)

	startTime := time.Now()
	d.log.V(LogLevelDebug).Info("GRPC call started", "method", info.FullMethod, "requestId", requestID)
	d.log.V(LogLevelTrace).Info("GRPC request", "method", info.FullMethod, "requestId", requestID, "request", sanitizeRequest(req))

	var resp any
	err := d.trueNASReachable(ctx, info.FullMethod)
	if err == nil {
		resp, err = handler(ctx, req)
		err = d.unavailableWhileDisconnected(info.FullMethod, err)
	}

	duration := time.Since(startTime)
	d.metrics.RecordGRPCCall(info.FullMethod, err, duration)

	if err != nil {
		d.log.Error(err, "GRPC call failed", "method", info.FullMethod, "requestId", requestID, "duration", duration)
	} else {
		d.log.V(LogLevelDebug).Info("GRPC call completed", "method", info.FullMethod, "requestId", requestID, "duration", duration)
		d.log.V(LogLevelTrace).Info("GRPC response", "method", info.FullMethod, "requestId", requestID, "response", resp)
	}

	return resp, err
}

// sanitizeRequest removes sensitive data from requests before logging.
func sanitizeRequest(req any) any {
	switch r := req.(type) {
	case *csi.CreateVolumeRequest:
		if r == nil {
			return nil
		}
		// Return a safe copy without potentially sensitive parameters
		safe := &struct {
			Name               string
			CapacityRange      *csi.CapacityRange
			VolumeCapabilities int
			ParameterKeys      []string
			HasSecrets         bool
			HasVolumeSource    bool
			AccessibilityReqs  bool
		}{
			Name:               r.Name,
			CapacityRange:      r.CapacityRange,
			VolumeCapabilities: len(r.VolumeCapabilities),
			HasSecrets:         len(r.Secrets) > 0,
			HasVolumeSource:    r.VolumeContentSource != nil,
			AccessibilityReqs:  r.AccessibilityRequirements != nil,
		}
		for k := range r.Parameters {
			// Don't include values that might contain secrets
			if !strings.Contains(strings.ToLower(k), "secret") &&
				!strings.Contains(strings.ToLower(k), "password") &&
				!strings.Contains(strings.ToLower(k), "key") {
				safe.ParameterKeys = append(safe.ParameterKeys, k)
			}
		}
		return safe
	default:
		return req
	}
}

// initializeCapabilities sets up the controller, node, plugin, and volume capabilities.
func (d *Driver) initializeCapabilities() {
	d.controllerCaps = []*csi.ControllerServiceCapability{
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_GET_CAPACITY,
				},
			},
		},
		{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{
					Type: csi.ControllerServiceCapability_RPC_GET_VOLUME,
				},
			},
		},
	}

	// Node capabilities
	d.nodeCaps = []*csi.NodeServiceCapability{
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
				},
			},
		},
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
				},
			},
		},
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
				},
			},
		},
	}

	// Plugin capabilities
	d.pluginCaps = []*csi.PluginCapability{
		{
			Type: &csi.PluginCapability_Service_{
				Service: &csi.PluginCapability_Service{
					Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
				},
			},
		},
		// VOLUME_ACCESSIBILITY_CONSTRAINTS is deliberately absent: TrueNAS storage is
		// network-attached and reachable from every node, so no volume is bound to a
		// subset of them. See NodeGetInfo.
		{
			Type: &csi.PluginCapability_VolumeExpansion_{
				VolumeExpansion: &csi.PluginCapability_VolumeExpansion{
					Type: csi.PluginCapability_VolumeExpansion_ONLINE,
				},
			},
		},
	}

	// Volume access modes - only advertise modes we actually support
	// SINGLE_NODE_MULTI_WRITER requires cluster-aware filesystem which we don't provide
	d.volumeCaps = []*csi.VolumeCapability_AccessMode{
		{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY},
		{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER},
		{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY},
		{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER},
		{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
	}
}

// Client returns the TrueNAS client
func (d *Driver) Client() *client.Client {
	return d.client
}

// Log returns the driver's logger
func (d *Driver) Log() logr.Logger {
	return d.log
}

// NodeID returns the node identifier
func (d *Driver) NodeID() string {
	return d.nodeID
}

// RegisterNode records a node ID from NodeGetInfo.
func (d *Driver) RegisterNode(nodeID string) {
	d.registeredNodes.Store(nodeID, struct{}{})
}

// IsNodeRegistered checks if a node ID has been registered via NodeGetInfo.
// Returns true if the node is known, or true if no nodes have been registered
// (controller-only mode where node validation is skipped).
func (d *Driver) IsNodeRegistered(nodeID string) bool {
	hasAny := false
	d.registeredNodes.Range(func(_, _ any) bool {
		hasAny = true
		return false
	})
	if !hasAny {
		return true // No nodes registered (controller-only mode) — skip validation
	}
	_, ok := d.registeredNodes.Load(nodeID)
	return ok
}

// NFSServer returns the configured NFS server address
func (d *Driver) NFSServer() string {
	return d.nfsServer
}

// ISCSIPortal returns the configured iSCSI portal address
func (d *Driver) ISCSIPortal() string {
	return d.iscsiPortal
}

// ISCSIPortalID returns the resolved TrueNAS portal ID for iSCSI target creation.
// If the portal ID was not resolved at startup, it attempts lazy resolution.
func (d *Driver) ISCSIPortalID(ctx context.Context) (int, error) {
	d.applianceMu.Lock()
	defer d.applianceMu.Unlock()
	if d.iscsiPortalID > 0 {
		return d.iscsiPortalID, nil
	}

	if d.iscsiPortal == "" {
		return 0, fmt.Errorf("iSCSI portal address is not configured (set TRUENAS_ISCSI_PORTAL)")
	}

	portalHost, _, err := net.SplitHostPort(d.iscsiPortal)
	if err != nil {
		portalHost = d.iscsiPortal
	}

	addresses := portalAddresses(ctx, portalHost)
	portal, err := d.client.GetISCSIPortalByAddress(ctx, addresses...)
	if err != nil {
		return 0, fmt.Errorf("failed to query iSCSI portals: %w", err)
	}
	if portal == nil {
		return 0, fmt.Errorf("no iSCSI portal listens on %s; create one in the TrueNAS UI (Shares > iSCSI > Portals)", strings.Join(addresses, ", "))
	}

	d.iscsiPortalID = portal.ID
	d.log.V(LogLevelInfo).Info("Resolved iSCSI portal ID", "portal", d.iscsiPortal, "portalID", d.iscsiPortalID)
	return d.iscsiPortalID, nil
}

// NVMeOFPortal returns the configured NVMe-oF portal address (host:port).
func (d *Driver) NVMeOFPortal() string {
	return d.nvmeofPortal
}

// NVMeOFPortAddr returns the listen address (host) of the NVMe-oF portal.
func (d *Driver) NVMeOFPortAddr() string {
	host, _ := splitNVMeOFPortal(d.nvmeofPortal)
	return host
}

// NVMeOFPortSvcID returns the service port of the NVMe-oF portal (e.g. 4420).
func (d *Driver) NVMeOFPortSvcID() int {
	_, port := splitNVMeOFPortal(d.nvmeofPortal)
	return port
}

// NVMeOFPortID returns the resolved TrueNAS nvmet port ID for the shared NVMe/TCP
// listener. If it was not resolved at startup, it resolves-or-creates it lazily.
func (d *Driver) NVMeOFPortID(ctx context.Context) (int, error) {
	d.applianceMu.Lock()
	defer d.applianceMu.Unlock()
	if d.nvmeofPortID > 0 {
		return d.nvmeofPortID, nil
	}
	if d.nvmeofPortal == "" {
		return 0, fmt.Errorf("NVMe-oF portal is not configured (set TRUENAS_NVMEOF_PORTAL)")
	}

	host, port := splitNVMeOFPortal(d.nvmeofPortal)
	created, err := resolveOrCreateNVMePort(ctx, d.client, host, port)
	if err != nil {
		return 0, err
	}
	d.nvmeofPortID = created.ID
	d.log.V(LogLevelInfo).Info("Resolved NVMe-oF port ID", "portal", d.nvmeofPortal, "portID", d.nvmeofPortID)
	return d.nvmeofPortID, nil
}

// portalFromURL returns the portal "host:port" at the host of the TrueNAS URL
// rawURL, with an IPv6 host in brackets, or "" when the URL has no host.
func portalFromURL(rawURL, port string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Hostname() == "" {
		return ""
	}
	return net.JoinHostPort(parsed.Hostname(), port)
}

// splitNVMeOFPortal splits a "host:port" portal into host and numeric port,
// defaulting the port to the standard NVMe/TCP port when absent or unparseable.
func splitNVMeOFPortal(portal string) (string, int) {
	host, portStr, err := net.SplitHostPort(portal)
	if err != nil {
		return portal, client.NVMeDefaultPort
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return host, client.NVMeDefaultPort
	}
	return host, port
}

// resolveOrCreateNVMePort finds the existing TCP port for addr or creates one,
// making the shared-port setup idempotent.
func resolveOrCreateNVMePort(ctx context.Context, c *client.Client, addr string, svcID int) (*client.NVMePort, error) {
	port, err := c.GetNVMePortByAddr(ctx, addr)
	if err == nil {
		return port, nil
	}
	if !client.IsNotFoundError(err) {
		return nil, fmt.Errorf("failed to query NVMe-oF port: %w", err)
	}
	created, err := c.CreateNVMePort(ctx, addr, svcID)
	if err != nil {
		return nil, fmt.Errorf("failed to create NVMe-oF port: %w", err)
	}
	return created, nil
}

// DefaultPool returns the default storage pool
func (d *Driver) DefaultPool() string {
	return d.defaultPool
}

// resolveISCSIBasename returns the appliance's iSCSI global basename, querying
// TrueNAS once and caching the result. It returns "" if the basename has not
// been resolved (the startup read failed and this retry also failed), signalling
// callers to fall back to the configured IQN base.
func (d *Driver) resolveISCSIBasename(ctx context.Context) string {
	d.applianceMu.Lock()
	defer d.applianceMu.Unlock()
	if d.iscsiBasename != "" {
		return d.iscsiBasename
	}
	gc, err := d.client.GetISCSIGlobalConfig(ctx)
	if err != nil || gc == nil || gc.Basename == "" {
		if err != nil {
			d.log.V(LogLevelInfo).Info("Failed to read iSCSI global config, using configured IQN base", "configuredBase", d.iscsiIQNBase, "error", err)
		}
		return ""
	}
	if d.iscsiIQNBase != "" && d.iscsiIQNBase != gc.Basename {
		d.log.Info("Configured iSCSI IQN base differs from the TrueNAS appliance basename; the appliance value will be used",
			"configured", d.iscsiIQNBase, "appliance", gc.Basename)
	}
	d.iscsiBasename = gc.Basename
	return d.iscsiBasename
}

// ControllerCaps returns the controller capabilities
func (d *Driver) ControllerCaps() []*csi.ControllerServiceCapability {
	return d.controllerCaps
}

// NodeCaps returns the node capabilities
func (d *Driver) NodeCaps() []*csi.NodeServiceCapability {
	return d.nodeCaps
}

// VolumeCaps returns the volume capabilities
func (d *Driver) VolumeCaps() []*csi.VolumeCapability_AccessMode {
	return d.volumeCaps
}

// ParseVolumeID extracts pool and name from a volume ID
func (d *Driver) ParseVolumeID(volumeID string) (pool, name string, err error) {
	parts := strings.SplitN(volumeID, "/", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid volume ID format: %s", volumeID)
	}
	return parts[0], parts[1], nil
}

// GetProtocolFromParameters extracts the protocol from StorageClass parameters
func (d *Driver) GetProtocolFromParameters(parameters map[string]string) string {
	if protocol, ok := parameters[paramProtocol]; ok {
		return strings.ToLower(protocol)
	}
	return ProtocolNFS
}

// GetPoolFromParameters extracts the pool from StorageClass parameters
func (d *Driver) GetPoolFromParameters(parameters map[string]string) string {
	if pool, ok := parameters[paramPool]; ok {
		return pool
	}
	return d.defaultPool
}

// ResolveISCSIIQNBase returns the IQN base to use when building a target's full
// IQN (<base>:<target-name>). TrueNAS advertises every target using its
// appliance-wide iSCSI global basename regardless of any client-side setting, so
// that value is authoritative. The StorageClass iscsi.iqn-base/iscsi.iqn-prefix
// parameters and the TRUENAS_ISCSI_IQN_BASE env are only used as a fallback when
// the appliance basename cannot be read. Passing nil parameters is valid.
func (d *Driver) ResolveISCSIIQNBase(ctx context.Context, parameters map[string]string) string {
	if base := d.resolveISCSIBasename(ctx); base != "" {
		return base
	}
	if iqnBase, ok := parameters[paramISCSIIQNBase]; ok {
		return iqnBase
	}
	if iqnBase, ok := parameters[paramISCSIIQNPrefix]; ok {
		return iqnBase
	}
	return d.iscsiIQNBase
}

// GetISCSIDeleteOptionsFromParameters parses iSCSI delete options from StorageClass parameters.
func (d *Driver) GetISCSIDeleteOptionsFromParameters(parameters map[string]string) *ISCSIDeleteOptions {
	opts := &ISCSIDeleteOptions{}

	if val, ok := parameters[paramForceDelete]; ok {
		opts.ForceDelete = strings.EqualFold(val, "true")
	}

	if val, ok := parameters[paramDeleteExtentsWithTarget]; ok {
		opts.DeleteExtentsWithTarget = strings.EqualFold(val, "true")
	}

	return opts
}

// validateIQNFormat validates an iSCSI Qualified Name (IQN) format.
// Expected format: iqn.YYYY-MM.reverse.domain.name[:identifier]
func validateIQNFormat(iqn string) error {
	if !strings.HasPrefix(iqn, "iqn.") {
		return fmt.Errorf("IQN must start with 'iqn.'")
	}

	// Must have at least: iqn.YYYY-MM.domain
	parts := strings.Split(iqn, ".")
	if len(parts) < iqnMinParts {
		return fmt.Errorf("IQN format invalid: must be iqn.YYYY-MM.domain (got: %s)", iqn)
	}

	// Validate date format (YYYY-MM)
	dateField := parts[1]
	if len(dateField) != iqnDateFieldLen || dateField[iqnDateSeparator] != '-' {
		return fmt.Errorf("IQN date field must be YYYY-MM format (got: %s)", dateField)
	}

	return nil
}

// SanitizeVolumeName replaces invalid characters in volume names.
func SanitizeVolumeName(name string) string {
	name = strings.ReplaceAll(name, " ", "_")
	name = strings.ReplaceAll(name, ":", "_")
	name = strings.ReplaceAll(name, "@", "_")
	name = strings.ReplaceAll(name, "#", "_")

	// Ensure it doesn't start with a number or special character
	if len(name) > 0 && (name[0] < 'A' || (name[0] > 'Z' && name[0] < 'a') || name[0] > 'z') {
		name = "vol_" + name
	}

	return name
}

// GetVolumeInfo retrieves volume information from TrueNAS
func (d *Driver) GetVolumeInfo(volumeID string) (*VolumeInfo, error) {
	ctx := context.Background()
	return d.GetVolumeInfoWithContext(ctx, volumeID)
}

// GetVolumeInfoWithContext retrieves volume information from TrueNAS with context support
func (d *Driver) GetVolumeInfoWithContext(ctx context.Context, volumeID string) (*VolumeInfo, error) {
	return d.reconstructVolumeFromTrueNAS(ctx, volumeID)
}

// reconstructVolumeFromTrueNAS queries TrueNAS to rebuild volume metadata.
func (d *Driver) reconstructVolumeFromTrueNAS(ctx context.Context, volumeID string) (*VolumeInfo, error) {
	pool, datasetName, err := d.ParseVolumeID(volumeID)
	if err != nil {
		return nil, fmt.Errorf("invalid volume ID %s: %w", volumeID, err)
	}

	datasetPath := pool + "/" + datasetName

	// Query TrueNAS for the dataset
	dataset, err := d.client.GetDataset(ctx, datasetPath)
	if err != nil {
		return nil, fmt.Errorf("volume %s not found in TrueNAS: %w", volumeID, err)
	}

	// Reconstruct volume info based on dataset type
	volInfo := &VolumeInfo{
		ID:            volumeID,
		Name:          volumeID,
		DatasetPath:   datasetPath,
		PoolName:      pool,
		VolumeContext: make(map[string]string),
	}

	// Determine protocol and capacity based on dataset type.
	if dataset.Type == datasetTypeVolume {
		volInfo.CapacityBytes = dataset.Volsize
		if volInfo.CapacityBytes == 0 {
			volInfo.CapacityBytes = dataset.Used
		}

		// A ZVOL may back an iSCSI extent or an NVMe-oF namespace. Try iSCSI first.
		zvolPath := "zvol/" + datasetPath
		if extent, err := d.client.GetISCSIExtentByDisk(ctx, zvolPath); err == nil && extent != nil {
			volInfo.Protocol = ProtocolISCSI
			volInfo.ISCSIExtentID = extent.ID
			if assoc, err := d.client.GetISCSITargetExtentByExtent(ctx, extent.ID); err == nil && assoc != nil {
				volInfo.LUN = assoc.LunID
				if target, err := d.client.GetISCSITargetByID(ctx, assoc.Target); err == nil && target != nil {
					volInfo.ISCSITargetID = target.ID
					volInfo.ISCSITargetGroups = target.Groups
					volInfo.TargetIQN = d.ResolveISCSIIQNBase(ctx, nil) + ":" + target.Name
					volInfo.TargetPortal = d.iscsiPortal
					volInfo.VolumeContext[PublishContextTargetPortal] = d.iscsiPortal
					volInfo.VolumeContext[PublishContextTargetIQN] = volInfo.TargetIQN
					volInfo.VolumeContext[PublishContextLUN] = fmt.Sprintf("%d", volInfo.LUN)
				}
			} else if target, err := d.client.GetISCSITargetByName(ctx, makeISCSITargetSuffix(volumeID)); err == nil {
				// An interrupted CreateVolume can leave the target without its
				// association. Find it by name so deleting the volume removes it,
				// and the auth and initiator groups it references, too.
				volInfo.ISCSITargetID = target.ID
				volInfo.ISCSITargetGroups = target.Groups
			}
			d.log.V(LogLevelDebug).Info("Reconstructed iSCSI volume", "volumeId", volumeID, "capacityBytes", volInfo.CapacityBytes,
				"targetIQN", volInfo.TargetIQN, "lun", volInfo.LUN)
			return volInfo, nil
		}

		// Otherwise try NVMe-oF.
		if ns, err := d.client.GetNVMeNamespaceByDevice(ctx, zvolPath); err == nil && ns != nil {
			volInfo.Protocol = ProtocolNVMeOF
			volInfo.NVMeNamespaceID = ns.ID
			volInfo.NVMeNamespaceUUID = ns.DeviceUUID
			if ns.Subsys != nil {
				volInfo.NVMeSubsysID = ns.Subsys.ID
				volInfo.NVMeSubNQN = ns.Subsys.SubNQN
			}
			volInfo.VolumeContext[PublishContextNVMeSubNQN] = volInfo.NVMeSubNQN
			volInfo.VolumeContext[PublishContextNVMePortAddr] = d.NVMeOFPortAddr()
			volInfo.VolumeContext[PublishContextNVMePortSvcID] = fmt.Sprintf("%d", d.NVMeOFPortSvcID())
			volInfo.VolumeContext[PublishContextNVMeTransport] = defaultNVMeOFTransport
			volInfo.VolumeContext[PublishContextNVMeNSUUID] = ns.DeviceUUID
			d.log.V(LogLevelDebug).Info("Reconstructed NVMe-oF volume", "volumeId", volumeID, "capacityBytes", volInfo.CapacityBytes,
				"subNQN", volInfo.NVMeSubNQN, "nsUUID", ns.DeviceUUID)
			return volInfo, nil
		}

		// Unknown ZVOL with no protocol resources — default to iSCSI (legacy behavior).
		volInfo.Protocol = ProtocolISCSI
		d.log.V(LogLevelDebug).Info("Reconstructed ZVOL with no iSCSI/NVMe resources, defaulting to iSCSI", "volumeId", volumeID)
		return volInfo, nil
	}

	// NFS filesystem
	volInfo.Protocol = ProtocolNFS
	volInfo.CapacityBytes = dataset.RefQuota
	volInfo.NFSPath = dataset.Mountpoint

	if d.nfsServer != "" {
		volInfo.VolumeContext[PublishContextNFSServer] = d.nfsServer
	}
	volInfo.VolumeContext[PublishContextNFSPath] = dataset.Mountpoint

	d.log.V(LogLevelDebug).Info("Reconstructed NFS volume", "volumeId", volumeID, "capacityBytes", volInfo.CapacityBytes, "path", dataset.Mountpoint)

	d.log.V(LogLevelInfo).Info("Successfully reconstructed volume from TrueNAS", "volumeId", volumeID)
	return volInfo, nil
}
