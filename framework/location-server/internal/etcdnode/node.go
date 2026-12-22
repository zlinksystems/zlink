// Package etcdnode runs the embedded etcd: it owns the lock of the data folder, the fixed etcd settings,
// the start until reads and writes work, and the shutdown.
package etcdnode

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
	"go.uber.org/zap"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
)

// Lower bounds of etcd spec §9.2. They are not configurable.
const (
	maxTxnOps           = 4096
	maxRequestBytes     = 16 << 20
	compactionMode      = "periodic"
	compactionRetention = "10m"
)

const (
	lockFile        = "zlink-location.lock"
	initializedFile = "initialized"
	etcdFolder      = "etcd"
	memberName      = "zlink-location"
)

// ErrInUse means that another server holds the data folder.
var ErrInUse = errors.New("the data folder is in use by another server")

// Node is a running etcd together with the lock of its data folder.
type Node struct {
	folder string
	etcd   *embed.Etcd
	lock   *fileutil.LockedFile
}

// Start opens the data folder and returns once etcd reads and writes.
func Start(ctx context.Context, cfg config.Config, log *zap.Logger) (*Node, error) {
	if err := os.MkdirAll(cfg.Data, fileutil.PrivateDirMode); err != nil {
		return nil, err
	}
	// etcd's own file locks make a second process wait, so this lock has to come first.
	lock, err := fileutil.TryLockFile(filepath.Join(cfg.Data, lockFile), os.O_WRONLY|os.O_CREATE, fileutil.PrivateFileMode)
	if errors.Is(err, fileutil.ErrLocked) {
		return nil, ErrInUse
	}
	if err != nil {
		return nil, fmt.Errorf("lock the data folder: %w", err)
	}
	etcd, err := openStore(ctx, cfg, log)
	if err != nil {
		lock.Close()
		return nil, fmt.Errorf("start etcd: %w", err)
	}
	return &Node{folder: cfg.Data, etcd: etcd, lock: lock}, nil
}

// openStore opens the store of the data folder for clients and creates it first if there is none.
func openStore(ctx context.Context, cfg config.Config, log *zap.Logger) (*embed.Etcd, error) {
	folder := filepath.Join(cfg.Data, etcdFolder)
	if _, err := os.Stat(folder); errors.Is(err, os.ErrNotExist) {
		err = createStore(ctx, folder, cfg, log)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	etcd := settings(folder, cfg, log)
	// The store exists by now. If its content is gone, this makes the start fail instead of beginning an empty one.
	etcd.ClusterState = embed.ClusterStateFlagExisting
	client := url.URL{Scheme: "http", Host: cfg.Listen.String()}
	if cfg.TLS != nil {
		client.Scheme = "https"
		etcd.ClientTLSInfo = transport.TLSInfo{
			TrustedCAFile:  cfg.TLS.CA,
			CertFile:       cfg.TLS.Cert,
			KeyFile:        cfg.TLS.Key,
			ClientCertAuth: true,
		}
	}
	etcd.ListenClientUrls = []url.URL{client}
	etcd.AdvertiseClientUrls = []url.URL{client}
	return open(ctx, etcd)
}

// createStore makes a store that has committed its first write appear at folder in one step.
// etcd cannot continue a store whose creation was cut short: without its first entry it never
// elects a leader. An unfinished store has served no client, so it is thrown away.
func createStore(ctx context.Context, folder string, cfg config.Config, log *zap.Logger) error {
	unfinished := folder + ".new"
	if err := os.RemoveAll(unfinished); err != nil {
		return err
	}
	etcd, err := open(ctx, settings(unfinished, cfg, log))
	if err != nil {
		return err
	}
	etcd.Close()
	if err := os.Rename(unfinished, folder); err != nil {
		return err
	}
	return syncFolder(filepath.Dir(folder))
}

// syncFolder makes the names in folder survive a power failure.
func syncFolder(folder string) error {
	opened, err := fileutil.OpenDir(folder)
	if err != nil {
		return err
	}
	defer opened.Close()
	return fileutil.Fsync(opened)
}

// open returns once etcd has committed a write.
func open(ctx context.Context, settings *embed.Config) (*embed.Etcd, error) {
	etcd, err := embed.StartEtcd(settings)
	if err != nil {
		return nil, err
	}
	select {
	case <-etcd.Server.ReadyNotify():
		return etcd, nil
	case err = <-etcd.Err():
	case <-ctx.Done():
		err = ctx.Err()
	}
	etcd.Close()
	return nil, err
}

// settings returns the settings of a server that listens nowhere.
func settings(folder string, cfg config.Config, log *zap.Logger) *embed.Config {
	etcd := embed.NewConfig()
	etcd.Name = memberName
	etcd.Dir = folder

	etcd.MaxTxnOps = maxTxnOps
	etcd.MaxRequestBytes = maxRequestBytes
	etcd.AutoCompactionMode = compactionMode
	etcd.AutoCompactionRetention = compactionRetention
	etcd.QuotaBackendBytes = cfg.QuotaBytes
	etcd.UnsafeNoFsync = false

	// A single server has no peer, so it listens on no peer port. etcd still records a peer address
	// for every member. The default address is only that record: nothing binds or dials it.
	etcd.ListenPeerUrls = nil
	etcd.ListenClientUrls = nil
	etcd.InitialCluster = etcd.InitialClusterFromName(memberName)
	// Only a new store uses the token. A fresh one gives every new store its own cluster ID.
	etcd.InitialClusterToken = rand.Text()

	etcd.EnableGRPCGateway = false
	etcd.EnablePprof = false

	// embed leaves this at 0, which logs every request as slow. The etcd command sets the same value.
	etcd.WarningUnaryRequestDuration = embed.DefaultWarningUnaryRequestDuration
	etcd.LogLevel = zap.WarnLevel.String()
	etcd.ZapLoggerBuilder = embed.NewZapLoggerBuilder(log.Named("etcd").WithOptions(zap.IncreaseLevel(zap.WarnLevel)))
	return etcd
}

// Wait returns nil when ctx ends and an error when etcd stops on its own.
func (n *Node) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case err := <-n.etcd.Err():
		return fmt.Errorf("etcd stopped: %w", err)
	case <-n.etcd.Server.StopNotify():
		return errors.New("etcd stopped")
	}
}

// Initialized reports whether SetInitialized was ever called for the data folder.
func (n *Node) Initialized() (bool, error) {
	_, err := os.Stat(filepath.Join(n.folder, initializedFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// SetInitialized returns once the data folder remembers it across a power failure.
func (n *Node) SetInitialized() error {
	file, err := os.OpenFile(filepath.Join(n.folder, initializedFile), os.O_WRONLY|os.O_CREATE, fileutil.PrivateFileMode)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := fileutil.Fsync(file); err != nil {
		return err
	}
	return syncFolder(n.folder)
}

// Close stops accepting requests, waits for those being served, closes etcd and releases the folder.
func (n *Node) Close() {
	n.etcd.Close()
	n.lock.Close()
}

// KV reads and writes the keys of a Node inside this process.
type KV struct {
	kv   clientv3.KV
	auth auth.AuthStore
}

// KV returns access that neither TLS nor etcd authentication applies to.
func (n *Node) KV() KV {
	return KV{kv: v3client.New(n.etcd.Server), auth: n.etcd.Server.AuthStore()}
}

// Get is clientv3.KV.Get.
func (k KV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return k.kv.Get(k.auth.WithRoot(ctx), key, opts...)
}

// Txn is clientv3.KV.Txn.
func (k KV) Txn(ctx context.Context) clientv3.Txn {
	return k.kv.Txn(k.auth.WithRoot(ctx))
}
