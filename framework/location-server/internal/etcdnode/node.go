// Package etcdnode runs the embedded etcd: it owns the lock of the data folder, the fixed etcd settings,
// the start until reads and writes work, the space of a full store, and the shutdown.
package etcdnode

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"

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

// ErrData means the data folder could not be opened or written.
var ErrData = errors.New("cannot use the data folder")

func dataError(err error) error { return fmt.Errorf("%w: %w", ErrData, err) }

// Node is a running etcd together with the lock of its data folder.
type Node struct {
	folder string
	etcd   *server
	lock   io.Closer
}

// Start opens the data folder and returns once etcd reads and writes inside this process. Clients can
// connect to its address, but they get no answer before Serve.
func Start(ctx context.Context, cfg config.Config, log *zap.Logger) (*Node, error) {
	_, missing := os.Stat(cfg.Data)
	if err := os.MkdirAll(cfg.Data, fileutil.PrivateDirMode); err != nil {
		return nil, dataError(err)
	}
	// Windows may refuse to open the parent of a folder it let us create.
	if errors.Is(missing, os.ErrNotExist) && runtime.GOOS != "windows" {
		if err := syncFolder(filepath.Dir(cfg.Data)); err != nil {
			return nil, dataError(err)
		}
	}
	// etcd's own file locks make a second process wait, so this lock has to come first.
	lock, err := tryLock(filepath.Join(cfg.Data, lockFile))
	if errors.Is(err, ErrInUse) {
		return nil, err
	}
	if err != nil {
		return nil, dataError(err)
	}
	etcd, err := openStore(ctx, cfg, log)
	if err != nil {
		lock.Close()
		return nil, fmt.Errorf("start etcd: %w", err)
	}
	return &Node{folder: cfg.Data, etcd: etcd, lock: lock}, nil
}

// openStore opens the store of the data folder and creates it first if there is none.
func openStore(ctx context.Context, cfg config.Config, log *zap.Logger) (*server, error) {
	folder := filepath.Join(cfg.Data, etcdFolder)
	if _, err := os.Stat(folder); errors.Is(err, os.ErrNotExist) {
		err = createStore(ctx, folder, cfg, log)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, dataError(err)
	}
	etcd := settings(folder, cfg)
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
	return open(ctx, etcd, &cfg, log)
}

// createStore makes a store that has committed its first write appear at folder in one step.
// etcd cannot continue a store whose creation was cut short: without its first entry it never
// elects a leader. An unfinished store has served no client, so it is thrown away.
func createStore(ctx context.Context, folder string, cfg config.Config, log *zap.Logger) error {
	unfinished := folder + ".new"
	if err := os.RemoveAll(unfinished); err != nil {
		return dataError(err)
	}
	etcd, err := open(ctx, settings(unfinished, cfg), nil, log)
	if err != nil {
		return err
	}
	etcd.Close()
	if err := os.Rename(unfinished, folder); err != nil {
		return dataError(err)
	}
	if err := syncFolder(filepath.Dir(folder)); err != nil {
		return dataError(err)
	}
	return nil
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

// server is a running etcd that answers clients from serve on. Its messages about its own orderly
// shutdown are not shown as errors.
type server struct {
	*embed.Etcd
	stopping *atomic.Bool
	gate     sync.Once
	answer   chan struct{} // closed to let the clients in
}

func (s *server) serve() { s.gate.Do(func() { close(s.answer) }) }

// Close stops accepting requests, waits for those being served and closes etcd.
func (s *server) Close() {
	s.stopping.Store(true)
	// Without serve, the connections that already wait must never reach a handler.
	s.gate.Do(func() {
		for _, client := range s.Clients {
			_ = client.Close()
		}
		close(s.answer)
	})
	s.Etcd.Close()
}

// open returns once etcd has committed a write and has freed the space of a full store.
func open(ctx context.Context, settings *embed.Config, cfg *config.Config, log *zap.Logger) (*server, error) {
	stopping := new(atomic.Bool)
	settings.LogLevel = zap.WarnLevel.String()
	settings.ZapLoggerBuilder = embed.NewZapLoggerBuilder(log.Named("etcd").WithOptions(
		zap.WrapCore(func(core zapcore.Core) zapcore.Core { return etcdLog{core, stopping} }),
		zap.IncreaseLevel(zap.WarnLevel)))
	// etcd calls this when it is ready and before it answers the first client.
	if cfg != nil && cfg.Credentials != nil {
		passwordAccess(settings)
	}
	answer := make(chan struct{})
	settings.ServiceRegister = func(*grpc.Server) { <-answer }

	running, err := embed.StartEtcd(settings)
	if err != nil {
		var network *net.OpError
		if errors.As(err, &network) && network.Op == "listen" {
			return nil, err
		}
		return nil, dataError(err)
	}
	etcd := &server{Etcd: running, stopping: stopping, answer: answer}
	select {
	case <-etcd.Server.ReadyNotify():
		if err := freeSpace(ctx, etcd.Server, settings.QuotaBackendBytes, log); err != nil && ctx.Err() == nil {
			log.Error("the store is full and rejects every write", zap.Error(err))
		}
		if cfg != nil {
			err = configureAuth(ctx, etcd.Server, cfg, log)
		}
		if err == nil {
			return etcd, nil
		}
	case err = <-etcd.Err():
	case <-ctx.Done():
		err = ctx.Err()
	}
	etcd.Close()
	return nil, err
}

// freeSpace makes a full store writable again if its records fit. From the first write that does not
// fit, etcd refuses all of them until its alarm is switched off, however much space is free by then.
// Without that alarm it does nothing, because rewriting the file takes long.
func freeSpace(ctx context.Context, etcd *etcdserver.EtcdServer, quotaBytes int64, log *zap.Logger) error {
	alarms := etcd.Alarms()
	full := slices.IndexFunc(alarms, func(a *etcdserverpb.AlarmMember) bool {
		return a.Alarm == etcdserverpb.AlarmType_NOSPACE
	})
	if full < 0 {
		return nil
	}
	before := etcd.Backend().Size()
	log.Info("the store is full, freeing space", zap.Int64("bytes", before), zap.Int64("quotaBytes", quotaBytes))
	// Only a scan that began before this start could still read an old revision.
	_, err := etcd.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: etcd.KV().Rev(), Physical: true})
	if err != nil && !errors.Is(err, mvcc.ErrCompacted) {
		return fmt.Errorf("remove old revisions: %w", err)
	}
	if err := etcd.Defragment(); err != nil {
		return fmt.Errorf("rewrite the store without free space: %w", err)
	}
	after := etcd.Backend().Size()
	if after >= quotaBytes {
		return fmt.Errorf("its records take %d bytes and quotaBytes is %d: increase quotaBytes", after, quotaBytes)
	}
	if _, err := etcd.Alarm(ctx, &etcdserverpb.AlarmRequest{
		Action:   etcdserverpb.AlarmRequest_DEACTIVATE,
		MemberID: alarms[full].MemberID,
		Alarm:    etcdserverpb.AlarmType_NOSPACE,
	}); err != nil {
		return fmt.Errorf("switch the alarm off: %w", err)
	}
	log.Info("the store accepts writes again", zap.Int64("bytes", after), zap.Int64("quotaBytes", quotaBytes))
	return nil
}

// etcdLog passes on what etcd logs. While we stop etcd it reports its closed listeners as errors, so
// from then on its warnings and errors are debug messages.
type etcdLog struct {
	zapcore.Core
	stopping *atomic.Bool
}

func (l etcdLog) With(fields []zapcore.Field) zapcore.Core {
	return etcdLog{l.Core.With(fields), l.stopping}
}

func (l etcdLog) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return checked.AddCore(entry, l)
}

func (l etcdLog) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	if l.stopping.Load() && entry.Level <= zap.ErrorLevel {
		entry.Level = zap.DebugLevel
	}
	return l.Core.Write(entry, fields)
}

// settings returns the settings of a server that listens nowhere.
func settings(folder string, cfg config.Config) *embed.Config {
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
	return etcd
}

// Serve lets clients in. An application must not read or write the namespace before it is initialized.
func (n *Node) Serve() { n.etcd.serve() }

// Listen returns the address actually bound by the client listener.
func (n *Node) Listen() net.Addr { return n.etcd.Clients[0].Addr() }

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
	if err != nil {
		return false, dataError(err)
	}
	return true, nil
}

// SetInitialized returns once the data folder remembers it across a power failure.
func (n *Node) SetInitialized() error {
	file, err := os.OpenFile(filepath.Join(n.folder, initializedFile), os.O_WRONLY|os.O_CREATE, fileutil.PrivateFileMode)
	if err != nil {
		return dataError(err)
	}
	defer file.Close()
	if err := fileutil.Fsync(file); err != nil {
		return dataError(err)
	}
	if err := syncFolder(n.folder); err != nil {
		return dataError(err)
	}
	return nil
}

// Close closes etcd and releases the folder.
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
