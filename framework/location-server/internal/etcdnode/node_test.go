package etcdnode

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/pkg/v3/traceutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
)

func testConfig(t *testing.T) config.Config {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return config.Config{Data: t.TempDir(), Listen: netip.MustParseAddrPort(listener.Addr().String()), QuotaBytes: 1 << 30}
}

func TestWaitReportsThatEtcdStopped(t *testing.T) {
	node, err := Start(t.Context(), testConfig(t), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	ended, end := context.WithCancel(t.Context())
	end()
	if err := node.Wait(ended); err != nil {
		t.Errorf("a stop that was asked for: %v", err)
	}
	node.etcd.Server.Stop()
	if err := node.Wait(t.Context()); err == nil {
		t.Error("etcd stopped without an error")
	}
}

func TestClientsAreAnsweredFromServeOn(t *testing.T) {
	cfg := testConfig(t)
	node, err := Start(t.Context(), cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{cfg.Listen.String()}, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	early, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := client.Put(early, "early", "value"); err == nil {
		t.Error("a client was answered before Serve")
	}
	if stored, err := node.KV().Get(t.Context(), "early"); err != nil || stored.Count != 0 {
		t.Errorf("the write before Serve: %v, %v", stored, err)
	}
	node.Serve()
	if _, err := client.Put(t.Context(), "late", "value"); err != nil {
		t.Errorf("a write after Serve: %v", err)
	}
}

func TestTheFolderIsFreeAgainAfterEveryEnd(t *testing.T) {
	cfg := testConfig(t)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if node, err := Start(cancelled, cfg, zap.NewNop()); err == nil {
		node.Close() // etcd was ready before the cancellation was seen.
	} else if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	busy, err := net.Listen("tcp", cfg.Listen.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Start(t.Context(), cfg, zap.NewNop()); err == nil || errors.Is(err, ErrInUse) {
		t.Fatalf("a used port gave %v", err)
	}
	busy.Close()

	node, err := Start(t.Context(), cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Start(t.Context(), cfg, zap.NewNop()); !errors.Is(err, ErrInUse) {
		t.Errorf("a used folder gave %v", err)
	}
	node.Close()
	if node, err = Start(t.Context(), cfg, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	node.Close()
}

func TestAnUnfinishedStoreIsCreatedAgain(t *testing.T) {
	cfg := testConfig(t)
	unfinished := filepath.Join(cfg.Data, etcdFolder+".new")
	if err := os.MkdirAll(filepath.Join(unfinished, "member", "wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unfinished, "member", "wal", "0000000000000000-0000000000000000.wal"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	node, err := Start(t.Context(), cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	node.Close()
	if _, err := os.Stat(unfinished); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the unfinished store: %v", err)
	}
}

func TestAStoreThatLostItsContentIsNotReplaced(t *testing.T) {
	cfg := testConfig(t)
	node, err := Start(t.Context(), cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	node.Close()
	if err := os.RemoveAll(filepath.Join(cfg.Data, etcdFolder, "member")); err != nil {
		t.Fatal(err)
	}
	if node, err = Start(t.Context(), cfg, zap.NewNop()); err == nil {
		node.Close()
		t.Fatal("an empty store took the place of the lost one")
	}
	t.Log(err)
}

func TestTheFolderRemembersTheInitialization(t *testing.T) {
	cfg := testConfig(t)
	for _, want := range []bool{false, true} {
		node, err := Start(t.Context(), cfg, zap.NewNop())
		if err != nil {
			t.Fatal(err)
		}
		if got, err := node.Initialized(); err != nil || got != want {
			t.Errorf("remembers %v, %v", got, err)
		}
		for range 2 {
			if err := node.SetInitialized(); err != nil {
				t.Error(err)
			}
		}
		if got, err := node.Initialized(); err != nil || !got {
			t.Errorf("remembers %v, %v", got, err)
		}
		node.Close()
	}
}

// etcd reports the listeners that we close as errors.
func TestOnlyAnOrderlyEndLowersTheLevelOfEtcdMessages(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	node, err := Start(t.Context(), testConfig(t), zap.New(core))
	if err != nil {
		t.Fatal(err)
	}
	node.etcd.GetLogger().Info("not shown")
	node.etcd.GetLogger().Named("part").With(zap.Int("n", 1)).Error("while running")
	if running := logs.FilterMessage("while running").All(); len(running) != 1 || running[0].Level != zap.ErrorLevel {
		t.Errorf("an error while running: %v", running)
	}
	if hidden := logs.FilterMessage("not shown").Len(); hidden != 0 {
		t.Errorf("%d messages below a warning", hidden)
	}
	logs.TakeAll()
	node.Close()
	ending := logs.All()
	if len(ending) == 0 {
		t.Error("the messages of the end are lost")
	}
	for _, entry := range ending {
		if entry.Level != zap.DebugLevel {
			t.Errorf("%v: %s", entry.Level, entry.Message)
		}
	}
}

// etcd removes old log files, and tells those that the next start needs by their locks.
func TestTheLogThatTheNextStartNeedsIsKept(t *testing.T) {
	size := wal.SegmentSizeBytes
	t.Cleanup(func() { wal.SegmentSizeBytes = size })
	wal.SegmentSizeBytes = 1 << 20
	// Without its log etcd ends the process, which would hide the reason.
	log := zaptest.NewLogger(t, zaptest.Level(zap.WarnLevel), zaptest.WrapOptions(zap.WithFatalHook(zapcore.WriteThenGoexit)))
	cfg := testConfig(t)
	node, err := Start(t.Context(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	for range 10 { // One log file each. etcd keeps five files that nothing locks.
		if _, err := node.KV().Txn(t.Context()).Then(clientv3.OpPut("record", strings.Repeat("v", 1<<20))).Commit(); err != nil {
			t.Fatal(err)
		}
	}
	node.Close()
	for range 2 { // etcd looks for old files at the beginning of every start.
		if node, err = Start(t.Context(), cfg, log); err != nil {
			t.Fatal(err)
		}
		node.Close()
	}
}

// Rewriting takes long, so free space alone is no reason for it.
func TestAStoreThatIsNotFullIsNotRewritten(t *testing.T) {
	cfg := testConfig(t)
	node, err := Start(t.Context(), cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, err := node.KV().Txn(t.Context()).Then(clientv3.OpPut("rewritten", strings.Repeat("v", 1<<20))).Commit(); err != nil {
			t.Fatal(err)
		}
	}
	removed, err := node.etcd.Server.KV().Compact(traceutil.TODO(), node.etcd.Server.KV().Rev())
	if err != nil {
		t.Fatal(err)
	}
	<-removed
	node.etcd.Server.Backend().ForceCommit()
	size, used := node.etcd.Server.Backend().Size(), node.etcd.Server.Backend().SizeInUse()
	if used > size/2 {
		t.Fatalf("%d of %d bytes are in use", used, size)
	}
	node.Close()
	if node, err = Start(t.Context(), cfg, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if got := node.etcd.Server.Backend().Size(); got < size {
		t.Errorf("the store shrank from %d to %d bytes", size, got)
	}
}
