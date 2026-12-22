package etcdnode

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"go.uber.org/zap"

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
