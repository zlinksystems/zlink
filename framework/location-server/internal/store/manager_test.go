package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
	"github.com/zlinksystems/zlink/framework/location-server/internal/etcdnode"
)

// The tests run against a real etcd. Only time is replaced.
var etcd etcdnode.KV

func TestMain(m *testing.M) { os.Exit(runWithEtcd(m)) }

func runWithEtcd(m *testing.M) int {
	folder, err := os.MkdirTemp("", "location-store-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(folder)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	address := listener.Addr().String()
	listener.Close()
	cfg := config.Config{Data: folder, Listen: netip.MustParseAddrPort(address), QuotaBytes: 1 << 30}
	node, err := etcdnode.Start(context.Background(), cfg, zap.NewNop())
	if err != nil {
		panic(err)
	}
	defer node.Close()
	etcd = node.KV()
	return m.Run()
}

// testTime moves only when the manager sleeps or a test moves it.
type testTime struct {
	monotonic time.Duration
	wall      int64
	stall     time.Duration // added once to the next sleep
}

func (c *testTime) Monotonic() time.Duration { return c.monotonic }
func (c *testTime) Wall() time.Time          { return time.UnixMilli(c.wall) }
func (c *testTime) Sleep(_ context.Context, d time.Duration) {
	c.pass(d + c.stall)
	c.stall = 0
}
func (c *testTime) pass(d time.Duration) {
	c.monotonic += d
	c.wall += d.Milliseconds()
}

const startMs = 1_700_000_000_000

var namespaces atomic.Int32

func newNamespace() string { return fmt.Sprintf("test-%d", namespaces.Add(1)) }

func newManager(kv KV, clock Time, namespace string) *Manager {
	return New(kv, &testFolder{}, clock, namespace, zap.NewNop())
}

// testFolder is the memory of a data folder.
type testFolder struct{ initialized atomic.Bool }

func (f *testFolder) Initialized() (bool, error) { return f.initialized.Load(), nil }
func (f *testFolder) SetInitialized() error      { f.initialized.Store(true); return nil }

func openAndRun(ctx context.Context, m *Manager) error {
	if err := m.Open(ctx); err != nil {
		return err
	}
	return m.Run(ctx)
}

func valueOf(t *testing.T, key string) string {
	t.Helper()
	response, err := etcd.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) == 0 {
		return ""
	}
	return string(response.Kvs[0].Value)
}

func put(t *testing.T, key, value string) {
	t.Helper()
	if _, err := etcd.Txn(t.Context()).Then(clientv3.OpPut(key, value)).Commit(); err != nil {
		t.Fatal(err)
	}
}

func remove(t *testing.T, key string) {
	t.Helper()
	if _, err := etcd.Txn(t.Context()).Then(clientv3.OpDelete(key)).Commit(); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, prefix string) int64 {
	t.Helper()
	response, err := etcd.Get(t.Context(), prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	return response.Count
}

func setClock(t *testing.T, namespace string, ms int64) {
	t.Helper()
	value, err := encodeClock(ms)
	if err != nil {
		t.Fatal(err)
	}
	put(t, keysOf(namespace).clock, value)
}

func clockOf(t *testing.T, namespace string) int64 {
	t.Helper()
	response, err := etcd.Get(t.Context(), keysOf(namespace).clock)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) == 0 {
		t.Fatal("the Store time key is missing")
	}
	value, err := decodeClock(response.Kvs[0].Value)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func mustAdvance(t *testing.T, m *Manager, seen *reading) *reading {
	t.Helper()
	next, err := m.advance(t.Context(), seen)
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// 4.2: one write per second adds the measured time.
func TestStoreTimeFollowsMeasuredTime(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	manager := newManager(etcd, &testTime{wall: startMs}, namespace)
	var seen *reading
	for range 5 {
		seen = mustAdvance(t, manager, seen)
	}
	if got := clockOf(t, namespace) - startMs; got != 5000 {
		t.Errorf("5 seconds advanced the Store time by %d ms", got)
	}
}

// 4.2 step 2: a write by another process restarts the round from its value.
func TestAnotherProcessAdvancedTheStoreTime(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	clock := &testTime{wall: startMs}
	manager := newManager(etcd, clock, namespace)
	seen, err := manager.readClock(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	clock.pass(300 * time.Millisecond)
	setClock(t, namespace, startMs+700)
	next := mustAdvance(t, manager, seen)
	if got := clockOf(t, namespace); got != startMs+700 {
		t.Fatalf("wrote %d over the other process", got-startMs)
	}
	if next == nil || next.value != startMs+700 || next.at != 1300*time.Millisecond {
		t.Fatalf("continues from %+v", next)
	}
	mustAdvance(t, manager, next)
	if got := clockOf(t, namespace); got != startMs+1700 {
		t.Errorf("the next round gave %d", got-startMs)
	}
}

// 4.2: after its own write a process counts from the response and does not read the value again.
func TestTheNextSecondCountsFromTheResponseOfTheWrite(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	clock := &testTime{wall: startMs}
	kv := &hookedKV{KV: etcd}
	reads := 0
	kv.afterGet = func() { reads++ }
	kv.beforeTxn = func(context.Context) { clock.pass(300 * time.Millisecond) }
	manager := newManager(kv, clock, namespace)
	seen := mustAdvance(t, manager, nil)
	if seen == nil || seen.value != startMs+1000 || seen.at != 1300*time.Millisecond {
		t.Fatalf("continues from %+v", seen)
	}
	reads = 0
	mustAdvance(t, manager, seen)
	if got := clockOf(t, namespace) - startMs; got != 2000 || reads != 1 {
		t.Errorf("the next round gave %d ms with %d reads", got, reads)
	}
}

// 4.2 step 4: a write between the second read and this write wins.
func TestAWriteAfterTheSecondReadIsKept(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	kv := &hookedKV{KV: etcd}
	reads := 0
	kv.afterGet = func() {
		if reads++; reads == 2 {
			setClock(t, namespace, startMs+400)
		}
	}
	mustAdvance(t, newManager(kv, &testTime{wall: startMs + 60_000}, namespace), nil)
	if got := clockOf(t, namespace); got != startMs+400 {
		t.Errorf("the Store time is %d", got-startMs)
	}
}

func TestOneWriteIsLimitedHoweverLongTheProcessStopped(t *testing.T) {
	for name, stopped := range map[string]time.Duration{
		"20 seconds after reading":         20 * time.Second,
		"60 seconds after reading":         60 * time.Second,
		"monotonic clock jumps by an hour": time.Hour,
	} {
		t.Run(name, func(t *testing.T) {
			namespace := newNamespace()
			setClock(t, namespace, startMs)
			manager := newManager(etcd, &testTime{wall: startMs, stall: stopped}, namespace)
			mustAdvance(t, manager, nil)
			if got := clockOf(t, namespace) - startMs; got != maxStepMs {
				t.Errorf("one write added %d ms", got)
			}
		})
	}
}

// 12: after every process was stopped for 60 seconds, each later interval stays within the limit.
func TestRestartAfterAPauseDoesNotRecoverTheMissingTimeAtOnce(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	clock := &testTime{wall: startMs}
	mustAdvance(t, newManager(etcd, clock, namespace), nil)
	stoppedAt, stoppedValue := clock.monotonic, clockOf(t, namespace)
	clock.pass(60 * time.Second)

	restarted := newManager(etcd, clock, namespace)
	resumedAt, resumedValue := clock.monotonic, clockOf(t, namespace)
	if resumedValue != stoppedValue {
		t.Fatalf("the Store time moved by %d ms while nothing ran", resumedValue-stoppedValue)
	}
	var seen *reading
	for range 100 {
		seen = mustAdvance(t, restarted, seen)
		value := clockOf(t, namespace)
		if limit := limitMs(clock.monotonic - resumedAt); value-resumedValue > limit {
			t.Fatalf("%d ms since the restart, the limit is %d", value-resumedValue, limit)
		}
		if limit := limitMs(clock.monotonic - stoppedAt); value-stoppedValue > limit {
			t.Fatalf("%d ms since the stop, the limit is %d", value-stoppedValue, limit)
		}
	}
	if got := clockOf(t, namespace) - resumedValue; got != 100*maxStepMs {
		t.Errorf("100 writes added %d ms", got)
	}
}

// limitMs is the limit of 4.1 for a monotonic clock that runs at the speed of real time.
func limitMs(elapsed time.Duration) int64 { return elapsed.Milliseconds() + maxStepMs }

func TestTheWallClockDoesNotMoveTheStoreTime(t *testing.T) {
	for name, offset := range map[string]int64{
		"an hour behind":    -3_600_000,
		"4 ms ahead":        4,
		"an hour ahead":     3_600_000,
		"a century forward": 100 * 365 * 24 * 3_600_000,
	} {
		t.Run(name, func(t *testing.T) {
			namespace := newNamespace()
			setClock(t, namespace, startMs)
			clock := &testTime{wall: startMs}
			manager := newManager(etcd, clock, namespace)
			seen, err := manager.readClock(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			clock.wall += offset
			mustAdvance(t, manager, seen)
			if got := clockOf(t, namespace) - startMs; got != maxStepMs {
				t.Errorf("one write added %d ms", got)
			}
		})
	}
}

// 4.2 step 1: time counts from the response, not from the request.
func TestASlowFirstReadIsNotCounted(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	clock := &testTime{wall: startMs - 60_000}
	kv := &hookedKV{KV: etcd}
	reads := 0
	kv.afterGet = func() {
		if reads++; reads == 1 {
			clock.pass(700 * time.Millisecond)
		}
	}
	manager := newManager(kv, clock, namespace)
	seen, err := manager.readClock(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if seen.at != 700*time.Millisecond {
		t.Errorf("measured from %v", seen.at)
	}
}

func TestStoreTimeStopsAtItsUpperLimit(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, maxTimeMs-1500)
	manager := newManager(etcd, &testTime{wall: startMs}, namespace)
	mustAdvance(t, manager, nil)
	if _, err := manager.advance(t.Context(), nil); err == nil || errors.Is(err, ErrLost) {
		t.Errorf("passing the limit gave %v", err)
	}
	if got := clockOf(t, namespace); got != maxTimeMs-500 {
		t.Errorf("the Store time is %d ms before the limit", maxTimeMs-got)
	}
}

// 12: three processes write about once a second together. This test uses real time.
func TestThreeProcessesWriteOncePerSecond(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, time.Now().UnixMilli())
	key := keysOf(namespace).clock
	version := func() (int64, time.Time) {
		response, err := etcd.Get(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		return response.Kvs[0].Version, time.Now()
	}
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error)
	for range 3 {
		go func() { ended <- newManager(etcd, NewSystemTime(), namespace).Run(ctx) }()
	}
	first, begin := version()
	time.Sleep(10 * time.Second)
	last, end := version()
	stop()
	for range 3 {
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}
	seconds := end.Sub(begin).Seconds()
	writes := float64(last - first)
	t.Logf("%v writes in %.1f seconds", writes, seconds)
	// Every write waits for the disk, so a busy one lowers the rate. Nothing may raise it.
	if writes > seconds*1.0005+1 || writes < seconds*0.3 {
		t.Errorf("%v writes in %.1f seconds", writes, seconds)
	}
}

func TestInitializeOnlyAnEmptyNamespace(t *testing.T) {
	namespace := newNamespace()
	put(t, keysOf(namespace+"0").metadata+"neighbour", "x")
	put(t, namespace, "x")
	manager := newManager(etcd, &testTime{wall: startMs}, namespace)
	if created, err := manager.initialize(t.Context()); err != nil || !created {
		t.Fatalf("empty namespace: %v, %v", created, err)
	}
	if got := clockOf(t, namespace); got != startMs {
		t.Errorf("the Store time starts at %d", got)
	}
	later := newManager(etcd, &testTime{wall: startMs + 1}, namespace)
	if created, err := later.initialize(t.Context()); err != nil || created {
		t.Errorf("second time: %v, %v", created, err)
	}
	if got := clockOf(t, namespace); got != startMs {
		t.Errorf("the second time changed the Store time to %d", got)
	}
}

func TestInitializeOnceWhenManyStartTogether(t *testing.T) {
	namespace := newNamespace()
	results := make(chan bool)
	for i := range 8 {
		go func() {
			created, err := newManager(etcd, &testTime{wall: startMs + int64(i)}, namespace).initialize(t.Context())
			if err != nil {
				t.Error(err)
			}
			results <- created
		}()
	}
	created := 0
	for range 8 {
		if <-results {
			created++
		}
	}
	if created != 1 {
		t.Errorf("%d of 8 initialized the namespace", created)
	}
}

// Draft 6.1: one transaction writes the Store time, the Store ID and both first numbers.
func TestInitializeWritesEverythingInOneTransaction(t *testing.T) {
	namespace := newNamespace()
	k := keysOf(namespace)
	transactions := 0
	kv := &hookedKV{KV: etcd, beforeTxn: func(context.Context) { transactions++ }}
	if err := newManager(kv, &testTime{wall: startMs}, namespace).Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	response, err := etcd.Get(t.Context(), k.namespace, clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if transactions != 1 || len(response.Kvs) != 6 {
		t.Errorf("%d transactions wrote %d keys", transactions, len(response.Kvs))
	}
	for _, record := range response.Kvs {
		if record.ModRevision != response.Kvs[0].ModRevision || record.Version != 1 {
			t.Errorf("%q was written on its own", record.Key)
		}
	}
	if got := clockOf(t, namespace); got != startMs {
		t.Errorf("the Store time starts at %d", got)
	}
	if got := valueOf(t, namespace+"\x00i"); len(got) != 16 {
		t.Errorf("the Store ID is %x", got)
	}
	for _, key := range []string{"zlink:v12:generation-floor", "zlink:v11:owner-counter"} {
		if got := valueOf(t, k.payload+key); got != "1700000000000" {
			t.Errorf("%s starts at %q", key, got)
		}
		if got, err := decodeMetadata([]byte(valueOf(t, k.metadata+key))); err != nil || got != (metadata{payloadLength: 13}) {
			t.Errorf("%s has metadata %+v, %v", key, got, err)
		}
	}
	if err := newManager(etcd, &testTime{wall: maxTimeMs}, namespace).cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := count(t, k.namespace); got != 6 {
		t.Errorf("cleanup left %d keys", got)
	}
}

func TestEveryNamespaceGetsItsOwnStoreID(t *testing.T) {
	seen := map[string]bool{}
	for range 2 {
		namespace := newNamespace()
		if err := newManager(etcd, &testTime{wall: startMs}, namespace).Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		seen[valueOf(t, keysOf(namespace).storeID)] = true
	}
	if len(seen) != 2 {
		t.Errorf("two namespaces have %d Store IDs", len(seen))
	}
}

// The Framework reads a number of 1..2^63-1 and cannot issue the last one.
func TestTheFirstNumberCanBeIssued(t *testing.T) {
	for _, wall := range []int64{1, maxTimeMs} {
		namespace := newNamespace()
		if created, err := newManager(etcd, &testTime{wall: wall}, namespace).initialize(t.Context()); err != nil || !created {
			t.Fatalf("%d: %v, %v", wall, created, err)
		}
		first := number(t, valueOf(t, keysOf(namespace).payload+ownerCounterKey))
		if first != wall || first >= math.MaxInt64 {
			t.Errorf("the first number is %d", first)
		}
	}
	for _, wall := range []int64{-1, 0, maxTimeMs + 1} {
		namespace := newNamespace()
		if _, err := newManager(etcd, &testTime{wall: wall}, namespace).initialize(t.Context()); err == nil {
			t.Errorf("a wall clock of %d ms was accepted", wall)
		}
		if got := count(t, keysOf(namespace).namespace); got != 0 {
			t.Errorf("wrote %d keys", got)
		}
	}
}

// A server that ended before the folder remembered the initialization continues it.
func TestOpenContinuesAnUnrememberedInitialization(t *testing.T) {
	for name, before := range map[string]func(*testing.T, *Manager){
		"before the transaction": func(*testing.T, *Manager) {},
		"after the transaction": func(t *testing.T, m *Manager) {
			if created, err := m.initialize(t.Context()); err != nil || !created {
				t.Fatalf("%v, %v", created, err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			namespace, folder := newNamespace(), &testFolder{}
			before(t, New(etcd, folder, &testTime{wall: startMs}, namespace, zap.NewNop()))
			storeID := valueOf(t, keysOf(namespace).storeID)
			if err := New(etcd, folder, &testTime{wall: startMs + 5000}, namespace, zap.NewNop()).Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !folder.initialized.Load() {
				t.Error("the folder does not remember the initialization")
			}
			if got := valueOf(t, keysOf(namespace).storeID); len(got) != 16 || storeID != "" && got != storeID {
				t.Errorf("the Store ID changed from %x to %x", storeID, got)
			}
		})
	}
}

func TestOpenAgainWritesNothing(t *testing.T) {
	namespace, folder := newNamespace(), &testFolder{}
	if err := New(etcd, folder, &testTime{wall: startMs}, namespace, zap.NewNop()).Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	kv := &hookedKV{KV: etcd, beforeTxn: func(context.Context) { t.Error("sent a transaction") }}
	if err := New(kv, folder, &testTime{wall: startMs}, namespace, zap.NewNop()).Open(t.Context()); err != nil {
		t.Error(err)
	}
}

// 4.3 and draft 6.1: a namespace that lost its content is not initialized again.
func TestOpenRejectsAStoreThatLostItsContent(t *testing.T) {
	for name, lose := range map[string]func(*testing.T, keys){
		"everything": func(t *testing.T, k keys) {
			if _, err := etcd.Txn(t.Context()).Then(clientv3.OpDelete(k.namespace, clientv3.WithPrefix())).Commit(); err != nil {
				t.Fatal(err)
			}
		},
		"the Store time":     func(t *testing.T, k keys) { remove(t, k.clock) },
		"the Store ID":       func(t *testing.T, k keys) { remove(t, k.storeID) },
		"a part of the ID":   func(t *testing.T, k keys) { put(t, k.storeID, "short") },
		"the time's meaning": func(t *testing.T, k keys) { put(t, k.clock, "damaged") },
	} {
		t.Run(name, func(t *testing.T) {
			namespace, folder := newNamespace(), &testFolder{}
			if err := New(etcd, folder, &testTime{wall: startMs}, namespace, zap.NewNop()).Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			lose(t, keysOf(namespace))
			left := count(t, keysOf(namespace).namespace)
			kv := &hookedKV{KV: etcd, beforeTxn: func(context.Context) { t.Error("sent a transaction") }}
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			if err := New(kv, folder, NewSystemTime(), namespace, zap.NewNop()).Open(ctx); !errors.Is(err, ErrLost) {
				t.Errorf("Open returned %v", err)
			}
			if got := count(t, keysOf(namespace).namespace); got != left {
				t.Errorf("%d keys became %d", left, got)
			}
		})
	}
}

// 4.3: records without a Store time are reported and the Store time is not created.
func TestOpenRejectsRecordsWithoutAStoreTime(t *testing.T) {
	for _, prefix := range []func(keys) string{
		func(k keys) string { return k.metadata },
		func(k keys) string { return k.payload },
	} {
		namespace, folder := newNamespace(), &testFolder{}
		put(t, prefix(keysOf(namespace))+"key", "x")
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		if err := New(etcd, folder, NewSystemTime(), namespace, zap.NewNop()).Open(ctx); !errors.Is(err, ErrLost) {
			t.Errorf("Open returned %v", err)
		}
		stop()
		if got := count(t, keysOf(namespace).namespace); got != 1 {
			t.Errorf("the namespace has %d keys", got)
		}
		if folder.initialized.Load() {
			t.Error("the folder remembers an initialization that did not happen")
		}
	}
}

func TestLosingTheStoreTimeWhileRunningEndsTheMaintenance(t *testing.T) {
	for name, lose := range map[string]func(*testing.T, string){
		"deleted": remove,
		"damaged": func(t *testing.T, key string) { put(t, key, "damaged") },
	} {
		t.Run(name, func(t *testing.T) {
			namespace := newNamespace()
			core, logs := observer.New(zap.InfoLevel)
			ended := make(chan error)
			go func() {
				ended <- openAndRun(t.Context(), New(etcd, &testFolder{}, NewSystemTime(), namespace, zap.New(core)))
			}()
			waitFor(t, func() bool { return logs.FilterMessage("ready").Len() == 1 })
			key := keysOf(namespace).clock
			lose(t, key)
			select {
			case err := <-ended:
				if !errors.Is(err, ErrLost) {
					t.Errorf("Run returned %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Run goes on")
			}
			response, err := etcd.Get(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			if len(response.Kvs) == 1 && string(response.Kvs[0].Value) != "damaged" {
				t.Error("the Store time was written again")
			}
		})
	}
}

// Draft 6.2: a failed request does not end the maintenance.
func TestFailedRequestsAreReportedAndTriedAgain(t *testing.T) {
	namespace := newNamespace()
	var failing atomic.Bool
	failing.Store(true)
	kv := &hookedKV{KV: etcd, fail: failing.Load}
	core, logs := observer.New(zap.InfoLevel)
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error)
	go func() { ended <- openAndRun(ctx, New(kv, &testFolder{}, NewSystemTime(), namespace, zap.New(core))) }()
	failures := func() int { return logs.FilterMessageSnippet("trying again").Len() }

	waitFor(t, func() bool { return failures() >= 2 })
	failing.Store(false)
	waitFor(t, func() bool { return logs.FilterMessage("ready").Len() == 1 })
	created := clockOf(t, namespace)
	waitFor(t, func() bool { return clockOf(t, namespace) > created })

	failing.Store(true)
	before := failures()
	waitFor(t, func() bool { return failures() > before })
	failing.Store(false)
	stoppedAt := clockOf(t, namespace)
	waitFor(t, func() bool { return clockOf(t, namespace) > stoppedAt })
	stop()
	if err := <-ended; err != nil {
		t.Error(err)
	}
}

// Draft 6.3: a stop waits for the request already sent and sends no other.
func TestStopWaitsForTheRequestAlreadySent(t *testing.T) {
	namespace := newNamespace()
	setClock(t, namespace, startMs)
	sent, answer := make(chan struct{}), make(chan struct{})
	requests := atomic.Int32{}
	kv := &hookedKV{KV: etcd}
	kv.beforeTxn = func(ctx context.Context) {
		if requests.Add(1) == 1 {
			close(sent)
			<-answer
			if err := ctx.Err(); err != nil {
				t.Errorf("the request already sent was cut short: %v", err)
			}
		}
	}
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error)
	go func() { ended <- newManager(kv, NewSystemTime(), namespace).Run(ctx) }()
	<-sent
	stop()
	select {
	case <-ended:
		t.Fatal("Run did not wait for the answer")
	case <-time.After(200 * time.Millisecond):
	}
	close(answer)
	if err := <-ended; err != nil {
		t.Error(err)
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("sent %d transactions", got)
	}
}

func putRecord(t *testing.T, k keys, key string, m metadata) {
	t.Helper()
	changes := []clientv3.Op{clientv3.OpPut(k.metadata+key, encodeMetadata(m)), clientv3.OpPut(k.payload+key, "")}
	if _, err := etcd.Txn(t.Context()).Then(changes...).Commit(); err != nil {
		t.Fatal(err)
	}
}

func remaining(t *testing.T, prefix string) string {
	t.Helper()
	response, err := etcd.Get(t.Context(), prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, record := range response.Kvs {
		names = append(names, string(record.Key[len(prefix):]))
	}
	return strings.Join(names, " ")
}

func TestCleanupRemovesOnlyExpiredRecords(t *testing.T) {
	namespace := newNamespace()
	k := keysOf(namespace)
	setClock(t, namespace, startMs)
	putRecord(t, k, "a-expired", metadata{expires: true, expiresAtMs: startMs - 1})
	putRecord(t, k, "b-expires-now", metadata{expires: true, expiresAtMs: startMs})
	putRecord(t, k, "c-not-yet", metadata{expires: true, expiresAtMs: startMs + 1})
	putRecord(t, k, "d-durable", metadata{})
	put(t, k.metadata+"e-damaged", "damaged")
	putRecord(t, k, "f-expired", metadata{expires: true, expiresAtMs: 1})
	neighbour := keysOf(namespace + "0")
	putRecord(t, neighbour, "expired", metadata{expires: true, expiresAtMs: 1})

	if err := newManager(etcd, &testTime{wall: startMs}, namespace).cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := remaining(t, k.metadata); got != "c-not-yet d-durable e-damaged" {
		t.Errorf("metadata: %s", got)
	}
	if got := remaining(t, k.payload); got != "c-not-yet d-durable" {
		t.Errorf("payload: %s", got)
	}
	if got := count(t, neighbour.namespace); got != 2 {
		t.Errorf("%d keys of another namespace are left", got)
	}
}

// 8: a record written again after cleanup read it stays.
func TestCleanupKeepsARecordWrittenAgain(t *testing.T) {
	namespace := newNamespace()
	k := keysOf(namespace)
	setClock(t, namespace, startMs)
	putRecord(t, k, "expired", metadata{expires: true, expiresAtMs: 1})
	putRecord(t, k, "renewed", metadata{expires: true, expiresAtMs: 1})
	kv := &hookedKV{KV: etcd}
	reads := 0
	kv.afterGet = func() {
		if reads++; reads == 2 { // The first read is the Store time.
			putRecord(t, k, "renewed", metadata{expires: true, expiresAtMs: startMs + 30_000})
		}
	}
	if err := newManager(kv, &testTime{wall: startMs}, namespace).cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m, p := remaining(t, k.metadata), remaining(t, k.payload); m != "renewed" || p != "renewed" {
		t.Errorf("left metadata %q and payload %q", m, p)
	}
}

func TestCleanupReadsEveryPage(t *testing.T) {
	namespace := newNamespace()
	k := keysOf(namespace)
	setClock(t, namespace, startMs)
	const records = 2*cleanupPage + 1
	var changes []clientv3.Op
	for i := range records {
		m := metadata{expires: true, expiresAtMs: 1}
		if i%cleanupPage == cleanupPage-1 { // The last record of a page stays, so the next page starts after it.
			m = metadata{}
		}
		key := fmt.Sprintf("%05d", i)
		changes = append(changes, clientv3.OpPut(k.metadata+key, encodeMetadata(m)), clientv3.OpPut(k.payload+key, ""))
	}
	for len(changes) > 0 {
		n := min(len(changes), 4096)
		if _, err := etcd.Txn(t.Context()).Then(changes[:n]...).Commit(); err != nil {
			t.Fatal(err)
		}
		changes = changes[n:]
	}
	kv := &hookedKV{KV: etcd}
	reads := 0
	kv.afterGet = func() { reads++ }
	if err := newManager(kv, &testTime{wall: startMs}, namespace).cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reads != 4 {
		t.Errorf("read the Store time and %d pages", reads-1)
	}
	if m, p := remaining(t, k.metadata), remaining(t, k.payload); m != "00999 01999" || p != "00999 01999" {
		t.Errorf("left metadata %q and payload %q", m, p)
	}
}

// hookedKV lets a test act between the requests of the manager.
type hookedKV struct {
	KV
	afterGet  func()
	beforeTxn func(context.Context)
	fail      func() bool
}

func (h *hookedKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if h.fail != nil && h.fail() {
		return nil, errors.New("unavailable")
	}
	response, err := h.KV.Get(ctx, key, opts...)
	if h.afterGet != nil {
		h.afterGet()
	}
	return response, err
}

func (h *hookedKV) Txn(ctx context.Context) clientv3.Txn { return hookedTxn{h.KV.Txn(ctx), ctx, h} }

type hookedTxn struct {
	clientv3.Txn
	ctx context.Context
	kv  *hookedKV
}

func (x hookedTxn) If(conditions ...clientv3.Cmp) clientv3.Txn {
	x.Txn = x.Txn.If(conditions...)
	return x
}

func (x hookedTxn) Then(changes ...clientv3.Op) clientv3.Txn {
	x.Txn = x.Txn.Then(changes...)
	return x
}

func (x hookedTxn) Commit() (*clientv3.TxnResponse, error) {
	if x.kv.fail != nil && x.kv.fail() {
		return nil, errors.New("unavailable")
	}
	if x.kv.beforeTxn != nil {
		x.kv.beforeTxn(x.ctx)
	}
	return x.Txn.Commit()
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !condition(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("not reached in 20 seconds")
		}
	}
}
