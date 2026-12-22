// Package store keeps a Location Store namespace usable: it initializes the namespace once,
// advances its Store time and removes expired records (etcd spec §4.2, §4.3 and §8).
package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	checkInterval    = time.Second      // §4.2: the Store time must stay unchanged this long before a write
	maxStepMs        = 1000             // §4.2: most measured time one write adds
	catchUpMs        = 10               // §4.2: extra time one write adds while behind the wall clock
	cleanupInterval  = 60 * time.Second // §8
	cleanupPage      = 1000             // §8
	retryInterval    = time.Second
	operationTimeout = 5 * time.Second
)

// ErrLost means that an initialized namespace no longer has its content. It must not be initialized again.
var ErrLost = errors.New("the store has lost its content")

// KV is the part of clientv3.KV that the manager uses. Reads must be linearizable.
type KV interface {
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
	Txn(ctx context.Context) clientv3.Txn
}

// Folder remembers whether the namespace of this data folder was ever initialized.
type Folder interface {
	Initialized() (bool, error)
	SetInitialized() error
}

// Time is the clock of this computer.
type Time interface {
	Monotonic() time.Duration
	Wall() time.Time
	Sleep(ctx context.Context, d time.Duration)
}

// Manager manages one namespace.
type Manager struct {
	kv     KV
	folder Folder
	time   Time
	keys   keys
	log    *zap.Logger
}

// New returns the manager of namespace.
func New(kv KV, folder Folder, time Time, namespace string, log *zap.Logger) *Manager {
	return &Manager{kv: kv, folder: folder, time: time, keys: keysOf(namespace), log: log}
}

// Open initializes the namespace unless the folder remembers that this was done, and checks it.
// It reports a failed request and tries again until ctx ends. It returns an error only when the store
// has lost its content.
func (m *Manager) Open(ctx context.Context) error {
	return m.attempt(ctx, m.open)
}

// Run manages an open namespace until ctx ends and then waits for the request it has already sent.
// It reports a failed request and tries again. It returns an error only when the Store time is
// missing or damaged.
func (m *Manager) Run(ctx context.Context) error {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var tasks sync.WaitGroup
	tasks.Go(func() {
		var seen *reading
		stop(m.repeat(ctx, 0, func(ctx context.Context) (err error) {
			seen, err = m.advance(ctx, seen)
			return err
		}))
	})
	tasks.Go(func() { stop(m.repeat(ctx, cleanupInterval, m.cleanup)) })
	tasks.Wait()
	if cause := context.Cause(ctx); errors.Is(cause, ErrLost) {
		return cause
	}
	return nil
}

// repeat completes action over and over, with pause in between, until ctx ends or the store is lost.
func (m *Manager) repeat(ctx context.Context, pause time.Duration, action func(context.Context) error) error {
	for ctx.Err() == nil {
		if err := m.attempt(ctx, action); err != nil {
			return err
		}
		m.time.Sleep(ctx, pause)
	}
	return nil
}

// attempt tries action until it succeeds, ctx ends or the store is lost.
func (m *Manager) attempt(ctx context.Context, action func(context.Context) error) error {
	for ctx.Err() == nil {
		err := action(ctx)
		if err == nil || errors.Is(err, ErrLost) {
			return err
		}
		if ctx.Err() == nil {
			m.log.Error("store maintenance failed, trying again", zap.Error(err))
			m.time.Sleep(ctx, retryInterval)
		}
	}
	return nil
}

func (m *Manager) open(ctx context.Context) error {
	initialized, err := m.folder.Initialized()
	if err != nil {
		return err
	}
	if !initialized {
		created, err := m.initialize(ctx)
		if err != nil {
			return err
		}
		if created {
			m.log.Info("initialized a new namespace")
		}
	}
	if err := m.check(ctx); err != nil {
		return err
	}
	if err := m.folder.SetInitialized(); err != nil {
		return err
	}
	m.log.Info("ready")
	return nil
}

// initialize writes the first content of the namespace only if it has no key at all (§4.3). The numbers
// start at the current time, so they are higher than those of a store that was lost before.
func (m *Manager) initialize(ctx context.Context) (created bool, err error) {
	now := m.time.Wall().UnixMilli()
	clock, err := encodeClock(now)
	if err != nil {
		return false, err
	}
	first, err := encodeCounter(now)
	if err != nil {
		return false, err
	}
	storeID := make([]byte, storeIDBytes)
	rand.Read(storeID)
	changes := []clientv3.Op{clientv3.OpPut(m.keys.clock, clock), clientv3.OpPut(m.keys.storeID, string(storeID))}
	for _, key := range []string{generationFloorKey, ownerCounterKey} {
		changes = append(changes,
			clientv3.OpPut(m.keys.metadata+key, encodeMetadata(metadata{payloadLength: uint32(len(first))})),
			clientv3.OpPut(m.keys.payload+key, first))
	}
	empty := clientv3.Compare(clientv3.Version(m.keys.namespace), "=", 0).WithPrefix()
	return m.commit(ctx, empty, changes...)
}

// check finds out whether the namespace still has what initialize wrote for the server itself.
func (m *Manager) check(ctx context.Context) error {
	if _, err := m.readClock(ctx); err != nil {
		return err
	}
	storeID, err := m.get(ctx, m.keys.storeID)
	if err != nil {
		return err
	}
	if len(storeID.Kvs) == 0 || len(storeID.Kvs[0].Value) != storeIDBytes {
		return fmt.Errorf("%w: the Store ID is missing or damaged", ErrLost)
	}
	return nil
}

// reading is the Store time as read at a monotonic time of this computer.
type reading struct {
	value    int64
	revision int64
	at       time.Duration
}

// advance does one round of §4.2. It continues from seen, or from a new reading when seen is nil,
// and returns the reading that the next round continues from.
func (m *Manager) advance(ctx context.Context, seen *reading) (*reading, error) {
	if seen == nil {
		var err error
		if seen, err = m.readClock(ctx); err != nil {
			return nil, err
		}
	}
	m.time.Sleep(ctx, checkInterval)
	next, err := m.readClock(ctx)
	if err != nil {
		return nil, err
	}
	if next.revision != seen.revision {
		return next, nil // Another process advanced it.
	}
	elapsed := m.time.Monotonic() - seen.at
	clock, err := encodeClock(seen.value + step(seen.value, elapsed.Milliseconds(), m.time.Wall().UnixMilli()))
	if err != nil {
		return nil, err
	}
	unchanged := clientv3.Compare(clientv3.ModRevision(m.keys.clock), "=", seen.revision)
	_, err = m.commit(ctx, unchanged, clientv3.OpPut(m.keys.clock, clock))
	return nil, err
}

// step returns the milliseconds to add to clock. Its limit is what keeps the Store time from running
// ahead of real time, however long this process was stopped and wherever the wall clock is.
func step(clock, elapsedMs, wallMs int64) int64 {
	add := min(elapsedMs, maxStepMs)
	if wallMs > clock+add {
		add = min(add+catchUpMs, wallMs-clock)
	}
	return add
}

// cleanup removes every record that has expired by the Store time (§8).
func (m *Manager) cleanup(ctx context.Context) error {
	clock, err := m.readClock(ctx)
	if err != nil {
		return err
	}
	from, end := m.keys.metadata, clientv3.GetPrefixRangeEnd(m.keys.metadata)
	for {
		page, err := m.get(ctx, from, clientv3.WithRange(end), clientv3.WithLimit(cleanupPage))
		if err != nil {
			return err
		}
		for _, record := range page.Kvs {
			metadata, err := decodeMetadata(record.Value)
			if err != nil {
				m.log.Error("skipped a record during cleanup", zap.Error(err))
				continue
			}
			if !metadata.expires || metadata.expiresAtMs > clock.value {
				continue
			}
			key := string(record.Key)
			unchanged := clientv3.Compare(clientv3.ModRevision(key), "=", record.ModRevision)
			payload := m.keys.payload + key[len(m.keys.metadata):]
			if _, err := m.commit(ctx, unchanged, clientv3.OpDelete(key), clientv3.OpDelete(payload)); err != nil {
				return err
			}
		}
		if !page.More {
			return nil
		}
		from = string(page.Kvs[len(page.Kvs)-1].Key) + "\x00"
	}
}

func (m *Manager) readClock(ctx context.Context) (*reading, error) {
	response, err := m.get(ctx, m.keys.clock)
	if err != nil {
		return nil, err
	}
	at := m.time.Monotonic()
	if len(response.Kvs) == 0 {
		return nil, fmt.Errorf("%w: the Store time is missing", ErrLost)
	}
	value, err := decodeClock(response.Kvs[0].Value)
	if err != nil {
		return nil, err
	}
	return &reading{value: value, revision: response.Kvs[0].ModRevision, at: at}, nil
}

func (m *Manager) get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	operation, done, err := begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	return m.kv.Get(operation, key, opts...)
}

// commit applies changes in one transaction if condition holds, and reports whether it did.
func (m *Manager) commit(ctx context.Context, condition clientv3.Cmp, changes ...clientv3.Op) (bool, error) {
	operation, done, err := begin(ctx)
	if err != nil {
		return false, err
	}
	defer done()
	response, err := m.kv.Txn(operation).If(condition).Then(changes...).Commit()
	if err != nil {
		return false, err
	}
	return response.Succeeded, nil
}

// begin refuses a new request once ctx has ended. A request that has begun is not cut short by ctx.
func begin(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	operation, done := context.WithTimeout(context.WithoutCancel(ctx), operationTimeout)
	return operation, done, nil
}
