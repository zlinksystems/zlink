// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include "zlink.h"

typedef struct {
    int count;
    zlink_config_result_t result;
    int native_errno;
} zlink_go_poller_wait_result;

static inline zlink_go_poller_wait_result zlink_go_poller_wait(
    void *poller, zlink_poller_event_t *events, int capacity, long timeout) {
    zlink_go_poller_wait_result out = {0, ZLINK_CONFIG_OK, 0};
    out.count = zlink_poller_wait(poller, events, capacity, timeout, &out.result);
    if (out.count < 0)
        out.native_errno = zlink_errno();
    return out;
}

static inline zlink_config_result_t zlink_go_poller_add_slot(
    void *poller_, void *socket_, uintptr_t slot_, short events_) {
    return zlink_poller_add(poller_, socket_, (void *)slot_, events_);
}

static inline zlink_config_result_t zlink_go_poller_add_fd_slot(
    void *poller_, zlink_fd_t fd_, uintptr_t slot_, short events_) {
    return zlink_poller_add_fd(poller_, fd_, (void *)slot_, events_);
}

static inline zlink_config_result_t zlink_go_poller_add_timer_slot(
    void *poller_, void *timer_, uintptr_t slot_) {
    return zlink_poller_add_timer(poller_, timer_, (void *)slot_);
}
*/
import "C"

import (
	"runtime"
	"slices"
	"sync/atomic"
	"time"
	"unsafe"
	"zlink.systems/zlink/contracts"
)

type PollEventFlag = contracts.PollEventFlag
type PollSourceKind = contracts.PollSourceKind

type PollItem struct {
	Socket  SocketTarget
	Fd      int
	Events  PollEventFlag
	REvents PollEventFlag
}

type PollEvent struct {
	SourceKind PollSourceKind
	socket     uintptr
	Fd         int
	timer      uintptr
	Slot       uintptr
	Revents    PollEventFlag
}

// The registration identity survives interest changes. A delayed remove
// retires only this item, even when the same handle has been added again.
type pollerEntry struct {
	socket   SocketTarget
	raw      unsafe.Pointer
	timer    *Timer
	owner    *completionOwner
	issued   atomic.Uint64
	interest atomic.Uint64
}

// The low bit records PollCompletion. The upper bits order successful
// changes to this registration. Failed calls never publish their ticket.
const (
	watchingCompletion  uint64 = 1
	removedRegistration uint64 = ^uint64(0)
)

func (e *pollerEntry) setInterest(events PollEventFlag, ticket uint64) {
	if e == nil || e.owner == nil {
		return
	}
	state := ticket
	if events&PollCompletion != 0 {
		state |= watchingCompletion
	}
	for {
		old := e.interest.Load()
		if old >= state {
			return
		}
		if e.interest.CompareAndSwap(old, state) {
			break
		}
	}
	// Recheck after installing the owner. Remove may have detached this
	// registration while the previous owner pointer was still nil.
	for {
		prior := e.owner.publicOwner.Load()
		current := e.interest.Load()
		if current == removedRegistration || current&watchingCompletion == 0 {
			if prior != e {
				return
			}
			if e.owner.publicOwner.CompareAndSwap(e, nil) && e.interest.Load() == current {
				return
			}
		} else if e.owner.publicOwner.CompareAndSwap(prior, e) && e.interest.Load() == current {
			return
		}
	}
}

func (e *pollerEntry) detach() {
	if e.owner != nil {
		e.interest.Store(removedRegistration)
		e.owner.publicOwner.CompareAndSwap(e, nil)
	}
}

type completionOwnerTarget interface{ completionDrainOwner() *completionOwner }

func completionOwnerOf(socket SocketTarget) *completionOwner {
	if target, ok := socket.(completionOwnerTarget); ok {
		return target.completionDrainOwner()
	}
	return nil
}

type pollerSnapshot []*pollerEntry

var closedRegistrations pollerSnapshot

func (s pollerSnapshot) find(raw unsafe.Pointer, timer bool) *pollerEntry {
	var pending *pollerEntry
	for i := len(s) - 1; i >= 0; i-- {
		e := s[i]
		if e.raw != raw || (e.timer != nil) != timer {
			continue
		}
		if e.interest.Load() != 0 {
			return e
		}
		pending = e
	}
	return pending
}

type pollerScratch struct {
	events []C.zlink_poller_event_t
	slots  []uintptr
}

type Poller struct {
	handle  unsafe.Pointer
	users   atomic.Uint64
	closing closeGroup
	entries atomic.Pointer[pollerSnapshot]
	scratch atomic.Pointer[pollerScratch]
}

// Core identifies a poller by address. Calls arriving during native destroy
// must still reach Core. Prevent a new poller from reusing that address until
// these calls have returned. Only creation and destruction participate.
var pollerLifetimes atomic.Int64

func NewPoller() (*Poller, error) {
	for {
		n := pollerLifetimes.Load()
		if n >= 0 && pollerLifetimes.CompareAndSwap(n, n+1) {
			break
		}
		runtime.Gosched()
	}
	h, cerr := C.zlink_poller_new()
	pollerLifetimes.Add(-1)
	if h == nil {
		return nil, configErrorFromErrno(cgoErrno(cerr))
	}
	p := &Poller{handle: h}
	p.entries.Store(&pollerSnapshot{})
	return p, nil
}

// The low word counts short calls, including a nonblocking Wait. Only a
// potentially blocking Wait needs a Core probe during shutdown.
const (
	shortCall    uint64 = 1
	blockingWait uint64 = 1 << 32
)

func (p *Poller) enter(kind uint64) (unsafe.Pointer, pollerSnapshot) {
	if p == nil || p.handle == nil {
		return nil, nil
	}
	p.users.Add(kind)
	entries := p.entries.Load()
	if entries == &closedRegistrations {
		p.users.Add(-kind)
		return nil, nil
	}
	return p.handle, *entries
}

func (p *Poller) leave(handle unsafe.Pointer, kind uint64) {
	if handle != nil {
		p.users.Add(-kind)
	}
}

func (p *Poller) Close() error {
	if p == nil || p.handle == nil {
		return nil
	}
	return p.closing.run(p.destroy)
}

func (p *Poller) destroy() error {
	for {
		users := p.users.Load()
		ready := users == 0
		if users == blockingWait {
			var result C.zlink_config_result_t
			C.zlink_poller_size(p.handle, &result)
			ready = result == C.ZLINK_CONFIG_BUSY
		}
		n := pollerLifetimes.Load()
		if ready && n <= 0 && pollerLifetimes.CompareAndSwap(n, n-1) {
			if p.users.Load() == users {
				break
			}
			pollerLifetimes.Add(1)
		}
		runtime.Gosched()
	}
	defer pollerLifetimes.Add(1)
	h := p.handle
	rc, cerr := C.zlink_poller_destroy(&h)
	if err := closeErrorFromCall(rc, cerr); err != nil {
		return err
	}
	for _, e := range *p.entries.Swap(&closedRegistrations) {
		e.detach()
	}
	for p.users.Load() != 0 {
		runtime.Gosched()
	}
	return nil
}

func (p *Poller) update(e *pollerEntry, add bool) {
	if p == nil || p.handle == nil || e == nil {
		return
	}
	if !add {
		e.detach()
	}
	for {
		old := p.entries.Load()
		if old == &closedRegistrations {
			e.detach()
			return
		}
		var next pollerSnapshot
		if add {
			next = append(slices.Clip(*old), e)
		} else {
			i := slices.Index(*old, e)
			if i < 0 {
				return
			}
			next = slices.Delete(slices.Clone(*old), i, i+1)
		}
		if p.entries.CompareAndSwap(old, &next) {
			return
		}
	}
}

func (p *Poller) Size() (int, error) {
	handle, _ := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	var result C.zlink_config_result_t
	size, cerr := C.zlink_poller_size(handle, &result)
	if size < 0 {
		return 0, configErrorFromCall(result, cerr)
	}
	return int(size), nil
}

// AddMonitor registers a borrowed socket monitor with a caller slot. Core
// validates the readiness mask. After Wait, drain monitor.Recv(RecvFlagsDontWait)
// until RecvError.Result is RecvNoData.
// Remove the monitor before closing it. This is an alias of AddSocket.
func (p *Poller) AddMonitor(monitor *SocketMonitor, events PollEventFlag, slot uintptr) error {
	return p.AddSocket(monitor, events, slot)
}

// ModifyMonitor changes a monitor's interest; it is an alias of ModifySocket.
func (p *Poller) ModifyMonitor(monitor *SocketMonitor, events PollEventFlag) error {
	return p.ModifySocket(monitor, events)
}

// RemoveMonitor unregisters a borrowed monitor; it is an alias of RemoveSocket.
func (p *Poller) RemoveMonitor(monitor *SocketMonitor) error {
	return p.RemoveSocket(monitor)
}

// AddSocket registers a socket or *SocketMonitor.
func (p *Poller) AddSocket(socket SocketTarget, events PollEventFlag, slot uintptr) error {
	raw, err := socketHandle(socket)
	if err != nil {
		return err
	}
	handle, _ := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	e := &pollerEntry{raw: raw, socket: socket, owner: completionOwnerOf(socket)}
	ticket := e.issued.Add(2)
	p.update(e, true)
	rc, cerr := C.zlink_go_poller_add_slot(handle, raw, C.uintptr_t(slot), C.short(events))
	if err = configErrorFromCall(rc, cerr); err != nil {
		p.update(e, false)
		return err
	}
	e.setInterest(events, ticket)
	return nil
}

func (p *Poller) ModifySocket(socket SocketTarget, events PollEventFlag) error {
	raw, err := socketHandle(socket)
	if err != nil {
		return err
	}
	handle, snapshot := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	e := snapshot.find(raw, false)
	var ticket uint64
	if e != nil {
		ticket = e.issued.Add(2)
	}
	rc, cerr := C.zlink_poller_modify(handle, raw, C.short(events))
	if err = configErrorFromCall(rc, cerr); err != nil {
		return err
	}
	e.setInterest(events, ticket)
	return nil
}

func (p *Poller) RemoveSocket(socket SocketTarget) error {
	raw, err := socketHandle(socket)
	if err != nil {
		return err
	}
	handle, snapshot := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	e := snapshot.find(raw, false)
	rc, cerr := C.zlink_poller_remove(handle, raw)
	if err = configErrorFromCall(rc, cerr); err != nil {
		return err
	}
	p.update(e, false)
	return nil
}

func (p *Poller) AddFd(fd int, events PollEventFlag, slot uintptr) error {
	handle, _ := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	rc, cerr := C.zlink_go_poller_add_fd_slot(handle, C.zlink_fd_t(fd), C.uintptr_t(slot), C.short(events))
	return configErrorFromCall(rc, cerr)
}
func (p *Poller) ModifyFd(fd int, events PollEventFlag) error {
	handle, _ := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	rc, cerr := C.zlink_poller_modify_fd(handle, C.zlink_fd_t(fd), C.short(events))
	return configErrorFromCall(rc, cerr)
}
func (p *Poller) RemoveFd(fd int) error {
	handle, _ := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	rc, cerr := C.zlink_poller_remove_fd(handle, C.zlink_fd_t(fd))
	return configErrorFromCall(rc, cerr)
}

func (p *Poller) AddTimer(timer *Timer, slot uintptr) error {
	handle, _ := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	if timer == nil || timer.closed || timer.handle == nil {
		return newConfigError(ConfigInvalidHandle, int(C.EFAULT))
	}
	e := &pollerEntry{timer: timer, raw: timer.handle}
	p.update(e, true)
	rc, cerr := C.zlink_go_poller_add_timer_slot(handle, timer.handle, C.uintptr_t(slot))
	if err := configErrorFromCall(rc, cerr); err != nil {
		p.update(e, false)
		return err
	}
	return nil
}
func (p *Poller) RemoveTimer(timer *Timer) error {
	handle, snapshot := p.enter(shortCall)
	defer p.leave(handle, shortCall)
	if timer == nil || timer.handle == nil {
		return newConfigError(ConfigInvalidHandle, int(C.EFAULT))
	}
	e := snapshot.find(timer.handle, true)
	rc, cerr := C.zlink_poller_remove_timer(handle, timer.handle)
	if err := configErrorFromCall(rc, cerr); err != nil {
		return err
	}
	p.update(e, false)
	return nil
}

func (p *Poller) Wait(events []PollEvent, timeout time.Duration) (int, error) {
	ms, err := durationToMillis(timeout)
	if err != nil {
		return 0, err
	}
	kind := shortCall
	if ms != 0 {
		kind = blockingWait
	}
	handle, snapshot := p.enter(kind)
	if handle == nil {
		_, code, errno := nativePollerWait(nil, nil, len(events), int64(ms))
		return 0, newConfigError(code, errno)
	}
	scratch := p.scratch.Swap(nil)
	if scratch == nil || cap(scratch.events) < len(events) {
		scratch = &pollerScratch{events: make([]C.zlink_poller_event_t, len(events)), slots: make([]uintptr, len(events))}
	}
	defer p.scratch.CompareAndSwap(nil, scratch)
	nativeEvents := scratch.events[:len(events)]
	count, code, errno := nativePollerWait(handle, unsafe.SliceData(nativeEvents), len(events), int64(ms))
	p.leave(handle, kind)
	if count < 0 {
		return 0, newConfigError(code, errno)
	}
	for i := 0; i < count; i++ {
		scratch.slots[i] = uintptr(nativeEvents[i].user_data)
		nativeEvents[i].user_data = nil
	}
	out := 0
	for i := 0; i < count; i++ {
		event := nativeEvents[i]
		revents := PollEventFlag(event.events)
		if PollSourceKind(event.source_kind) == PollSourceSocket && revents&PollCompletion != 0 {
			revents &^= PollCompletion
			e := snapshot.find(event.socket, false)
			if e == nil {
				e = p.entries.Load().find(event.socket, false)
			}
			if e != nil && e.owner != nil {
				drained, err := e.owner.drain()
				if err != nil {
					return 0, err
				}
				if drained.processed > 0 {
					revents |= PollCompletion
				}
			}
		}
		if revents == 0 {
			continue
		}
		events[out] = PollEvent{SourceKind: PollSourceKind(event.source_kind), Fd: int(event.fd), Slot: scratch.slots[i], Revents: revents}
		out++
	}
	return out, nil
}

func Poll(items []PollItem, timeout time.Duration) (int, error) {
	var errCode C.zlink_config_result_t
	ms, err := durationToMillis(timeout)
	if err != nil {
		return 0, err
	}
	var rawItems *C.zlink_pollitem_t
	var converted []C.zlink_pollitem_t
	if len(items) > 0 {
		converted = make([]C.zlink_pollitem_t, len(items))
		for i, item := range items {
			if item.Socket != nil {
				converted[i].socket = item.Socket.raw()
			}
			converted[i].fd = C.zlink_fd_t(item.Fd)
			converted[i].events = C.short(item.Events)
		}
		rawItems = &converted[0]
	}
	count, cerr := C.zlink_poll(rawItems, C.int(len(converted)), C.long(ms), &errCode)
	if count < 0 {
		return 0, newConfigError(ConfigResult(errCode), cgoErrno(cerr))
	}
	for i := range items {
		items[i].REvents = PollEventFlag(converted[i].revents)
	}
	return int(count), nil
}

// nativePollerWait captures the thread-local error before cgo can resume Go on
// another OS thread. Both public and runtime polling use this boundary.
func nativePollerWait(poller unsafe.Pointer, events *C.zlink_poller_event_t, capacity int, timeout int64) (int, ConfigResult, int) {
	result := C.zlink_go_poller_wait(poller, events, C.int(capacity), C.long(timeout))
	return int(result.count), ConfigResult(result.result), int(result.native_errno)
}
