// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include "zlink.h"
*/
import "C"

import (
	"context"
	"sync/atomic"
	"unsafe"
)

type completionOperationKind uint8

var contextTerminatedErrno = int(C.ETERM)

const (
	completionSendRetry completionOperationKind = iota + 1
	completionRequest
)

// A slot reserves a unique opaque context before entering Core. Only a
// pending operation needs an entry. Reuse the slot on immediate SEND success.
type completionSlot struct {
	key    atomic.Uintptr
	entry  atomic.Pointer[completionEntry]
	waiter atomic.Pointer[earlyJoin]
	next   atomic.Pointer[completionSlot]
}

type earlyJoin struct {
	key   uintptr
	ready chan struct{}
}

type completionOwner struct {
	socket      unsafe.Pointer
	slots       [64]completionSlot
	shutdown    atomic.Bool
	publicOwner atomic.Pointer[pollerEntry]
	draining    atomic.Bool
}

func newCompletionOwner(socket unsafe.Pointer) *completionOwner {
	return &completionOwner{socket: socket}
}

func (o *completionOwner) reserve(key uintptr) *completionSlot {
	s := &o.slots[key%uintptr(len(o.slots))]
	for !s.key.CompareAndSwap(0, key) {
		if s.next.Load() == nil {
			s.next.CompareAndSwap(nil, new(completionSlot))
		}
		s = s.next.Load()
	}
	return s
}

func (s *completionSlot) signal(key uintptr) {
	if join := s.waiter.Load(); join != nil && join.key == key && s.waiter.CompareAndSwap(join, nil) {
		close(join.ready)
	}
}

func (s *completionSlot) discard(key uintptr) {
	s.key.Store(0)
	s.signal(key)
}

// The drain is the sole installer. Recheck both the key and publication
// after installing the waiter to cover publication and slot reuse.
func (o *completionOwner) lookup(key uintptr) *completionEntry {
	if key == 0 {
		return nil
	}
	for s := &o.slots[key%uintptr(len(o.slots))]; s != nil; s = s.next.Load() {
		if s.key.Load() != key {
			continue
		}
		e := s.entry.Load()
		if e == nil {
			join := &earlyJoin{key, make(chan struct{})}
			s.waiter.Store(join)
			if s.key.Load() == key && s.entry.Load() == nil {
				<-join.ready
			}
			s.waiter.CompareAndSwap(join, nil)
			e = s.entry.Load()
		}
		if e != nil && e.handleKey == key {
			return e
		}
		return nil
	}
	return nil
}

type attemptPhase uint8

const (
	waitingWritable attemptPhase = iota
	queuedRetry
	submittingRetry
	waitingReply
	finished
)

type attemptState struct {
	phase       attemptPhase
	id          uint64
	cause       error
	terminating bool
}

type completionEntry struct {
	kind               completionOperationKind
	send               *sendRetryState
	request            *requestRetryState
	owner              *completionOwner
	slot               *completionSlot
	handleKey          uintptr
	state              atomic.Pointer[attemptState]
	done, admittedDone chan struct{}
	err, admittedErr   error
	parts              []*Message
	taken              atomic.Bool
}

var completionContextSequence atomic.Uintptr

func nextCompletionContext() uintptr {
	key := completionContextSequence.Add(1)
	if key == 0 {
		panic("zlink: completion context space exhausted")
	}
	return key
}

func newCompletionEntry(kind completionOperationKind) *completionEntry {
	return &completionEntry{kind: kind, handleKey: nextCompletionContext(), done: make(chan struct{}), admittedDone: make(chan struct{})}
}

func (o *completionOwner) register(e *completionEntry) error {
	if o.shutdown.Load() {
		return newSubmitError(SubmitInvalidState, int(C.ESHUTDOWN))
	}
	if o.publicOwner.Load() == nil {
		return newSubmitError(SubmitInvalidState, int(C.EBUSY))
	}
	e.owner = o
	e.slot = o.reserve(e.handleKey)
	return nil
}

func (e *completionEntry) publishState(phase attemptPhase, id uint64) {
	e.state.Store(&attemptState{phase: phase, id: id})
	e.slot.entry.Store(e)
	if e.owner.shutdown.Load() {
		e.shutdown()
	}
	e.slot.signal(e.handleKey)
}

func (e *completionEntry) publish(id uint64) {
	close(e.admittedDone)
	e.publishState(waitingReply, id)
}
func (e *completionEntry) publishSendWait(id uint64) { e.publishState(waitingWritable, id) }

func (e *completionEntry) abandon(id uint64, err error) {
	e.payload().close()
	e.err, e.admittedErr = err, err
	close(e.admittedDone)
	close(e.done)
	e.publishState(finished, id)
}

func (e *completionEntry) retire() {
	if e.slot.entry.CompareAndSwap(e, nil) {
		e.slot.discard(e.handleKey)
	}
}

func (e *completionEntry) payload() *sendRetryPayload {
	if e.request != nil {
		return e.request.payload
	}
	if e.send != nil {
		return e.send.payload
	}
	return nil
}

// The winning transition owns the staging and the public results. A detached
// token retains only its identity until its matching record or shutdown.
func (e *completionEntry) finish(old *attemptState, parts []*Message, err error, retain uint64) bool {
	if !e.state.CompareAndSwap(old, &attemptState{phase: finished, id: retain}) {
		return false
	}
	e.payload().close()
	if old.phase != waitingReply {
		e.admittedErr = err
		close(e.admittedDone)
	}
	e.parts, e.err = parts, err
	close(e.done)
	if retain == 0 || e.owner.shutdown.Load() {
		e.retire()
	}
	return true
}

func (e *completionEntry) shutdown() {
	var err error = newSubmitError(SubmitTerminated, int(C.ESHUTDOWN))
	if e.kind == completionRequest {
		err = newRequestError(RequestTerminated, int(C.ESHUTDOWN))
	}
	e.stop(err, true)
}

func (e *completionEntry) stop(err error, shutdown bool) {
	for {
		old := e.state.Load()
		switch old.phase {
		case finished:
			if shutdown {
				e.retire()
			}
			return
		case submittingRetry:
			next := *old
			if next.cause == nil {
				next.cause = err
			}
			next.terminating = old.terminating || shutdown
			if e.state.CompareAndSwap(old, &next) {
				return
			}
		default:
			var retain uint64
			if !shutdown {
				retain = old.id
			}
			if e.finish(old, nil, err, retain) {
				return
			}
		}
	}
}

func (e *completionEntry) waitAdmitted(ctx context.Context) error {
	select {
	case <-e.admittedDone:
		return e.admittedErr
	default:
	}
	if ctx == nil {
		<-e.admittedDone
	} else {
		select {
		case <-e.admittedDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return e.admittedErr
}

func (e *completionEntry) waitRequest(ctx context.Context) ([]*Message, error) {
	select {
	case <-e.done:
	default:
		if ctx == nil {
			<-e.done
		} else {
			select {
			case <-e.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if !e.taken.CompareAndSwap(false, true) {
		return nil, e.err
	}
	parts := e.parts
	e.parts = nil
	if e.err != nil {
		MultipartClose(parts)
		return nil, e.err
	}
	return parts, nil
}

type completionDrainResult struct{ processed int }

func (o *completionOwner) drain() (completionDrainResult, error) {
	var drained completionDrainResult
	if !o.draining.CompareAndSwap(false, true) {
		return drained, nil
	}
	defer o.draining.Store(false)
	var retries []*completionEntry
	for !o.shutdown.Load() {
		var c C.zlink_completion_t
		c.struct_size = C.uint32_t(C.sizeof_zlink_completion_t)
		result, cerr := C.zlink_completion_recv(o.socket, &c, C.zlink_recv_flags_t(C.ZLINK_RECV_FLAGS_DONTWAIT))
		if result == C.ZLINK_RECV_NO_DATA {
			for _, e := range retries {
				e.retry()
			}
			return drained, nil
		}
		if err := recvErrorFromCall(result, cerr); err != nil {
			for _, e := range retries {
				e.stop(err, true)
			}
			if o.shutdown.Load() {
				return drained, nil
			}
			return drained, err
		}
		key := uintptr(c.user_context)
		c.user_context = nil
		if e := o.consume(&c, key); e != nil {
			retries = append(retries, e)
		}
		drained.processed++
	}
	return drained, nil
}

// Copy the facts needed for settlement before releasing the native record.
// Adopted messages then belong to the winner of finish, or its losing caller.
func (o *completionOwner) consume(c *C.zlink_completion_t, key uintptr) *completionEntry {
	e := o.lookup(key)
	var kind C.zlink_completion_kind_t = c.kind
	var result C.zlink_send_complete_result_t = c.send_result
	id, errno := uint64(c.completion_id), int(c.send_terminal_errno)
	var parts []*Message
	var err error
	if e != nil && kind == C.ZLINK_COMPLETION_REQUEST {
		if result := RequestResult(c.request_result); result != RequestOK {
			err = requestCompletionError(result)
		} else {
			parts, err = adoptCompletionParts(c)
		}
	}
	C.zlink_completion_close(c)
	if e == nil {
		return nil
	}
	old := e.state.Load()
	if old.phase == finished {
		MultipartClose(parts)
		if old.id == id {
			e.retire()
		}
		return nil
	}
	var retain uint64
	switch {
	case old.id == id && old.phase == waitingReply && kind == C.ZLINK_COMPLETION_REQUEST:
	case old.id == id && old.phase == waitingWritable && kind == C.ZLINK_COMPLETION_WRITABLE:
		if result == C.ZLINK_SEND_ADMITTED && errno == 0 {
			if e.state.CompareAndSwap(old, &attemptState{phase: queuedRetry}) {
				return e
			}
			e.retire()
			return nil
		}
		err = sendCompletionError(SendCompleteResult(result), errno)
	default:
		MultipartClose(parts)
		parts = nil
		if old.id != id {
			retain = old.id
		}
		if e.kind == completionRequest {
			err = newRequestError(RequestInternalError, int(C.EPROTO))
		} else {
			err = newSubmitError(SubmitInternalError, int(C.EPROTO))
		}
	}
	if !e.finish(old, parts, err, retain) {
		MultipartClose(parts)
		if retain == 0 {
			e.retire()
		}
	}
	return nil
}

func (e *completionEntry) retry() {
	old := e.state.Load()
	if old.phase != queuedRetry || !e.state.CompareAndSwap(old, &attemptState{phase: submittingRetry}) {
		return
	}
	var id uint64
	var err error
	var waiting bool
	if e.kind == completionRequest {
		id, err = e.request.attempt(e.handleKey)
		waiting, err = classifyWritableWait(id, err)
		if err == nil && id == 0 {
			err = newRequestError(RequestInternalError, int(C.EPROTO))
		}
	} else {
		id, err = e.send.attempt(e.handleKey)
		waiting = id != 0
	}
	if waiting && e.owner.publicOwner.Load() == nil {
		err = newSubmitError(SubmitInvalidState, int(C.EBUSY))
	}
	for {
		active := e.state.Load()
		failure := err
		if failure == nil && (!active.terminating || waiting) {
			failure = active.cause
		}
		if failure != nil || (!waiting && e.kind == completionSendRetry) {
			var retain uint64
			if !active.terminating && (waiting || err == nil && e.kind == completionRequest) {
				retain = id
			}
			if e.finish(active, nil, failure, retain) {
				return
			}
			continue
		}
		if waiting {
			if e.state.CompareAndSwap(active, &attemptState{phase: waitingWritable, id: id}) {
				return
			}
			continue
		}
		// Only the drain can publish a reply. Publish admission before making
		// the reply state visible to shutdown.
		e.payload().close()
		close(e.admittedDone)
		prior := e.state.Swap(&attemptState{phase: waitingReply, id: id})
		if prior.cause != nil {
			e.stop(prior.cause, prior.terminating)
		}
		return
	}
}

func (o *completionOwner) shutdownOwner() {
	if o == nil || o.shutdown.Swap(true) {
		return
	}
	for i := range o.slots {
		for s := &o.slots[i]; s != nil; s = s.next.Load() {
			if e := s.entry.Load(); e != nil {
				e.shutdown()
			}
		}
	}
}
func sendCompletionError(sendResult SendCompleteResult, terminalErrno int) error {
	var result SubmitResult
	var nativeErrno int
	switch sendResult {
	case SendNotFound:
		result = SubmitNotFound
		nativeErrno = terminalErrno
	case SendNotConnected:
		result = SubmitNotConnected
		nativeErrno = terminalErrno
	default:
		result = SubmitInternalError
		nativeErrno = int(C.EPROTO)
	}
	return newSubmitError(result, nativeErrno)
}

func adoptCompletionParts(completion *C.zlink_completion_t) ([]*Message, error) {
	count := int(completion.reply_part_count)
	if count == 0 || completion.reply_parts == nil {
		return nil, nil
	}
	raw := unsafe.Slice(completion.reply_parts, count)
	parts := make([]*Message, 0, count)
	for i := range raw {
		message := &Message{}
		nativeResult0, nativeErr0 := C.zlink_msg_adopt(&message.msg, &raw[i])
		if err := configErrorFromCall(nativeResult0, nativeErr0); err != nil {
			MultipartClose(parts)
			return nil, err
		}
		parts = append(parts, message)
	}
	return parts, nil
}
