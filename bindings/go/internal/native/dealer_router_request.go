// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include "zlink.h"
#include "message_bytes.h"

// Core consumes the attempt array synchronously and retains only the completion
// integer context, never the addresses of the input or output slots.
#cgo noescape go_send_from_messages
#cgo nocallback go_send_from_messages
#cgo noescape go_send_bytes
#cgo nocallback go_send_bytes

static inline zlink_submit_result_t zlink_go_send_with_context(
    void *socket_, zlink_msg_t *parts_, size_t part_count_,
    zlink_send_flags_t flags_, uintptr_t user_context_,
    zlink_completion_id_t *completion_id_out_) {
    return zlink_send(socket_, parts_, part_count_, flags_,
                      (void *)user_context_, completion_id_out_);
}

static inline zlink_submit_result_t zlink_go_send_rid_with_context(
    void *socket_, const zlink_routing_id_t *target_rid_,
    zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
    uintptr_t user_context_, zlink_completion_id_t *completion_id_out_) {
    return zlink_send_rid(socket_, target_rid_, parts_, part_count_, flags_,
                          (void *)user_context_, completion_id_out_);
}

// source_index is zero for prepared Bytes and one-based for Message inputs.
typedef struct {
    zlink_msg_t msg;
    size_t source_index;
} go_send_part_t;

typedef zlink_submit_result_t go_send_result_t;
enum { ZLINK_GO_SEND_INLINE_PARTS = 2 };

static inline void go_submit_attempt(
    void *socket_, const zlink_routing_id_t *target_rid_,
    zlink_msg_t *attempt_, size_t count_, uintptr_t user_context_,
    zlink_completion_id_t *id_out_, zlink_submit_result_t *result_out_,
    uint32_t request_timeout_, int is_request_) {
    if (is_request_) {
        *result_out_ = zlink_request(socket_, target_rid_, attempt_, count_,
            ZLINK_SEND_FLAGS_DONTWAIT, request_timeout_,
            (void *)user_context_, id_out_);
    } else {
        *result_out_ = target_rid_
            ? zlink_go_send_rid_with_context(socket_, target_rid_, attempt_, count_,
                  ZLINK_SEND_FLAGS_DONTWAIT, user_context_, id_out_)
            : zlink_go_send_with_context(socket_, attempt_, count_,
                  ZLINK_SEND_FLAGS_DONTWAIT, user_context_, id_out_);
    }
}

typedef struct {
    const void *data;
    size_t size;
} go_bytes_part_t;

// first and second are byte pointers, not void pointers: cgo checks an
// unsafe.Pointer argument by looking up its heap object on every call, while a
// pointer to pointer-free bytes needs no check.
static inline zlink_config_result_t go_send_bytes(
    void *socket, const zlink_routing_id_t *target,
    const unsigned char *first, size_t first_size,
    const unsigned char *second, size_t second_size,
    const go_bytes_part_t *parts, size_t count, uintptr_t key,
    zlink_completion_id_t *id, zlink_submit_result_t *result,
    uint32_t request_timeout, int is_request) {
    const go_bytes_part_t inline_parts[] = {{first, first_size}, {second, second_size}};
    zlink_msg_t inline_attempt[ZLINK_GO_SEND_INLINE_PARTS];
    zlink_msg_t *attempt = inline_attempt;
    if (count > ZLINK_GO_SEND_INLINE_PARTS) {
        if (count > SIZE_MAX / sizeof(*attempt) ||
            !(attempt = (zlink_msg_t *)malloc(count * sizeof(*attempt)))) {
            errno = ENOMEM;
            return ZLINK_CONFIG_INTERNAL_ERROR;
        }
    } else {
        parts = inline_parts;
    }

    zlink_config_result_t rc = ZLINK_CONFIG_OK;
    for (size_t i = 0; i < count; ++i) {
        rc = go_msg_init_bytes(&attempt[i], parts[i].data, parts[i].size);
        if (rc != ZLINK_CONFIG_OK) {
            const int saved_errno = errno;
            if (i != 0)
                zlink_multipart_close(attempt, i);
            errno = saved_errno;
            break;
        }
    }
    if (rc == ZLINK_CONFIG_OK)
        go_submit_attempt(socket, target, attempt, count, key, id, result,
            request_timeout, is_request);

    const int saved_errno = errno;
    if (attempt != inline_attempt)
        free(attempt);
    errno = saved_errno;
    return rc;
}

static inline zlink_config_result_t go_send_from_sources(
    void *socket_, const zlink_routing_id_t *target_rid_,
    zlink_msg_t *const *sources_, const go_send_part_t *parts_,
    zlink_msg_t *attempt_, size_t count_, uintptr_t user_context_,
    zlink_completion_id_t *id_out_, zlink_submit_result_t *result_out_,
    uint32_t request_timeout_, int is_request_) {
    size_t i = 0;
    zlink_config_result_t rc;
    for (; i < count_; ++i) {
        if (!sources_[i]) {
            attempt_[i] = parts_[i].msg;
            continue;
        }
        rc = zlink_msg_init(&attempt_[i]);
        if (rc != ZLINK_CONFIG_OK)
            goto fail;
        rc = zlink_msg_copy(&attempt_[i], sources_[i]);
        if (rc != ZLINK_CONFIG_OK) {
            ++i;
            goto fail;
        }
    }

    go_submit_attempt(socket_, target_rid_, attempt_, count_, user_context_,
        id_out_, result_out_, request_timeout_, is_request_);
    return ZLINK_CONFIG_OK;

fail: {
        const int saved_errno = errno;
        // Go still owns all prepared Bytes if we never call Core send.
        while (i > 0) {
            --i;
            if (sources_[i])
                zlink_msg_close(&attempt_[i]);
        }
        errno = saved_errno;
        return rc;
    }
}

static inline zlink_config_result_t go_send_from_messages(
    void *socket_, const zlink_routing_id_t *target_rid_,
    go_send_part_t *parts_, size_t count_, uintptr_t user_context_,
    zlink_completion_id_t *id_out_, zlink_submit_result_t *result_out_,
    uint32_t request_timeout_, int is_request_) {
    zlink_msg_t inline_messages[2 * ZLINK_GO_SEND_INLINE_PARTS];
    zlink_msg_t *inline_sources[ZLINK_GO_SEND_INLINE_PARTS];
    zlink_msg_t *messages = inline_messages;
    zlink_msg_t **sources = inline_sources;
    if (count_ > ZLINK_GO_SEND_INLINE_PARTS) {
        const size_t part_size = 2 * sizeof(*messages) + sizeof(*sources);
        if (count_ > SIZE_MAX / part_size ||
            !(messages = (zlink_msg_t *)malloc(count_ * part_size))) {
            errno = ENOMEM;
            return ZLINK_CONFIG_INTERNAL_ERROR;
        }
        sources = (zlink_msg_t **)(messages + 2 * count_);
    }

    // Borrow each distinct source handle for this call. msg_copy can promote
    // it to shared storage, so return the updated handle to its Go owner.
    for (size_t i = 0; i < count_; ++i) {
        const size_t index = parts_[i].source_index;
        sources[i] = index ? &messages[index - 1] : NULL;
        if (index == i + 1)
            messages[i] = parts_[i].msg;
    }
    zlink_config_result_t rc = go_send_from_sources(
        socket_, target_rid_, sources, parts_, messages + count_, count_,
        user_context_, id_out_, result_out_, request_timeout_, is_request_);
    const int saved_errno = errno;
    for (size_t i = 0; i < count_; ++i) {
        if (parts_[i].source_index == i + 1)
            parts_[i].msg = messages[i];
    }
    if (messages != inline_messages)
        free(messages);
    errno = saved_errno;
    return rc;
}

static inline zlink_submit_result_t zlink_go_request_with_context(
    void *socket_, const zlink_routing_id_t *target_rid_,
    zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
    uint32_t timeout_ms_, uintptr_t user_context_,
    zlink_completion_id_t *completion_id_out_) {
    return zlink_request(socket_, target_rid_, parts_, part_count_, flags_,
                         timeout_ms_, (void *)user_context_,
                         completion_id_out_);
}
*/
import "C"

import (
	"context"
	"errors"
	"runtime"
	"time"
	"unsafe"
)

type sendRetryState struct {
	core      *socketCore
	target    RoutingID
	hasTarget bool
	payload   *sendRetryPayload
}

// requestRetryState owns the logical request only after Core refuses the
// initial admission attempt and returns a WRITABLE wait token. Once admitted,
// Core owns the request lifecycle and the entry waits for its normal REQUEST
// completion (reply or timeout).
type requestRetryState struct {
	core      *socketCore
	target    RoutingID
	hasTarget bool
	timeout   uint32
	payload   *sendRetryPayload
}

func newRequestRetryState(
	core *socketCore,
	target *RoutingID,
	timeout uint32,
	parts []requestBuilderPart,
) (*requestRetryState, error) {
	state := &requestRetryState{core: core, timeout: timeout}
	if target != nil {
		state.target = *target
		state.hasTarget = true
	}
	payload, err := newSendRetryPayload(parts)
	state.payload = payload
	return state, err
}

func newSendRetryState(
	core *socketCore,
	target *RoutingID,
	parts []sendBuilderPart,
) (sendRetryState, error) {
	state := sendRetryState{core: core}
	if target != nil {
		state.target = *target
		state.hasTarget = true
	}
	payload, err := newSendRetryPayload(parts)
	state.payload = payload
	return state, err
}

func classifyWritableWait(completionID uint64, err error) (waiting bool, failure error) {
	if completionID == 0 || err == nil {
		return false, err
	}
	var submitErr *SubmitError
	if !errors.As(err, &submitErr) || submitErr.Result != SubmitBackpressured {
		return false, err
	}
	if submitErr.InternalErrno() != int(C.EAGAIN) {
		return false, newSubmitError(SubmitInternalError, int(C.EPROTO))
	}
	return true, nil
}

// attempt returns a wait token, an admission with ID zero, or a submit error.
func (s *sendRetryState) attempt(userContext uintptr) (uint64, error) {
	if s == nil || s.core == nil || s.payload == nil {
		return 0, newSubmitError(SubmitInvalidHandle, int(C.EFAULT))
	}

	var completionID C.zlink_completion_id_t
	var rid *C.zlink_routing_id_t
	if s.hasTarget {
		value := routingIDToC(s.target)
		rid = &value
	}
	err := submitMultipartFromClones(s.payload.owned, false, func(native *C.zlink_msg_t, count C.size_t) error {
		if !s.hasTarget {
			rc, cerr := C.zlink_go_send_with_context(
				s.core.raw(), native, count, C.ZLINK_SEND_FLAGS_DONTWAIT,
				C.uintptr_t(userContext), &completionID)
			return submitErrorFromCall(rc, cerr)
		}
		rc, cerr := C.zlink_go_send_rid_with_context(
			s.core.raw(), rid, native, count, C.ZLINK_SEND_FLAGS_DONTWAIT,
			C.uintptr_t(userContext), &completionID)
		return submitErrorFromCall(rc, cerr)
	})
	return classifySendAttempt(uint64(completionID), err)
}

func classifySendAttempt(id uint64, err error) (uint64, error) {
	waiting, err := classifyWritableWait(id, err)
	if waiting {
		return id, nil
	}
	if err == nil && id != 0 {
		return 0, newSubmitError(SubmitInternalError, int(C.EPROTO))
	}
	return 0, err
}

func (s *requestRetryState) attempt(userContext uintptr) (uint64, error) {
	if s == nil || s.core == nil || s.payload == nil {
		return 0, newSubmitError(SubmitInvalidHandle, int(C.EFAULT))
	}

	var completionID C.zlink_completion_id_t
	var ridPointer *C.zlink_routing_id_t
	if s.hasTarget {
		rid := routingIDToC(s.target)
		ridPointer = &rid
	}
	err := submitMultipartFromClones(s.payload.owned, false, func(native *C.zlink_msg_t, count C.size_t) error {
		rc, cerr := C.zlink_go_request_with_context(
			s.core.raw(), ridPointer, native, count, C.ZLINK_SEND_FLAGS_DONTWAIT,
			C.uint32_t(s.timeout), C.uintptr_t(userContext), &completionID)
		return submitErrorFromCall(rc, cerr)
	})
	return uint64(completionID), err
}

// abandonSendWait ends the caller's wait while Core still owns the wait token.
// The entry stays registered until that token's completion is drained.
func (e *completionEntry) abandonSendWait(err error) {
	e.mu.Lock()
	if !e.publicDone {
		e.err = err
		e.finishAdmittedLocked(err)
		e.publicDone = true
		close(e.done)
	}
	e.mu.Unlock()
}

func (e *completionEntry) attemptSend() bool {
	if e == nil {
		return true
	}
	e.attemptMu.Lock()
	defer e.attemptMu.Unlock()

	e.mu.Lock()
	settled := e.settled
	e.mu.Unlock()
	if settled {
		return true
	}
	if e.send == nil {
		e.finishSend(newSubmitError(SubmitInternalError, int(C.EPROTO)))
		return true
	}

	waitID, err := e.send.attempt(e.handleKey)
	if waitID != 0 {
		e.send.payload.takeSourceOwnership()
		e.publishSendWait(waitID)
		if activateErr := e.setWritableWaiting(true); activateErr != nil {
			// Core already owns the token. Preserve the entry as a tombstone so
			// its cgo context cannot be reused before socket shutdown.
			e.abandonSendWait(activateErr)
			e.send.payload.close()
		}
		return false
	}

	e.setWritableWaiting(false)
	if err == nil {
		e.send.payload.takeSourceOwnership()
	}
	e.send.payload.close()
	e.finishSend(err)
	return true
}

// All-Bytes records are prepared inside the admission call. The existing
// Message path also handles records mixing Message and Bytes.
func hasSendMessages(parts []sendBuilderPart) bool {
	for _, part := range parts {
		if !part.bytes {
			return true
		}
	}
	return false
}

func attemptInitialRecord(
	core *socketCore, target *RoutingID, key uintptr, parts []sendBuilderPart,
	native []C.go_send_part_t, timeout uint32, request C.int,
) (id uint64, submitErr, prepareErr error) {
	var rid *C.zlink_routing_id_t
	if target != nil {
		value := routingIDToC(*target)
		rid = &value
	}
	var completionID C.zlink_completion_id_t
	var result C.go_send_result_t
	var rc C.zlink_config_result_t
	var cerr error
	if native == nil {
		var first, second []byte
		var vector []C.go_bytes_part_t
		if len(parts) <= C.ZLINK_GO_SEND_INLINE_PARTS {
			first = parts[0].data
			if len(parts) == 2 {
				second = parts[1].data
			}
		} else {
			// The vector borrows pinned Go payloads only until the shim returns.
			var pin runtime.Pinner
			defer pin.Unpin()
			vector = make([]C.go_bytes_part_t, len(parts))
			for i, part := range parts {
				if len(part.data) != 0 {
					data := unsafe.SliceData(part.data)
					pin.Pin(data)
					vector[i] = C.go_bytes_part_t{data: unsafe.Pointer(data), size: C.size_t(len(part.data))}
				}
			}
		}
		rc, cerr = C.go_send_bytes(core.raw(), rid,
			(*C.uchar)(unsafe.Pointer(unsafe.SliceData(first))), C.size_t(len(first)),
			(*C.uchar)(unsafe.Pointer(unsafe.SliceData(second))), C.size_t(len(second)),
			unsafe.SliceData(vector), C.size_t(len(parts)), C.uintptr_t(key),
			&completionID, &result, C.uint32_t(timeout), request)
	} else {
		rc, cerr = C.go_send_from_messages(core.raw(), rid, &native[0], C.size_t(len(native)),
			C.uintptr_t(key), &completionID, &result, C.uint32_t(timeout), request)
		for i, part := range parts {
			if native[i].source_index == C.size_t(i+1) {
				part.message.msg = native[i].msg
			}
		}
	}
	if err := configErrorFromCall(rc, cerr); err != nil {
		closeInitialSendBytes(parts, native)
		return 0, nil, err
	}
	return uint64(completionID), submitErrorFromCall(result, cerr), nil
}

func prepareSendMessages(parts []sendBuilderPart, native []C.go_send_part_t) ([]C.go_send_part_t, error) {
	if !hasSendMessages(parts) {
		return nil, nil
	}
	if len(parts) > len(native) {
		native = make([]C.go_send_part_t, len(parts))
	}
	native = native[:len(parts)]
	if err := prepareInitialSendParts(parts, native); err != nil {
		return nil, err
	}
	return native, nil
}

func prepareInitialSendParts(parts []sendBuilderPart, native []C.go_send_part_t) error {
	for i, part := range parts {
		if part.bytes {
			if err := initNativeMessageFromBytes(&native[i].msg, part.data); err != nil {
				closeInitialSendBytes(parts[:i], native)
				return err
			}
			continue
		}
		if err := validateSubmitMessage(part.message); err != nil {
			closeInitialSendBytes(parts[:i], native)
			return err
		}
		// A Message added twice shares one C source slot so msg_copy sees the
		// handle state left by the earlier copy.
		index := C.size_t(i + 1)
		for j := 0; j < i; j++ {
			if !parts[j].bytes && parts[j].message == part.message {
				index = native[j].source_index
				break
			}
		}
		if index == C.size_t(i+1) {
			native[i].msg = part.message.msg
		}
		native[i].source_index = index
	}
	return nil
}

func closeInitialSendBytes(parts []sendBuilderPart, native []C.go_send_part_t) {
	if native == nil {
		return
	}
	for i, part := range parts {
		if part.bytes {
			C.zlink_msg_close(&native[i].msg)
		}
	}
}

func attemptInitialSend(
	core *socketCore,
	target *RoutingID,
	key uintptr,
	parts []sendBuilderPart,
	native []C.go_send_part_t,
) (uint64, error) {
	completionID, submitErr, prepareErr := attemptInitialRecord(core, target, key, parts, native, 0, 0)
	if prepareErr != nil {
		return 0, prepareErr
	}
	id, err := classifySendAttempt(completionID, submitErr)
	if id == 0 {
		closeSendSources(parts, err != nil)
	}
	return id, err
}

func attemptInitialRequest(
	core *socketCore,
	target *RoutingID,
	timeout uint32,
	key uintptr,
	parts []requestBuilderPart,
	native []C.go_send_part_t,
) (uint64, bool, error) {
	completionID, submitErr, prepareErr := attemptInitialRecord(core, target, key, parts, native, timeout, 1)
	if prepareErr != nil {
		closeSendSources(parts, true)
		return 0, false, prepareErr
	}
	waiting, err := classifyWritableWait(completionID, submitErr)
	if waiting {
		return completionID, true, nil
	}
	if err == nil {
		if completionID == 0 {
			err = newSubmitError(SubmitInternalError, int(C.EPROTO))
		}
		closeSendSources(parts, false)
	} else {
		closeSendSources(parts, true)
	}
	if err == nil {
		return completionID, false, nil
	}
	return 0, false, err
}

// stageSendRetry builds the retry staging after a wait token. Tests replace it
// to reach the staging-failure path.
var stageSendRetry = newSendRetryState

var stageRequestRetry = newRequestRetryState

// publishUnstagedSendWait keeps a wait token whose staging could not be built.
// Core still owns the token, so the entry is published without a retry state:
// its WRITABLE settles it through attemptSend's nil-send branch, which never
// resubmits.
func publishUnstagedSendWait(owner *completionOwner, key uintptr, waitID uint64, err error) error {
	entry := newSendCompletionEntry(nil, key)
	entry.attemptMu.Lock()
	_ = owner.publishInitialSendWait(entry, waitID)
	entry.abandonSendWait(err)
	entry.attemptMu.Unlock()
	return err
}

func submitManagedSend(
	ctx context.Context,
	core *socketCore,
	target *RoutingID,
	parts []sendBuilderPart,
	submission *sendSubmission,
) error {
	// The shim is one admission attempt, so cancellation during its copy races with send.
	if err := contextError(ctx); err != nil {
		return err
	}
	if core == nil || core.isClosed() {
		return newSubmitError(SubmitInvalidHandle, int(C.EFAULT))
	}
	if target != nil && target.Size() == 0 {
		return newSubmitError(SubmitInvalidArgument, int(C.EINVAL))
	}

	if len(parts) == 0 {
		return configInvalidArgumentError()
	}
	var inline [C.ZLINK_GO_SEND_INLINE_PARTS]C.go_send_part_t
	native, err := prepareSendMessages(parts, inline[:])
	if err != nil {
		return err
	}
	owner := core.completion
	key := nextCompletionContext()
	owner.mu.Lock()
	if owner.shutdown {
		owner.mu.Unlock()
		closeInitialSendBytes(parts, native)
		closeSendSources(parts, true)
		return newSubmitError(SubmitInvalidState, int(C.ESHUTDOWN))
	}
	if owner.inflightSends == nil {
		owner.inflightSends = make(map[uintptr]*earlyWritableRecord)
	}
	owner.inflightSends[key] = nil
	owner.mu.Unlock()
	waitID, err := attemptInitialSend(core, target, key, parts, native)
	return finishManagedSendAttempt(owner, core, target, key, parts, waitID, err, submission)
}

func finishManagedSendAttempt(
	owner *completionOwner,
	core *socketCore,
	target *RoutingID,
	key uintptr,
	parts []sendBuilderPart,
	waitID uint64,
	err error,
	submission *sendSubmission,
) error {
	if waitID == 0 {
		owner.discardInitialSend(key)
		if err != nil {
			return err
		}
		submission.result = SubmitOK
		submission.entry = nil
		return nil
	}
	// Only a native wait token needs a completion entry. Publication joins any
	// WRITABLE that the public drain received while this call was in flight, so
	// staging is built before the wait is published.
	send, err := stageSendRetry(core, target, parts)
	if err != nil {
		closeSendSources(parts, true)
		return publishUnstagedSendWait(owner, key, waitID, err)
	}
	retry := new(sendRetryState)
	*retry = send
	entry := newSendCompletionEntry(retry, key)
	entry.attemptMu.Lock()
	if err := owner.publishInitialSendWait(entry, waitID); err != nil {
		entry.abandonSendWait(err)
		send.payload.close()
		entry.attemptMu.Unlock()
		return err
	}
	send.payload.takeSourceOwnership()
	entry.attemptMu.Unlock()
	submission.result = SubmitBackpressured
	submission.entry = entry
	return nil
}

func submitCompletionRequest(
	ctx context.Context,
	core *socketCore,
	target *RoutingID,
	timeout time.Duration,
	parts []requestBuilderPart,
) (RequestSubmission, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if core == nil || core.isClosed() {
		return nil, newSubmitError(SubmitInvalidHandle, int(C.EFAULT))
	}
	if target != nil && target.Size() == 0 {
		return nil, newSubmitError(SubmitInvalidArgument, int(C.EINVAL))
	}
	timeoutMillis, err := requestTimeoutValue(timeout)
	if err != nil {
		return nil, err
	}

	entry := newCompletionEntry(completionRequest)
	owner := core.completion
	owner.mu.Lock()
	if registerErr := owner.registerLocked(entry); registerErr != nil {
		owner.mu.Unlock()
		entry.failSubmit()
		return nil, registerErr
	}
	if err := contextError(ctx); err != nil {
		entry.failSubmit()
		delete(owner.entries, entry.handleKey)
		owner.mu.Unlock()
		return nil, err
	}

	// WRITABLE capture joins the initial token publication through the same
	// per-entry attempt lock used for retries. Only the drain owner retries.
	// The owner lock protects only the entry map, so it is released before the
	// native call; the entry lock keeps a drain or shutdown from observing the
	// entry until the token is published.
	entry.attemptMu.Lock()
	owner.mu.Unlock()
	if len(parts) == 0 {
		entry.attemptMu.Unlock()
		entry.failSubmit()
		owner.unregister(entry)
		return nil, configInvalidArgumentError()
	}
	var inline [C.ZLINK_GO_SEND_INLINE_PARTS]C.go_send_part_t
	native, err := prepareSendMessages(parts, inline[:])
	if err != nil {
		entry.attemptMu.Unlock()
		entry.failSubmit()
		owner.unregister(entry)
		return nil, err
	}
	completionID, waiting, err := attemptInitialRequest(core, target, timeoutMillis, entry.handleKey, parts, native)
	if !waiting && err == nil {
		entry.finishAdmitted(nil)
		entry.publish(completionID)
		entry.attemptMu.Unlock()
		return &requestSubmission{result: SubmitOK, entry: entry}, nil
	}
	if waiting {
		retry, snapshotErr := stageRequestRetry(core, target, timeoutMillis, parts)
		entry.request = retry
		entry.publishSendWait(completionID)
		if snapshotErr == nil {
			retry.payload.takeSourceOwnership()
		} else {
			// Core still owns the token. The abandoned entry settles on its
			// WRITABLE through attemptRequest's publicDone branch, never resubmitting.
			closeSendSources(parts, true)
			retry.payload.close()
			entry.abandonSendWait(snapshotErr)
			entry.attemptMu.Unlock()
			return nil, snapshotErr
		}
		owner.mu.Lock()
		entry.writableWaiting = true
		owner.mu.Unlock()
		entry.attemptMu.Unlock()
		return &requestSubmission{result: SubmitBackpressured, entry: entry}, nil
	}

	entry.attemptMu.Unlock()
	entry.failSubmit()
	owner.unregister(entry)
	return nil, err
}

func requestTimeoutValue(timeout time.Duration) (uint32, error) {
	if timeout < 0 {
		return 0, newSubmitError(SubmitInvalidArgument, int(C.EINVAL))
	}
	if timeout == 0 {
		return 0, nil
	}
	millis := timeout / time.Millisecond
	if timeout%time.Millisecond != 0 {
		millis++
	}
	if millis > time.Duration(^uint32(0)) {
		return ^uint32(0), nil
	}
	if millis == 0 {
		return 1, nil
	}
	return uint32(millis), nil
}

func requestWaitActivationError(err error) error {
	var submitErr *SubmitError
	if errors.As(err, &submitErr) && submitErr.Result == SubmitTerminated {
		return newRequestError(RequestTerminated, submitErr.InternalErrno())
	}
	return err
}
