// SPDX-License-Identifier: MPL-2.0

package native

import (
	"context"
	"time"
)

type SendOp interface {
	Message(*Message) SendSubmitOp
	MoveMessage(*Message) SendSubmitOp
	Bytes([]byte) SendSubmitOp
}

type SendSubmitOp interface {
	Message(*Message) SendSubmitOp
	MoveMessage(*Message) SendSubmitOp
	Bytes([]byte) SendSubmitOp
	Submit(context.Context) (SendSubmission, error)
}

type SendSubmission interface {
	Result() SubmitResult
	Admitted(context.Context) error
}

type RequestOp interface {
	Message(*Message) RequestSubmitOp
	Bytes([]byte) RequestSubmitOp
}

type RequestSubmitOp interface {
	Message(*Message) RequestSubmitOp
	Bytes([]byte) RequestSubmitOp
	Timeout(time.Duration) RequestSubmitOp
	Submit(context.Context) (RequestSubmission, error)
}

type RequestSubmission interface {
	Result() SubmitResult
	Admitted(context.Context) error
	Reply(context.Context) ([]*Message, error)
}

type ReplyOp interface {
	Message(*Message) ReplySubmitOp
}

type ReplySubmitOp interface {
	Message(*Message) ReplySubmitOp
	Submit(context.Context) error
}

type PublishOp interface {
	Message(*Message) PublishSubmitOp
	MoveMessage(*Message) PublishSubmitOp
	Bytes([]byte) PublishSubmitOp
}

type PublishSubmitOp interface {
	Message(*Message) PublishSubmitOp
	MoveMessage(*Message) PublishSubmitOp
	Bytes([]byte) PublishSubmitOp
	Flags(SendFlags) PublishSubmitOp
	Submit(context.Context) (bool, error)
}

type sendBuilderPart struct {
	message *Message
	data    []byte
	move    bool
	bytes   bool
}

type sendBuilder struct {
	first [2]sendBuilderPart
	parts []sendBuilderPart
	count int
	submitOnce
	submit     func(context.Context, []sendBuilderPart) (SendSubmission, error)
	core       *socketCore
	target     RoutingID
	routed     bool
	submission sendSubmission
}

func newSendBuilder(submit func(context.Context, []sendBuilderPart) (SendSubmission, error)) SendOp {
	return &sendBuilder{submit: submit}
}

func newManagedSendBuilder(core *socketCore, target *RoutingID) SendOp {
	b := &sendBuilder{core: core}
	if target != nil {
		b.target = *target
		b.routed = true
	}
	return b
}

func (b *sendBuilder) Message(message *Message) SendSubmitOp {
	b.append(sendBuilderPart{message: message})
	return b
}

func (b *sendBuilder) MoveMessage(message *Message) SendSubmitOp {
	b.append(sendBuilderPart{message: message, move: true})
	return b
}

func (b *sendBuilder) Bytes(data []byte) SendSubmitOp {
	b.append(sendBuilderPart{data: data, bytes: true})
	return b
}

func (b *sendBuilder) append(part sendBuilderPart) {
	if b.count < len(b.first) {
		b.first[b.count] = part
		b.count++
		return
	}
	if b.count == len(b.first) {
		b.parts = append(b.parts, b.first[:]...)
	}
	b.parts = append(b.parts, part)
	b.count++
}

func (b *sendBuilder) builderParts() []sendBuilderPart {
	if b.count <= len(b.first) {
		return b.first[:b.count]
	}
	return b.parts
}

func (b *sendBuilder) Submit(ctx context.Context) (SendSubmission, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if b.count == 0 {
		return nil, configInvalidArgumentError()
	}
	if err := b.markSubmitted(); err != nil {
		return nil, err
	}
	parts := b.builderParts()
	if b.submit != nil {
		return b.submit(ctx, parts)
	}
	if b.routed {
		if err := submitManagedSend(ctx, b.core, &b.target, parts, &b.submission); err != nil {
			return nil, err
		}
		return b, nil
	}
	if err := submitManagedSend(ctx, b.core, nil, parts, &b.submission); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *sendBuilder) Result() SubmitResult { return b.submission.Result() }

func (b *sendBuilder) Admitted(ctx context.Context) error {
	return b.submission.Admitted(ctx)
}

type sendSubmission struct {
	result SubmitResult
	entry  *completionEntry
}

func (s *sendSubmission) Result() SubmitResult { return s.result }

func (s *sendSubmission) Admitted(ctx context.Context) error {
	if s.entry == nil {
		return nil
	}
	return s.entry.waitAdmitted(ctx)
}

type publishBuilder struct {
	first [1]sendBuilderPart
	parts []sendBuilderPart
	count int
	flags SendFlags
	submitOnce
	submit func([]sendBuilderPart, SendFlags) error
}

func newPublishBuilder(submit func([]sendBuilderPart, SendFlags) error) PublishOp {
	return &publishBuilder{submit: submit}
}

func (b *publishBuilder) Message(message *Message) PublishSubmitOp {
	b.append(sendBuilderPart{message: message})
	return b
}

func (b *publishBuilder) MoveMessage(message *Message) PublishSubmitOp {
	b.append(sendBuilderPart{message: message, move: true})
	return b
}

func (b *publishBuilder) Bytes(data []byte) PublishSubmitOp {
	b.append(sendBuilderPart{data: data, bytes: true})
	return b
}

func (b *publishBuilder) append(part sendBuilderPart) {
	if b.count == 0 {
		b.first[0] = part
		b.count = 1
		return
	}
	if b.count == 1 {
		b.parts = append(b.parts, b.first[0])
	}
	b.parts = append(b.parts, part)
	b.count++
}

func (b *publishBuilder) Flags(flags SendFlags) PublishSubmitOp {
	b.flags = flags
	return b
}

func (b *publishBuilder) Submit(ctx context.Context) (bool, error) {
	if err := contextError(ctx); err != nil {
		return false, err
	}
	if b.count == 0 {
		return false, configInvalidArgumentError()
	}
	if err := b.markSubmitted(); err != nil {
		return false, err
	}
	parts := b.parts
	if b.count == 1 {
		parts = b.first[:]
	}
	if err := b.submit(parts, b.flags); err != nil {
		return submitBackpressureAsNotSubmitted(err)
	}
	return true, nil
}

// Request and send staging have the same native part representation. Keeping
// this as an alias avoids a conversion allocation on the immediately admitted
// REQUEST path; request builders simply never set move.
type requestBuilderPart = sendBuilderPart

type requestBuilder struct {
	parts   []requestBuilderPart
	timeout time.Duration
	submitOnce
	submit func(context.Context, []requestBuilderPart, time.Duration) (RequestSubmission, error)
}

func newRequestBuilder(submit func(context.Context, []requestBuilderPart, time.Duration) (RequestSubmission, error)) RequestOp {
	return &requestBuilder{submit: submit}
}

func (b *requestBuilder) Message(message *Message) RequestSubmitOp {
	b.parts = append(b.parts, requestBuilderPart{message: message})
	return b
}

func (b *requestBuilder) Bytes(data []byte) RequestSubmitOp {
	b.parts = append(b.parts, requestBuilderPart{data: data, bytes: true})
	return b
}

func (b *requestBuilder) Timeout(timeout time.Duration) RequestSubmitOp {
	b.timeout = timeout
	return b
}

func (b *requestBuilder) Submit(ctx context.Context) (RequestSubmission, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if len(b.parts) == 0 || b.timeout < 0 {
		return nil, configInvalidArgumentError()
	}
	if err := b.markSubmitted(); err != nil {
		return nil, err
	}
	return b.submit(ctx, b.parts, b.timeout)
}

type requestSubmission struct {
	result SubmitResult
	entry  *completionEntry
}

func (s *requestSubmission) Result() SubmitResult { return s.result }

func (s *requestSubmission) Admitted(ctx context.Context) error {
	return s.entry.waitAdmitted(ctx)
}

func (s *requestSubmission) Reply(ctx context.Context) ([]*Message, error) {
	return s.entry.waitRequest(ctx)
}

type replyBuilder struct {
	parts []*Message
	submitOnce
	submit func([]*Message) error
}

func newReplyBuilder(submit func([]*Message) error) ReplyOp {
	return &replyBuilder{submit: submit}
}

func (b *replyBuilder) Message(message *Message) ReplySubmitOp {
	b.parts = append(b.parts, message)
	return b
}

func (b *replyBuilder) Submit(ctx context.Context) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if len(b.parts) == 0 {
		return configInvalidArgumentError()
	}
	if err := b.markSubmitted(); err != nil {
		return err
	}
	return b.submit(b.parts)
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}
