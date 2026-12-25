package shard

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// EntityRef is a lightweight, zero-allocation value handle targeting a single sharded entity.
type EntityRef[Msg any] struct {
	sharding *Sharding
	typeKey  *EntityTypeKey[Msg]
	entityID string
	timeout  time.Duration // 0 => inherit Config.AskTimeout, <0 => no timeout
}

// EntityRefFor returns an EntityRef targeting entityID of typeKey.
// Pass timeoutOverride == NoAskTimeout to disable timeouts, or > 0 to override Config.AskTimeout.
func EntityRefFor[Msg any](s *Sharding, typeKey *EntityTypeKey[Msg], entityID string, timeoutOverride ...time.Duration) EntityRef[Msg] {
	timeout := s.cfg.AskTimeout
	if len(timeoutOverride) > 0 {
		timeout = timeoutOverride[0]
	}
	return EntityRef[Msg]{
		sharding: s,
		typeKey:  typeKey,
		entityID: entityID,
		timeout:  timeout,
	}
}

// EntityID returns the target entity identifier.
func (r EntityRef[Msg]) EntityID() string { return r.entityID }

// TypeKey returns the EntityTypeKey of the target entity.
func (r EntityRef[Msg]) TypeKey() *EntityTypeKey[Msg] { return r.typeKey }

// WithTimeout returns a copy of r using timeout for Ask and TellAck calls.
// Pass NoAskTimeout to disable timeouts.
func (r EntityRef[Msg]) WithTimeout(timeout time.Duration) EntityRef[Msg] {
	r.timeout = timeout
	return r
}

// PassivateLocal requests an asynchronous graceful passivation if this entity runs locally.
func (r EntityRef[Msg]) PassivateLocal() {
	r.sharding.PassivateLocalEntity(r.typeKey, r.entityID)
}

// Ask delivers msg to the entity and returns its reply typed as Resp.
func Ask[Msg any, Resp any](ctx context.Context, ref EntityRef[Msg], msg Msg) (Resp, error) {
	var zero Resp
	raw, err := ref.AskRaw(ctx, msg)
	if err != nil {
		return zero, err
	}
	if raw == nil {
		return zero, nil
	}
	typed, ok := raw.(Resp)
	if !ok {
		return zero, &SerializationError{
			Action: "cast reply",
			Err:    fmt.Errorf("unexpected reply type %T, expected %T", raw, zero),
		}
	}
	return typed, nil
}

// AskRaw delivers msg to the entity and waits for its untyped reply.
func (r EntityRef[Msg]) AskRaw(ctx context.Context, msg Msg) (any, error) {
	return r.sendWithTimeout(ctx, func(c context.Context) (any, error) {
		return r.sendToEntity(c, func(pod PodAddress) (any, error) {
			return r.deliver(c, pod, msg, true)
		})
	})
}

// Tell sends msg in fire-and-forget mode without waiting for a remote enqueue acknowledgement.
// When the transport does not implement FireAndForgetPods, Tell falls back to TellAck.
func (r EntityRef[Msg]) Tell(ctx context.Context, msg Msg) error {
	pod, err := r.sharding.podOf(ctx, r.typeKey, r.entityID)
	if err != nil {
		return err
	}
	if r.sharding.isLocal(pod) {
		mgr, mgrErr := r.localManager()
		if mgrErr != nil {
			var retry *retryableError
			if errors.As(mgrErr, &retry) {
				return retry.err
			}
			return mgrErr
		}
		if _, enqErr := mgr.enqueue(ctx, r.entityID, msg); enqErr != nil {
			if errors.Is(enqErr, ErrMessageDiscarded) {
				return nil
			}
			mapped := r.localError(enqErr)
			var retry *retryableError
			if errors.As(mapped, &retry) {
				return retry.err
			}
			return mapped
		}
		return nil
	}

	ff, ok := r.sharding.pods.(FireAndForgetPods)
	if !ok {
		return r.TellAck(ctx, msg)
	}
	body, err := r.typeKey.Codec().EncodeMessage(msg)
	if err != nil {
		return &SerializationError{Action: "encode a message", Err: err}
	}
	if err := ff.SendFireAndForget(ctx, pod, BinaryMessage{
		EntityID:     r.entityID,
		EntityType:   r.typeKey.Name(),
		Body:         body,
		ExpectsReply: false,
	}); err != nil {
		mapped := r.sharding.fromTransportError(err)
		var retry *retryableError
		if errors.As(mapped, &retry) {
			return retry.err
		}
		return mapped
	}
	return nil
}

// TellAck delivers msg without waiting for the handler's reply.
// It returns once the message is enqueued in the entity's mailbox (discarded messages succeed silently).
func (r EntityRef[Msg]) TellAck(ctx context.Context, msg Msg) error {
	_, err := r.sendWithTimeout(ctx, func(c context.Context) (any, error) {
		return r.sendToEntity(c, func(pod PodAddress) (any, error) {
			return r.deliver(c, pod, msg, false)
		})
	})
	if errors.Is(err, ErrMessageDiscarded) {
		return nil
	}
	return err
}

// TellStream delivers a stream of fire-and-forget messages in order until EOF or the first failure.
func (r EntityRef[Msg]) TellStream(ctx context.Context, msgs *Stream[Msg]) error {
	_, err := r.sendToEntity(ctx, func(pod PodAddress) (any, error) {
		return nil, r.deliverMessages(ctx, pod, msgs)
	})
	return err
}

// AskStream sends msg to the entity and returns a typed reply Stream[Out].
func AskStream[Msg any, Out any](ctx context.Context, ref EntityRef[Msg], msg Msg) (*Stream[Out], error) {
	return AskDuplex[Msg, struct{}, Out](ctx, ref, msg, nil)
}

// AskDuplex sends msg along with an input stream and returns a typed reply Stream[Out].
func AskDuplex[Msg any, In any, Out any](
	ctx context.Context,
	ref EntityRef[Msg],
	msg Msg,
	input *Stream[In],
) (*Stream[Out], error) {
	outStream, outWriter := NewStream[Out](16)
	var inputRead atomic.Bool

	var rawInput *Stream[any]
	if input != nil {
		var rawInWriter *StreamWriter[any]
		rawInput, rawInWriter = NewStream[any](16)
		go func() {
			for {
				v, err := input.Next(ctx)
				if err != nil {
					if errors.Is(err, io.EOF) {
						rawInWriter.CloseWithError(nil)
					} else {
						rawInWriter.CloseWithError(err)
					}
					return
				}
				inputRead.Store(true)
				if sendErr := rawInWriter.Send(ctx, v); sendErr != nil {
					rawInWriter.CloseWithError(sendErr)
					return
				}
			}
		}()
	}

	go func() {
		rawStream := ref.streamFromEntity(ctx, &inputRead, func(pod PodAddress) *Stream[any] {
			return ref.deliverStream(ctx, pod, msg, rawInput)
		})
		for {
			v, err := rawStream.Next(ctx)
			if err != nil {
				if errors.Is(err, io.EOF) {
					outWriter.CloseWithError(nil)
				} else {
					outWriter.CloseWithError(err)
				}
				_ = rawStream.Close()
				if rawInput != nil {
					_ = rawInput.Close()
				}
				if input != nil {
					_ = input.Close()
				}
				return
			}
			typed, ok := v.(Out)
			if !ok {
				var zero Out
				outWriter.CloseWithError(&SerializationError{
					Action: "cast stream element",
					Err:    fmt.Errorf("unexpected stream element %T, expected %T", v, zero),
				})
				_ = rawStream.Close()
				if rawInput != nil {
					_ = rawInput.Close()
				}
				if input != nil {
					_ = input.Close()
				}
				return
			}
			if sendErr := outWriter.Send(ctx, typed); sendErr != nil {
				outWriter.CloseWithError(sendErr)
				_ = rawStream.Close()
				if rawInput != nil {
					_ = rawInput.Close()
				}
				if input != nil {
					_ = input.Close()
				}
				return
			}
		}
	}()

	return outStream, nil
}

// AskStreamAutoRestart opens a reply stream from cursor and automatically resumes on ErrStreamCancelled
// by advancing cursor via updateCursor.
func AskStreamAutoRestart[Msg any, Cursor any, Out any](
	ctx context.Context,
	ref EntityRef[Msg],
	cursor Cursor,
	buildMsg func(Cursor) Msg,
	updateCursor func(Cursor, Out) Cursor,
) *Stream[Out] {
	return AskDuplexAutoRestart[Msg, Cursor, struct{}, Out](ctx, ref, cursor, buildMsg, nil, updateCursor)
}

// AskDuplexAutoRestart opens a duplex stream from cursor and automatically resumes on ErrStreamCancelled.
func AskDuplexAutoRestart[Msg any, Cursor any, In any, Out any](
	ctx context.Context,
	ref EntityRef[Msg],
	cursor Cursor,
	buildMsg func(Cursor) Msg,
	buildInput func(Cursor) *Stream[In],
	updateCursor func(Cursor, Out) Cursor,
) *Stream[Out] {
	outStream, outWriter := NewStream[Out](16)
	go func() {
		cur := cursor
		for {
			var in *Stream[In]
			if buildInput != nil {
				in = buildInput(cur)
			}
			sub, err := AskDuplex[Msg, In, Out](ctx, ref, buildMsg(cur), in)
			if err != nil {
				outWriter.CloseWithError(err)
				return
			}
			restarted := false
			for {
				v, nextErr := sub.Next(ctx)
				if nextErr == nil {
					cur = updateCursor(cur, v)
					if sendErr := outWriter.Send(ctx, v); sendErr != nil {
						_ = sub.Close()
						outWriter.CloseWithError(sendErr)
						return
					}
					continue
				}
				_ = sub.Close()
				if errors.Is(nextErr, io.EOF) {
					outWriter.CloseWithError(nil)
					return
				}
				if errors.Is(nextErr, ErrStreamCancelled) && ctx.Err() == nil {
					timer := time.NewTimer(200 * time.Millisecond)
					select {
					case <-ctx.Done():
						timer.Stop()
						outWriter.CloseWithError(ctx.Err())
						return
					case <-timer.C:
					}
					restarted = true
					break
				}
				outWriter.CloseWithError(nextErr)
				return
			}
			if !restarted {
				return
			}
		}
	}()
	return outStream
}

func (r EntityRef[Msg]) sendWithTimeout(ctx context.Context, fn func(context.Context) (any, error)) (any, error) {
	if r.timeout <= 0 {
		return fn(ctx)
	}
	reqCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	res, err := fn(reqCtx)
	if err != nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		return nil, &AskTimeoutError{EntityType: r.typeKey.Name(), EntityID: r.entityID}
	}
	return res, err
}

func (r EntityRef[Msg]) sendToEntity(ctx context.Context, fn func(PodAddress) (any, error)) (any, error) {
	for {
		pod, err := r.sharding.podOf(ctx, r.typeKey, r.entityID)
		if err != nil {
			return nil, err
		}
		res, err := fn(pod)
		if err == nil {
			return res, nil
		}
		var retry *retryableError
		if !errors.As(err, &retry) {
			return nil, err
		}
		if pod != r.sharding.address {
			r.sharding.refreshStaleAssignments()
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (r EntityRef[Msg]) streamFromEntity(
	ctx context.Context,
	inputRead *atomic.Bool,
	open func(PodAddress) *Stream[any],
) *Stream[any] {
	outStream, outWriter := NewStream[any](16)
	go func() {
		for {
			pod, err := r.sharding.podOf(ctx, r.typeKey, r.entityID)
			if err != nil {
				outWriter.CloseWithError(err)
				return
			}
			started := false
			sub := open(pod)
			retryNeeded := false
			for {
				v, nextErr := sub.Next(ctx)
				if nextErr == nil {
					started = true
					if sendErr := outWriter.Send(ctx, v); sendErr != nil {
						_ = sub.Close()
						outWriter.CloseWithError(sendErr)
						return
					}
					continue
				}
				_ = sub.Close()
				if errors.Is(nextErr, io.EOF) {
					outWriter.CloseWithError(nil)
					return
				}
				var retry *retryableError
				if errors.As(nextErr, &retry) || errors.Is(nextErr, ErrStreamCancelled) {
					if pod != r.sharding.address {
						r.sharding.refreshStaleAssignments()
					}
					if started || inputRead.Load() {
						outWriter.CloseWithError(ErrStreamCancelled)
						return
					}
					timer := time.NewTimer(200 * time.Millisecond)
					select {
					case <-ctx.Done():
						timer.Stop()
						outWriter.CloseWithError(ctx.Err())
						return
					case <-timer.C:
					}
					retryNeeded = true
					break
				}
				outWriter.CloseWithError(nextErr)
				return
			}
			if !retryNeeded {
				return
			}
		}
	}()
	return outStream
}

func (r EntityRef[Msg]) localManager() (*entityManager[Msg], error) {
	mgrAny, err := r.sharding.lookupManager(r.typeKey.Name(), r.entityID)
	if err != nil {
		return nil, r.sharding.fromTransportError(err)
	}
	mgr, ok := mgrAny.(*entityManager[Msg])
	if !ok {
		return nil, fmt.Errorf("registered entity manager for %s has mismatched message type", r.typeKey.Name())
	}
	return mgr, nil
}

func (r EntityRef[Msg]) localError(err error) error {
	var nm *EntityNotManagedByThisPodError
	var pu *PodUnavailableError
	if errors.As(err, &nm) || errors.Is(err, ErrEntityNotManagedByThisPod) || errors.As(err, &pu) || errors.Is(err, ErrPodUnavailable) {
		return &retryableError{err: err}
	}
	if errors.Is(err, context.Canceled) {
		return &EntityInterruptedError{EntityType: r.typeKey.Name(), EntityID: r.entityID}
	}
	return err
}

func (r EntityRef[Msg]) deliver(ctx context.Context, pod PodAddress, msg Msg, expectsReply bool) (any, error) {
	if r.sharding.isLocal(pod) {
		mgr, err := r.localManager()
		if err != nil {
			return nil, err
		}
		if expectsReply {
			val, askErr := mgr.ask(ctx, r.entityID, msg)
			if askErr != nil {
				return nil, r.localError(askErr)
			}
			return val, nil
		}
		if _, enqErr := mgr.enqueue(ctx, r.entityID, msg); enqErr != nil {
			return nil, r.localError(enqErr)
		}
		return nil, nil
	}

	body, err := r.typeKey.Codec().EncodeMessage(msg)
	if err != nil {
		return nil, &SerializationError{Action: "encode a message", Err: err}
	}
	reply, err := r.sharding.pods.SendMessage(ctx, pod, BinaryMessage{
		EntityID:     r.entityID,
		EntityType:   r.typeKey.Name(),
		Body:         body,
		ExpectsReply: expectsReply,
	})
	if err != nil {
		return nil, r.sharding.fromTransportError(err)
	}
	if !expectsReply && reply.Kind == ReplySuccess {
		return nil, nil
	}
	return decodeReplyGeneric(
		reply,
		func(b []byte) (any, error) { return r.typeKey.Codec().DecodeReply(msg, b) },
		r.typeKey.Codec().DecodeError,
		r.typeKey.Name(),
		r.entityID,
		expectsReply,
	)
}

func (r EntityRef[Msg]) deliverMessages(ctx context.Context, pod PodAddress, msgs *Stream[Msg]) error {
	if msgs == nil {
		return nil
	}
	if r.sharding.isLocal(pod) {
		for {
			msg, err := msgs.Next(ctx)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			mgr, mgrErr := r.localManager()
			if mgrErr != nil {
				return mgrErr
			}
			if _, enqErr := mgr.enqueue(ctx, r.entityID, msg); enqErr != nil {
				return r.localError(enqErr)
			}
		}
	}

	binStream, binWriter := NewStream[BinaryMessage](16)
	var encodeErrMu sync.Mutex
	var encodeErr error

	go func() {
		for {
			msg, err := msgs.Next(ctx)
			if errors.Is(err, io.EOF) {
				binWriter.CloseWithError(nil)
				return
			}
			if err != nil {
				encodeErrMu.Lock()
				encodeErr = err
				encodeErrMu.Unlock()
				binWriter.CloseWithError(nil)
				return
			}
			body, encErr := r.typeKey.Codec().EncodeMessage(msg)
			if encErr != nil {
				encodeErrMu.Lock()
				encodeErr = &SerializationError{Action: "encode a message", Err: encErr}
				encodeErrMu.Unlock()
				binWriter.CloseWithError(nil)
				return
			}
			if sendErr := binWriter.Send(ctx, BinaryMessage{
				EntityID:     r.entityID,
				EntityType:   r.typeKey.Name(),
				Body:         body,
				ExpectsReply: false,
			}); sendErr != nil {
				binWriter.CloseWithError(sendErr)
				return
			}
		}
	}()

	reply, err := r.sharding.pods.SendStream(ctx, pod, binStream)
	_ = binStream.Close()
	encodeErrMu.Lock()
	inErr := encodeErr
	encodeErrMu.Unlock()

	if err != nil {
		if inErr != nil {
			return inErr
		}
		return r.sharding.fromTransportError(err)
	}
	_, decErr := decodeReplyGeneric(
		reply,
		func([]byte) (any, error) { return nil, nil },
		r.typeKey.Codec().DecodeError,
		r.typeKey.Name(),
		r.entityID,
		false,
	)
	if decErr != nil {
		return decErr
	}
	return inErr
}

func (r EntityRef[Msg]) deliverStream(
	ctx context.Context,
	pod PodAddress,
	msg Msg,
	input *Stream[any],
) *Stream[any] {
	outStream, outWriter := NewStream[any](16)

	go func() {
		if r.sharding.isLocal(pod) {
			mgr, err := r.localManager()
			if err != nil {
				outWriter.CloseWithError(err)
				return
			}
			val, askErr := mgr.ask(ctx, r.entityID, msg)
			if askErr != nil {
				if errors.Is(askErr, context.Canceled) {
					outWriter.CloseWithError(ErrStreamCancelled)
					return
				}
				outWriter.CloseWithError(r.localError(askErr))
				return
			}
			sr, ok := val.(streamResponder)
			if !ok {
				outWriter.CloseWithError(&EntityDefectError{
					Message: fmt.Sprintf("expected stream reply for %s %s, got %T", r.typeKey.Name(), r.entityID, val),
				})
				return
			}
			rawIn := input
			if rawIn == nil {
				rawIn = EmptyStream[any]()
			}
			runErr := sr.runUntyped(ctx, rawIn, func(elem any) error {
				return outWriter.Send(ctx, elem)
			})
			if runErr != nil && !errors.Is(runErr, io.EOF) && !errors.Is(runErr, io.ErrClosedPipe) {
				if errors.Is(runErr, context.Canceled) {
					outWriter.CloseWithError(ErrStreamCancelled)
				} else {
					outWriter.CloseWithError(runErr)
				}
				return
			}
			outWriter.CloseWithError(nil)
			return
		}

		body, err := r.typeKey.Codec().EncodeMessage(msg)
		if err != nil {
			outWriter.CloseWithError(&SerializationError{Action: "encode a message", Err: err})
			return
		}
		binStream, binWriter := NewStream[BinaryMessage](16)
		var inputErrMu sync.Mutex
		var inputErr error

		go func() {
			first := BinaryMessage{
				EntityID:     r.entityID,
				EntityType:   r.typeKey.Name(),
				Body:         body,
				ExpectsReply: true,
			}
			if sendErr := binWriter.Send(ctx, first); sendErr != nil {
				binWriter.CloseWithError(sendErr)
				return
			}
			if input == nil {
				binWriter.CloseWithError(nil)
				return
			}
			for {
				elem, nextErr := input.Next(ctx)
				if errors.Is(nextErr, io.EOF) {
					binWriter.CloseWithError(nil)
					return
				}
				if nextErr != nil {
					inputErrMu.Lock()
					inputErr = nextErr
					inputErrMu.Unlock()
					binWriter.CloseWithError(nil)
					return
				}
				encBody, encErr := r.typeKey.Codec().EncodeStreamInput(elem)
				if encErr != nil {
					inputErrMu.Lock()
					inputErr = &SerializationError{Action: "encode a stream input", Err: encErr}
					inputErrMu.Unlock()
					binWriter.CloseWithError(nil)
					return
				}
				if sendErr := binWriter.Send(ctx, BinaryMessage{
					EntityID:     r.entityID,
					EntityType:   r.typeKey.Name(),
					Body:         encBody,
					ExpectsReply: true,
				}); sendErr != nil {
					binWriter.CloseWithError(sendErr)
					return
				}
			}
		}()

		replies, err := r.sharding.pods.SendStreamAndReceiveStream(ctx, pod, binStream)
		if err != nil {
			_ = binStream.Close()
			outWriter.CloseWithError(r.sharding.fromTransportError(err))
			return
		}

		for {
			reply, nextErr := replies.Next(ctx)
			if nextErr != nil {
				_ = replies.Close()
				_ = binStream.Close()

				inputErrMu.Lock()
				inErr := inputErr
				inputErrMu.Unlock()

				if inErr != nil {
					outWriter.CloseWithError(inErr)
					return
				}
				if errors.Is(nextErr, io.EOF) {
					outWriter.CloseWithError(nil)
					return
				}
				outWriter.CloseWithError(r.sharding.fromTransportError(nextErr))
				return
			}

			switch reply.Kind {
			case ReplyElement:
				elem, decErr := r.typeKey.Codec().DecodeStreamElement(msg, reply.Body)
				if decErr != nil {
					_ = replies.Close()
					_ = binStream.Close()
					outWriter.CloseWithError(&SerializationError{Action: "decode a stream element", Err: decErr})
					return
				}
				if sendErr := outWriter.Send(ctx, elem); sendErr != nil {
					_ = replies.Close()
					_ = binStream.Close()
					outWriter.CloseWithError(sendErr)
					return
				}
			case ReplyStreamFailure:
				_ = replies.Close()
				_ = binStream.Close()
				busErr, decErr := r.typeKey.Codec().DecodeError(reply.Body)
				if decErr != nil {
					outWriter.CloseWithError(&SerializationError{Action: "decode a stream failure", Err: decErr})
				} else {
					outWriter.CloseWithError(busErr)
				}
				return
			case ReplyInterrupted:
				_ = replies.Close()
				_ = binStream.Close()
				outWriter.CloseWithError(ErrStreamCancelled)
				return
			default:
				_ = replies.Close()
				_ = binStream.Close()
				_, decErr := decodeReplyGeneric(
					reply,
					func([]byte) (any, error) { return nil, nil },
					r.typeKey.Codec().DecodeError,
					r.typeKey.Name(),
					r.entityID,
					false,
				)
				outWriter.CloseWithError(decErr)
				return
			}
		}
	}()

	return outStream
}
