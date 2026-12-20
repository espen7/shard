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

// Messenger sends messages and opens streams to sharded entities of type Msg.
type Messenger[Msg any] struct {
	sharding   *Sharding
	entityType *EntityType[Msg]
	timeout    time.Duration // 0 => inherit Config.SendTimeout, <0 => no timeout
}

// NewMessenger creates a Messenger targeting entityType.
// Pass timeoutOverride == NoSendTimeout to disable timeouts, or > 0 to override Config.SendTimeout.
func NewMessenger[Msg any](s *Sharding, entityType *EntityType[Msg], timeoutOverride ...time.Duration) *Messenger[Msg] {
	timeout := s.cfg.SendTimeout
	if len(timeoutOverride) > 0 {
		timeout = timeoutOverride[0]
	}
	return &Messenger[Msg]{
		sharding:   s,
		entityType: entityType,
		timeout:    timeout,
	}
}

// Send delivers a message to entityID and returns its reply typed as Resp.
func Send[Msg any, Resp any](ctx context.Context, m *Messenger[Msg], entityID string, msg Msg) (Resp, error) {
	var zero Resp
	raw, err := m.SendRaw(ctx, entityID, msg)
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

// SendRaw delivers msg to entityID and waits for its untyped reply.
func (m *Messenger[Msg]) SendRaw(ctx context.Context, entityID string, msg Msg) (any, error) {
	return m.sendWithTimeout(ctx, entityID, func(c context.Context) (any, error) {
		return m.sendToEntity(c, entityID, func(pod PodAddress) (any, error) {
			return m.deliver(c, entityID, pod, msg, true)
		})
	})
}

// SendDiscard delivers msg without waiting for the handler's reply.
// It returns once the message is enqueued in the entity's mailbox (discarded messages succeed silently).
func (m *Messenger[Msg]) SendDiscard(ctx context.Context, entityID string, msg Msg) error {
	_, err := m.sendWithTimeout(ctx, entityID, func(c context.Context) (any, error) {
		return m.sendToEntity(c, entityID, func(pod PodAddress) (any, error) {
			return m.deliver(c, entityID, pod, msg, false)
		})
	})
	if errors.Is(err, ErrMessageDiscarded) {
		return nil
	}
	return err
}

// SendStream delivers a stream of fire-and-forget messages in order until EOF or the first failure.
func (m *Messenger[Msg]) SendStream(ctx context.Context, entityID string, msgs *Stream[Msg]) error {
	_, err := m.sendToEntity(ctx, entityID, func(pod PodAddress) (any, error) {
		return nil, m.deliverMessages(ctx, entityID, pod, msgs)
	})
	return err
}

// OpenStream sends msg to entityID and returns a typed reply Stream[Out].
func OpenStream[Msg any, Out any](ctx context.Context, m *Messenger[Msg], entityID string, msg Msg) (*Stream[Out], error) {
	return OpenDuplex[Msg, struct{}, Out](ctx, m, entityID, msg, nil)
}

// OpenDuplex sends msg along with an input stream and returns a typed reply Stream[Out].
func OpenDuplex[Msg any, In any, Out any](
	ctx context.Context,
	m *Messenger[Msg],
	entityID string,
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
		rawStream := m.streamFromEntity(ctx, entityID, &inputRead, func(pod PodAddress) *Stream[any] {
			return m.deliverStream(ctx, entityID, pod, msg, rawInput)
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

// StreamAutoRestart opens a reply stream from cursor and automatically resumes on ErrStreamCancelled
// by advancing cursor via updateCursor.
func StreamAutoRestart[Msg any, Cursor any, Out any](
	ctx context.Context,
	m *Messenger[Msg],
	entityID string,
	cursor Cursor,
	buildMsg func(Cursor) Msg,
	updateCursor func(Cursor, Out) Cursor,
) *Stream[Out] {
	return DuplexAutoRestart[Msg, Cursor, struct{}, Out](ctx, m, entityID, cursor, buildMsg, nil, updateCursor)
}

// DuplexAutoRestart opens a duplex stream from cursor and automatically resumes on ErrStreamCancelled.
func DuplexAutoRestart[Msg any, Cursor any, In any, Out any](
	ctx context.Context,
	m *Messenger[Msg],
	entityID string,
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
			sub, err := OpenDuplex[Msg, In, Out](ctx, m, entityID, buildMsg(cur), in)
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

func (m *Messenger[Msg]) sendWithTimeout(ctx context.Context, entityID string, fn func(context.Context) (any, error)) (any, error) {
	if m.timeout <= 0 {
		return fn(ctx)
	}
	reqCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	res, err := fn(reqCtx)
	if err != nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		return nil, &SendTimeoutError{EntityType: m.entityType.Name(), EntityID: entityID}
	}
	return res, err
}

func (m *Messenger[Msg]) sendToEntity(ctx context.Context, entityID string, fn func(PodAddress) (any, error)) (any, error) {
	for {
		pod, err := m.sharding.podOf(ctx, m.entityType, entityID)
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
		if pod != m.sharding.address {
			m.sharding.refreshStaleAssignments()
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

func (m *Messenger[Msg]) streamFromEntity(
	ctx context.Context,
	entityID string,
	inputRead *atomic.Bool,
	open func(PodAddress) *Stream[any],
) *Stream[any] {
	outStream, outWriter := NewStream[any](16)
	go func() {
		for {
			pod, err := m.sharding.podOf(ctx, m.entityType, entityID)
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
					if pod != m.sharding.address {
						m.sharding.refreshStaleAssignments()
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

func (m *Messenger[Msg]) localManager(entityID string) (*entityManager[Msg], error) {
	mgrAny, err := m.sharding.lookupManager(m.entityType.Name(), entityID)
	if err != nil {
		return nil, m.sharding.fromTransportError(err)
	}
	mgr, ok := mgrAny.(*entityManager[Msg])
	if !ok {
		return nil, fmt.Errorf("registered entity manager for %s has mismatched message type", m.entityType.Name())
	}
	return mgr, nil
}

func (m *Messenger[Msg]) localError(entityID string, err error) error {
	var nm *EntityNotManagedByThisPodError
	var pu *PodUnavailableError
	if errors.As(err, &nm) || errors.Is(err, ErrEntityNotManagedByThisPod) || errors.As(err, &pu) || errors.Is(err, ErrPodUnavailable) {
		return &retryableError{err: err}
	}
	if errors.Is(err, context.Canceled) {
		return &EntityInterruptedError{EntityType: m.entityType.Name(), EntityID: entityID}
	}
	return err
}

func (m *Messenger[Msg]) deliver(ctx context.Context, entityID string, pod PodAddress, msg Msg, expectsReply bool) (any, error) {
	if m.sharding.isLocal(pod) {
		mgr, err := m.localManager(entityID)
		if err != nil {
			return nil, err
		}
		if expectsReply {
			val, askErr := mgr.ask(ctx, entityID, msg)
			if askErr != nil {
				return nil, m.localError(entityID, askErr)
			}
			return val, nil
		}
		if _, enqErr := mgr.enqueue(ctx, entityID, msg); enqErr != nil {
			return nil, m.localError(entityID, enqErr)
		}
		return nil, nil
	}

	body, err := m.entityType.Codec().EncodeMessage(msg)
	if err != nil {
		return nil, &SerializationError{Action: "encode a message", Err: err}
	}
	reply, err := m.sharding.pods.SendMessage(ctx, pod, BinaryMessage{
		EntityID:     entityID,
		EntityType:   m.entityType.Name(),
		Body:         body,
		ExpectsReply: expectsReply,
	})
	if err != nil {
		return nil, m.sharding.fromTransportError(err)
	}
	if !expectsReply && reply.Kind == ReplySuccess {
		return nil, nil
	}
	return decodeReplyGeneric(
		reply,
		func(b []byte) (any, error) { return m.entityType.Codec().DecodeReply(msg, b) },
		m.entityType.Codec().DecodeError,
		m.entityType.Name(),
		entityID,
		expectsReply,
	)
}

func (m *Messenger[Msg]) deliverMessages(ctx context.Context, entityID string, pod PodAddress, msgs *Stream[Msg]) error {
	if msgs == nil {
		return nil
	}
	if m.sharding.isLocal(pod) {
		for {
			msg, err := msgs.Next(ctx)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			mgr, mgrErr := m.localManager(entityID)
			if mgrErr != nil {
				return mgrErr
			}
			if _, enqErr := mgr.enqueue(ctx, entityID, msg); enqErr != nil {
				return m.localError(entityID, enqErr)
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
			body, encErr := m.entityType.Codec().EncodeMessage(msg)
			if encErr != nil {
				encodeErrMu.Lock()
				encodeErr = &SerializationError{Action: "encode a message", Err: encErr}
				encodeErrMu.Unlock()
				binWriter.CloseWithError(nil)
				return
			}
			if sendErr := binWriter.Send(ctx, BinaryMessage{
				EntityID:     entityID,
				EntityType:   m.entityType.Name(),
				Body:         body,
				ExpectsReply: false,
			}); sendErr != nil {
				binWriter.CloseWithError(sendErr)
				return
			}
		}
	}()

	reply, err := m.sharding.pods.SendStream(ctx, pod, binStream)
	_ = binStream.Close()
	encodeErrMu.Lock()
	inErr := encodeErr
	encodeErrMu.Unlock()

	if err != nil {
		if inErr != nil {
			return inErr
		}
		return m.sharding.fromTransportError(err)
	}
	_, decErr := decodeReplyGeneric(
		reply,
		func([]byte) (any, error) { return nil, nil },
		m.entityType.Codec().DecodeError,
		m.entityType.Name(),
		entityID,
		false,
	)
	if decErr != nil {
		return decErr
	}
	return inErr
}

func (m *Messenger[Msg]) deliverStream(
	ctx context.Context,
	entityID string,
	pod PodAddress,
	msg Msg,
	input *Stream[any],
) *Stream[any] {
	outStream, outWriter := NewStream[any](16)

	go func() {
		if m.sharding.isLocal(pod) {
			mgr, err := m.localManager(entityID)
			if err != nil {
				outWriter.CloseWithError(err)
				return
			}
			val, askErr := mgr.ask(ctx, entityID, msg)
			if askErr != nil {
				if errors.Is(askErr, context.Canceled) {
					outWriter.CloseWithError(ErrStreamCancelled)
					return
				}
				outWriter.CloseWithError(m.localError(entityID, askErr))
				return
			}
			sr, ok := val.(streamResponder)
			if !ok {
				outWriter.CloseWithError(&EntityDefectError{
					Message: fmt.Sprintf("expected stream reply for %s %s, got %T", m.entityType.Name(), entityID, val),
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

		body, err := m.entityType.Codec().EncodeMessage(msg)
		if err != nil {
			outWriter.CloseWithError(&SerializationError{Action: "encode a message", Err: err})
			return
		}
		binStream, binWriter := NewStream[BinaryMessage](16)
		var inputErrMu sync.Mutex
		var inputErr error

		go func() {
			first := BinaryMessage{
				EntityID:     entityID,
				EntityType:   m.entityType.Name(),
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
				encBody, encErr := m.entityType.Codec().EncodeStreamInput(elem)
				if encErr != nil {
					inputErrMu.Lock()
					inputErr = &SerializationError{Action: "encode a stream input", Err: encErr}
					inputErrMu.Unlock()
					binWriter.CloseWithError(nil)
					return
				}
				if sendErr := binWriter.Send(ctx, BinaryMessage{
					EntityID:     entityID,
					EntityType:   m.entityType.Name(),
					Body:         encBody,
					ExpectsReply: true,
				}); sendErr != nil {
					binWriter.CloseWithError(sendErr)
					return
				}
			}
		}()

		replies, err := m.sharding.pods.SendStreamAndReceiveStream(ctx, pod, binStream)
		if err != nil {
			_ = binStream.Close()
			outWriter.CloseWithError(m.sharding.fromTransportError(err))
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
				outWriter.CloseWithError(m.sharding.fromTransportError(nextErr))
				return
			}

			switch reply.Kind {
			case ReplyElement:
				elem, decErr := m.entityType.Codec().DecodeStreamElement(msg, reply.Body)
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
				busErr, decErr := m.entityType.Codec().DecodeError(reply.Body)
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
					m.entityType.Codec().DecodeError,
					m.entityType.Name(),
					entityID,
					false,
				)
				outWriter.CloseWithError(decErr)
				return
			}
		}
	}()

	return outStream
}

// BroadcastResult holds the outcome from a single pod in Broadcaster.Broadcast.
type BroadcastResult[Resp any] struct {
	Value Resp
	Err   error
}

// Broadcaster sends messages to every active pod hosting a TopicType.
type Broadcaster[Msg any] struct {
	sharding  *Sharding
	topicType *TopicType[Msg]
	timeout   time.Duration
}

// NewBroadcaster creates a Broadcaster for topicType.
func NewBroadcaster[Msg any](s *Sharding, topicType *TopicType[Msg], timeoutOverride ...time.Duration) *Broadcaster[Msg] {
	timeout := s.cfg.SendTimeout
	if len(timeoutOverride) > 0 {
		timeout = timeoutOverride[0]
	}
	return &Broadcaster[Msg]{
		sharding:  s,
		topicType: topicType,
		timeout:   timeout,
	}
}

// BroadcastDiscard broadcasts msg to all known pods without waiting for handler completion.
func (b *Broadcaster[Msg]) BroadcastDiscard(ctx context.Context, topic string, msg Msg) {
	b.sendToAllPods(ctx, topic, msg, false)
}

// Broadcast broadcasts msg to all known pods and returns each pod's typed result.
func Broadcast[Msg any, Resp any](ctx context.Context, b *Broadcaster[Msg], topic string, msg Msg) map[PodAddress]BroadcastResult[Resp] {
	rawResults := b.sendToAllPods(ctx, topic, msg, true)
	out := make(map[PodAddress]BroadcastResult[Resp], len(rawResults))
	for pod, res := range rawResults {
		if res.err != nil {
			out[pod] = BroadcastResult[Resp]{Err: res.err}
			continue
		}
		if res.val == nil {
			var zero Resp
			out[pod] = BroadcastResult[Resp]{Value: zero}
			continue
		}
		typed, ok := res.val.(Resp)
		if !ok {
			var zero Resp
			out[pod] = BroadcastResult[Resp]{
				Err: &SerializationError{
					Action: "cast broadcast reply",
					Err:    fmt.Errorf("unexpected reply type %T, expected %T", res.val, zero),
				},
			}
			continue
		}
		out[pod] = BroadcastResult[Resp]{Value: typed}
	}
	return out
}

type rawBroadcastOutcome struct {
	val any
	err error
}

func (b *Broadcaster[Msg]) sendToAllPods(ctx context.Context, topic string, msg Msg, expectsReply bool) map[PodAddress]rawBroadcastOutcome {
	pods := b.sharding.GetPods()
	results := make(map[PodAddress]rawBroadcastOutcome, len(pods))
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, pod := range pods {
		wg.Add(1)
		go func(target PodAddress) {
			defer wg.Done()
			reqCtx := ctx
			var cancel context.CancelFunc
			if b.timeout > 0 {
				reqCtx, cancel = context.WithTimeout(ctx, b.timeout)
			}
			val, err := b.trySendPod(reqCtx, target, topic, msg, expectsReply)
			if cancel != nil {
				cancel()
			}
			if err != nil && b.timeout > 0 && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				err = &SendTimeoutError{EntityType: b.topicType.Name(), EntityID: topic}
			}
			mu.Lock()
			results[target] = rawBroadcastOutcome{val: val, err: err}
			mu.Unlock()
		}(pod)
	}
	wg.Wait()
	return results
}

func (b *Broadcaster[Msg]) trySendPod(ctx context.Context, pod PodAddress, topic string, msg Msg, expectsReply bool) (any, error) {
	for {
		val, err := b.deliver(ctx, pod, topic, msg, expectsReply)
		if err == nil {
			return val, nil
		}
		var retry *retryableError
		if !errors.As(err, &retry) {
			return nil, err
		}
		var nm *EntityNotManagedByThisPodError
		if errors.As(retry.err, &nm) {
			return nil, &PodUnavailableError{Pod: pod}
		}

		// PodUnavailable: retry every 200ms as long as the pod remains registered in shard cache.
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}

		stillPresent := false
		for _, p := range b.sharding.GetPods() {
			if p == pod {
				stillPresent = true
				break
			}
		}
		if !stillPresent {
			return nil, retry.err
		}
	}
}

func (b *Broadcaster[Msg]) deliver(ctx context.Context, pod PodAddress, topic string, msg Msg, expectsReply bool) (any, error) {
	if b.sharding.isLocal(pod) {
		mgrAny, err := b.sharding.lookupManager(b.topicType.Name(), topic)
		if err != nil {
			return nil, b.sharding.fromTransportError(err)
		}
		mgr, ok := mgrAny.(*entityManager[Msg])
		if !ok {
			return nil, fmt.Errorf("registered topic manager for %s has mismatched message type", b.topicType.Name())
		}
		if expectsReply {
			val, askErr := mgr.ask(ctx, topic, msg)
			if askErr != nil {
				if errors.Is(askErr, context.Canceled) {
					return nil, &EntityInterruptedError{EntityType: b.topicType.Name(), EntityID: topic}
				}
				var nm *EntityNotManagedByThisPodError
				if errors.As(askErr, &nm) {
					return nil, &retryableError{err: askErr}
				}
				return nil, askErr
			}
			return val, nil
		}
		if _, enqErr := mgr.enqueue(ctx, topic, msg); enqErr != nil {
			var nm *EntityNotManagedByThisPodError
			if errors.As(enqErr, &nm) {
				return nil, &retryableError{err: enqErr}
			}
			return nil, enqErr
		}
		return nil, nil
	}

	body, err := b.topicType.Codec().EncodeMessage(msg)
	if err != nil {
		return nil, &SerializationError{Action: "encode a message", Err: err}
	}
	reply, err := b.sharding.pods.SendMessage(ctx, pod, BinaryMessage{
		EntityID:     topic,
		EntityType:   b.topicType.Name(),
		Body:         body,
		ExpectsReply: expectsReply,
	})
	if err != nil {
		return nil, b.sharding.fromTransportError(err)
	}
	if !expectsReply && reply.Kind == ReplySuccess {
		return nil, nil
	}
	return decodeReplyGeneric(
		reply,
		func(bytes []byte) (any, error) { return b.topicType.Codec().DecodeReply(msg, bytes) },
		b.topicType.Codec().DecodeError,
		b.topicType.Name(),
		topic,
		expectsReply,
	)
}
