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

const (
	maxBoundedConcurrency = 65536
	stoppingRetryDelay    = 100 * time.Millisecond
)

type entityManager[Msg any] struct {
	recipient   recipientType[Msg]
	behavior    BehaviorFunc[Msg]
	sharding    *Sharding
	cfg         Config
	opts        EntityOptions[Msg]
	interceptor EntityInterceptor[Msg]
	sequential  bool

	mu          sync.Mutex
	running     map[string]*runningEntity[Msg]
	collections uint64
	closed      bool

	reapCancel context.CancelFunc
	reapWG     sync.WaitGroup
	closeOnce  sync.Once
}

func newEntityManager[Msg any](
	recipient recipientType[Msg],
	behavior BehaviorFunc[Msg],
	sharding *Sharding,
	cfg Config,
	opts EntityOptions[Msg],
) *entityManager[Msg] {
	opts.normalize(cfg.PassivateIdleEntityAfter)
	interceptor := ChainInterceptors(cfg.EntityInterceptor, opts.Interceptor)

	reapCtx, reapCancel := context.WithCancel(context.Background())
	m := &entityManager[Msg]{
		recipient:   recipient,
		behavior:    behavior,
		sharding:    sharding,
		cfg:         cfg,
		opts:        opts,
		interceptor: interceptor,
		sequential:  opts.Concurrency <= 1,
		running:     make(map[string]*runningEntity[Msg]),
		reapCancel:  reapCancel,
	}

	m.reapWG.Add(1)
	go func() {
		defer m.reapWG.Done()
		m.runReaper(reapCtx)
	}()

	return m
}

func (m *entityManager[Msg]) runReaper(ctx context.Context) {
	maxIdle := m.opts.PassivateIdleAfter
	interval := max(maxIdle/10, 10*time.Millisecond)
	interval = min(interval, 5*time.Second)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			m.mu.Lock()
			snapshot := make([]*runningEntity[Msg], 0, len(m.running))
			for _, ent := range m.running {
				snapshot = append(snapshot, ent)
			}
			m.mu.Unlock()

			for _, ent := range snapshot {
				m.stopInBackground(ent, func(idle bool, lastActive time.Time) bool {
					return idle && now.Sub(lastActive) >= maxIdle
				})
			}
		}
	}
}

func (m *entityManager[Msg]) isOnLocalShards(entityID string) bool {
	if m.recipient.IsTopic() {
		return true
	}
	return m.sharding.IsEntityOnLocalShards(m.recipient, entityID)
}

func (m *entityManager[Msg]) enqueue(ctx context.Context, entityID string, msg Msg) (*envelope[Msg], error) {
	for {
		env, err := m.tryEnqueue(entityID, msg)
		if err != nil {
			return nil, err
		}
		if env != nil {
			return env, nil
		}
		timer := time.NewTimer(stoppingRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *entityManager[Msg]) tryEnqueue(entityID string, msg Msg) (*envelope[Msg], error) {
	if !m.isOnLocalShards(entityID) {
		return nil, &EntityNotManagedByThisPodError{EntityID: entityID}
	}

	m.mu.Lock()
	if m.closed || (!m.recipient.IsTopic() && m.sharding.isShuttingDown.Load()) {
		m.mu.Unlock()
		return nil, &EntityNotManagedByThisPodError{EntityID: entityID}
	}
	ent := m.running[entityID]
	m.mu.Unlock()

	if ent == nil {
		if m.opts.LoadEntity != nil && !m.opts.LoadEntity(msg) {
			return nil, &MessageDiscardedError{EntityType: m.recipient.Name(), EntityID: entityID}
		}
		var err error
		ent, err = m.getOrStart(entityID)
		if err != nil {
			return nil, err
		}
	}

	return m.tryOffer(ent, msg)
}

func (m *entityManager[Msg]) tryOffer(ent *runningEntity[Msg], msg Msg) (*envelope[Msg], error) {
	ent.mu.Lock()
	if ent.closing {
		ent.mu.Unlock()
		return nil, nil
	}
	if ent.pending >= m.opts.MailboxCapacity {
		ent.mu.Unlock()
		return nil, &MailboxFullError{EntityType: m.recipient.Name(), EntityID: ent.entityID}
	}
	ent.pending++
	ent.mu.Unlock()

	env := newEnvelope(msg)
	if isConcurrentMessage(msg) {
		ent.concurrentMailbox.push(env)
	} else {
		ent.mailbox.push(env)
	}
	return env, nil
}

func (m *entityManager[Msg]) ask(ctx context.Context, entityID string, msg Msg) (any, error) {
	env, err := m.enqueue(ctx, entityID, msg)
	if err != nil {
		return nil, err
	}
	select {
	case out := <-env.resultCh:
		return out.val, out.err
	case <-ctx.Done():
		env.cancel()
		// Wait briefly for the cancelled handler to deliver outcome or context cancel.
		select {
		case out := <-env.resultCh:
			return out.val, out.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (m *entityManager[Msg]) receiveUnary(ctx context.Context, msg BinaryMessage) BinaryReply {
	decoded, err := m.recipient.Codec().DecodeMessage(msg.Body)
	if err != nil {
		return BinaryReply{Kind: ReplySerializationError, Message: (&SerializationError{Action: "decode a message", Err: err}).Error()}
	}
	if !msg.ExpectsReply {
		if _, err := m.enqueue(ctx, msg.EntityID, decoded); err != nil {
			return m.errorToReply(err)
		}
		return BinaryReply{Kind: ReplySuccess}
	}
	val, err := m.ask(ctx, msg.EntityID, decoded)
	if err != nil {
		return m.errorToReply(err)
	}
	encoded, err := m.recipient.Codec().EncodeReply(val)
	if err != nil {
		return BinaryReply{Kind: ReplySerializationError, Message: (&SerializationError{Action: "encode a reply", Err: err}).Error()}
	}
	return BinaryReply{Kind: ReplySuccess, Body: encoded}
}

func (m *entityManager[Msg]) receiveStream(ctx context.Context, msg BinaryMessage, input *Stream[BinaryMessage]) *Stream[BinaryReply] {
	outStream, outWriter := NewStream[BinaryReply](16)

	go func() {
		decoded, err := m.recipient.Codec().DecodeMessage(msg.Body)
		if err != nil {
			// Best effort deliver serialization reply.
			_ = outWriter.Send(ctx, BinaryReply{
				Kind:    ReplySerializationError,
				Message: (&SerializationError{Action: "decode a message", Err: err}).Error(),
			})
			outWriter.CloseWithError(nil)
			return
		}

		val, err := m.ask(ctx, msg.EntityID, decoded)
		if err != nil {
			_ = outWriter.Send(ctx, m.errorToReply(err))
			outWriter.CloseWithError(nil)
			return
		}

		sr, ok := val.(streamResponder)
		if !ok {
			_ = outWriter.Send(ctx, BinaryReply{
				Kind:    ReplyDefect,
				Message: fmt.Sprintf("expected stream reply for %s %s, got %T", m.recipient.Name(), msg.EntityID, val),
			})
			outWriter.CloseWithError(nil)
			return
		}

		streamCtx, cancelStream := context.WithCancel(ctx)
		defer cancelStream()

		var rawIn *Stream[any]
		var inWriter *StreamWriter[any]
		var inDone chan struct{}
		var inErrMu sync.Mutex
		var inputDecodeErr error
		if sr.usesInput() && input != nil {
			rawIn, inWriter = NewStream[any](16)
			inDone = make(chan struct{})
			go func() {
				defer close(inDone)
				for {
					bm, inErr := input.Next(streamCtx)
					if inErr != nil {
						if errors.Is(inErr, io.EOF) {
							inWriter.CloseWithError(nil)
						} else {
							inErrMu.Lock()
							inputDecodeErr = inErr
							inErrMu.Unlock()
							inWriter.CloseWithError(inErr)
							cancelStream()
						}
						return
					}
					decodedIn, decErr := m.recipient.Codec().DecodeStreamInput(decoded, bm.Body)
					if decErr != nil {
						serErr := &SerializationError{Action: "decode a stream input", Err: decErr}
						inErrMu.Lock()
						inputDecodeErr = serErr
						inErrMu.Unlock()
						inWriter.CloseWithError(serErr)
						cancelStream()
						return
					}
					if sendErr := inWriter.Send(streamCtx, decodedIn); sendErr != nil {
						inWriter.CloseWithError(sendErr)
						return
					}
				}
			}()
		} else {
			rawIn = EmptyStream[any]()
		}

		runErr := sr.runUntyped(streamCtx, rawIn, func(elem any) error {
			encoded, encErr := m.recipient.Codec().EncodeStreamElement(elem)
			if encErr != nil {
				return &SerializationError{Action: "encode a stream element", Err: encErr}
			}
			return outWriter.Send(streamCtx, BinaryReply{Kind: ReplyElement, Body: encoded})
		})

		cancelStream()
		if rawIn != nil {
			_ = rawIn.Close()
		}
		if inDone != nil {
			<-inDone
		}
		inErrMu.Lock()
		inErr := inputDecodeErr
		inErrMu.Unlock()
		if inErr != nil && (runErr == nil || errors.Is(runErr, context.Canceled) || errors.Is(runErr, io.ErrClosedPipe)) {
			runErr = inErr
		}
		if runErr != nil && !errors.Is(runErr, io.EOF) && !errors.Is(runErr, io.ErrClosedPipe) {
			_ = outWriter.Send(ctx, m.streamErrorToReply(runErr))
		}
		outWriter.CloseWithError(nil)
	}()

	return outStream
}

func (m *entityManager[Msg]) errorToReply(err error) BinaryReply {
	var mf *MailboxFullError
	var md *MessageDiscardedError
	var nm *EntityNotManagedByThisPodError
	var se *SerializationError
	var ed *EntityDefectError
	var ei *EntityInterruptedError

	switch {
	case errors.As(err, &mf) || errors.Is(err, ErrMailboxFull):
		return BinaryReply{Kind: ReplyMailboxFull}
	case errors.As(err, &md) || errors.Is(err, ErrMessageDiscarded):
		return BinaryReply{Kind: ReplyDiscarded}
	case errors.As(err, &nm) || errors.Is(err, ErrEntityNotManagedByThisPod):
		return BinaryReply{Kind: ReplyEntityNotManagedByThisPod}
	case errors.As(err, &se) || errors.Is(err, ErrSerialization):
		return BinaryReply{Kind: ReplySerializationError, Message: err.Error()}
	case errors.As(err, &ed) || errors.Is(err, ErrEntityDefect):
		return BinaryReply{Kind: ReplyDefect, Message: err.Error()}
	case errors.As(err, &ei) || errors.Is(err, ErrEntityInterrupted) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		return BinaryReply{Kind: ReplyInterrupted}
	default:
		encoded, encErr := m.recipient.Codec().EncodeError(err)
		if encErr != nil {
			return BinaryReply{Kind: ReplySerializationError, Message: (&SerializationError{Action: "encode a failure", Err: encErr}).Error()}
		}
		return BinaryReply{Kind: ReplyFailure, Body: encoded}
	}
}

func (m *entityManager[Msg]) streamErrorToReply(err error) BinaryReply {
	var retry *retryableError
	var nm *EntityNotManagedByThisPodError
	var se *SerializationError
	var ed *EntityDefectError

	switch {
	case errors.As(err, &retry) || errors.As(err, &nm) || errors.Is(err, ErrEntityNotManagedByThisPod):
		return BinaryReply{Kind: ReplyEntityNotManagedByThisPod}
	case errors.Is(err, ErrStreamCancelled) || errors.Is(err, context.Canceled):
		return BinaryReply{Kind: ReplyInterrupted}
	case errors.As(err, &se) || errors.Is(err, ErrSerialization):
		return BinaryReply{Kind: ReplySerializationError, Message: err.Error()}
	case errors.As(err, &ed) || errors.Is(err, ErrEntityDefect):
		return BinaryReply{Kind: ReplyDefect, Message: err.Error()}
	default:
		encoded, encErr := m.recipient.Codec().EncodeError(err)
		if encErr != nil {
			return BinaryReply{Kind: ReplySerializationError, Message: (&SerializationError{Action: "encode a stream failure", Err: encErr}).Error()}
		}
		return BinaryReply{Kind: ReplyStreamFailure, Body: encoded}
	}
}

func (m *entityManager[Msg]) getOrStart(entityID string) (*runningEntity[Msg], error) {
	for {
		m.mu.Lock()
		if ent, ok := m.running[entityID]; ok {
			m.mu.Unlock()
			return ent, nil
		}
		beforeCollections := m.collections
		if m.closed || !m.isOnLocalShards(entityID) || (!m.recipient.IsTopic() && m.sharding.isShuttingDown.Load()) {
			m.mu.Unlock()
			return nil, &EntityNotManagedByThisPodError{EntityID: entityID}
		}
		m.mu.Unlock()

		candidate := newRunningEntity[Msg](entityID, time.Now())

		m.mu.Lock()
		if ent, ok := m.running[entityID]; ok {
			m.mu.Unlock()
			return ent, nil
		}
		if m.closed || !m.isOnLocalShards(entityID) || (!m.recipient.IsTopic() && m.sharding.isShuttingDown.Load()) {
			m.mu.Unlock()
			return nil, &EntityNotManagedByThisPodError{EntityID: entityID}
		}
		if m.collections != beforeCollections {
			m.mu.Unlock()
			continue
		}
		m.running[entityID] = candidate
		m.mu.Unlock()

		m.cfg.Metrics.AddEntities(m.cfg.Role, m.recipient.Name(), 1)
		go m.runEntity(candidate)
		return candidate, nil
	}
}

func (m *entityManager[Msg]) runEntity(ent *runningEntity[Msg]) {
	defer ent.markTerminated()

	entityCtx, entityCancel := context.WithCancel(context.Background())
	defer entityCancel()

	runInner := func(ctx context.Context) error {
		select {
		case <-ent.terminatedCh:
			return nil
		default:
		}
		m.lifecycle(ctx, ent)
		return nil
	}

	err, panicked, _ := callWithRecover(func() error {
		if m.interceptor.AroundEntity != nil {
			return m.interceptor.AroundEntity(entityCtx, m.recipient, ent.entityID, runInner)
		}
		return runInner(entityCtx)
	})
	if err != nil {
		if panicked {
			m.cfg.Logger.Error("entity interceptor panicked", "type", m.recipient.Name(), "entity", ent.entityID, "err", err)
		} else {
			m.cfg.Logger.Error("entity interceptor failed", "type", m.recipient.Name(), "entity", ent.entityID, "err", err)
		}
		m.failToStart(ent, err)
		m.remove(ent)
	}
}

func (m *entityManager[Msg]) lifecycle(ctx context.Context, ent *runningEntity[Msg]) {
	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()

	var handler EntityHandler[Msg]
	var cleanup func(context.Context) error
	startErr, panicked, _ := callWithRecover(func() error {
		var err error
		handler, cleanup, err = m.behavior(handlerCtx, ent.entityID)
		return err
	})

	if startErr != nil {
		if panicked {
			m.cfg.Logger.Error("entity behavior panicked on startup", "type", m.recipient.Name(), "entity", ent.entityID, "err", startErr)
		} else {
			m.cfg.Logger.Error("failed to start entity", "type", m.recipient.Name(), "entity", ent.entityID, "err", startErr)
			startErr = &EntityDefectError{Message: fmt.Sprintf("failed to start %s %s: %v", m.recipient.Name(), ent.entityID, startErr)}
		}
		m.failToStart(ent, startErr)
		m.remove(ent)
		return
	}

	var loopsWG sync.WaitGroup
	var workersWG sync.WaitGroup

	// Concurrent mailbox loop.
	loopsWG.Add(1)
	go func() {
		defer loopsWG.Done()
		for {
			env, ok := ent.concurrentMailbox.pop(handlerCtx)
			if !ok {
				return
			}
			workersWG.Add(1)
			go func(e *envelope[Msg]) {
				defer workersWG.Done()
				m.processEnvelope(handlerCtx, ent, handler, e)
			}(env)
		}
	}()

	// Main mailbox loop (sequential or bounded/unbounded concurrent).
	loopsWG.Add(1)
	go func() {
		defer loopsWG.Done()
		if m.sequential {
			for {
				env, ok := ent.mailbox.pop(handlerCtx)
				if !ok {
					return
				}
				m.processEnvelope(handlerCtx, ent, handler, env)
			}
		}

		var sem chan struct{}
		if m.opts.Concurrency <= maxBoundedConcurrency {
			sem = make(chan struct{}, m.opts.Concurrency)
		}
		for {
			env, ok := ent.mailbox.pop(handlerCtx)
			if !ok {
				return
			}
			if sem != nil {
				select {
				case sem <- struct{}{}:
				case <-handlerCtx.Done():
					m.finish(ent, env, handlerOutcome{err: &EntityInterruptedError{EntityType: m.recipient.Name(), EntityID: ent.entityID}})
					return
				}
			}
			workersWG.Add(1)
			go func(e *envelope[Msg]) {
				defer workersWG.Done()
				if sem != nil {
					defer func() { <-sem }()
				}
				m.processEnvelope(handlerCtx, ent, handler, e)
			}(env)
		}
	}()

	// Wait until entity starts closing.
	<-ent.closingCh

	// Wait up to EntityTerminationTimeout for in-flight messages and open streams to drain.
	drainTimer := time.NewTimer(m.cfg.EntityTerminationTimeout)
	drained := false
	select {
	case <-ent.drainedCh:
		drained = true
	case <-drainTimer.C:
	}
	drainTimer.Stop()

	if !drained {
		m.cfg.Logger.Warn("entity did not drain within termination timeout, interrupting messages",
			"type", m.recipient.Name(), "entity", ent.entityID, "timeout", m.cfg.EntityTerminationTimeout)
	}

	cancelHandler()
	loopsWG.Wait()

	// Wait for active worker goroutines to unwind after cancellation, bounded by an additional EntityTerminationTimeout
	// so stuck handlers that ignore ctx.Done() cannot block cleanup or removal forever.
	workersDone := make(chan struct{})
	go func() {
		workersWG.Wait()
		close(workersDone)
	}()
	workerTimer := time.NewTimer(m.cfg.EntityTerminationTimeout)
	select {
	case <-workersDone:
	case <-workerTimer.C:
	}
	workerTimer.Stop()

	m.finishQueued(ent, handlerOutcome{err: &EntityInterruptedError{EntityType: m.recipient.Name(), EntityID: ent.entityID}})

	if cleanup != nil {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), m.cfg.EntityTerminationTimeout)
		cleanErr, cleanPanicked, _ := callWithRecover(func() error {
			return cleanup(cleanupCtx)
		})
		cancelCleanup()
		if cleanErr != nil {
			m.cfg.Logger.Error("entity cleanup failed", "type", m.recipient.Name(), "entity", ent.entityID, "panicked", cleanPanicked, "err", cleanErr)
		}
	}

	m.remove(ent)
}

func (m *entityManager[Msg]) processEnvelope(
	entityCtx context.Context,
	ent *runningEntity[Msg],
	handler EntityHandler[Msg],
	env *envelope[Msg],
) {
	msgCtx := entityCtx
	if env.uninterruptible {
		msgCtx = context.WithoutCancel(entityCtx)
	}
	runCtx, runCancel := context.WithCancel(msgCtx)
	defer runCancel()

	env.mu.Lock()
	if env.state != envelopeQueued {
		env.mu.Unlock()
		m.finish(ent, env, handlerOutcome{err: &EntityInterruptedError{EntityType: m.recipient.Name(), EntityID: ent.entityID}})
		return
	}
	env.state = envelopeRunning
	env.cancelFn = runCancel
	env.mu.Unlock()

	if ent.died.Load() {
		m.finish(ent, env, handlerOutcome{err: &EntityInterruptedError{EntityType: m.recipient.Name(), EntityID: ent.entityID}})
		return
	}

	var val any
	err, panicked, _ := callWithRecover(func() error {
		next := func(c context.Context) (any, error) {
			return handler.Handle(c, env.msg)
		}
		var hErr error
		if m.interceptor.AroundMessage != nil {
			val, hErr = m.interceptor.AroundMessage(runCtx, m.recipient, ent.entityID, env.msg, next)
		} else {
			val, hErr = next(runCtx)
		}
		return hErr
	})

	env.mu.Lock()
	env.state = envelopeDone
	env.cancelFn = nil
	env.mu.Unlock()

	if panicked {
		ent.died.Store(true)
		ent.markDrained()
		m.cfg.Logger.Error("entity panicked while processing message, stopping it",
			"type", m.recipient.Name(), "entity", ent.entityID, "err", err)
		m.stopInBackground(ent, nil)
		m.finish(ent, env, handlerOutcome{err: err, isDefect: true})
		return
	}

	if err == nil {
		if sr, ok := val.(streamResponder); ok {
			tracked := &trackedStreamReply{
				usesIn: sr.usesInput(),
				runFn: func(streamCtx context.Context, in *Stream[any], emit func(any) error) error {
					return m.trackStream(streamCtx, ent, sr, in, emit)
				},
			}
			m.finish(ent, env, handlerOutcome{val: tracked})
			return
		}
	}

	m.finish(ent, env, handlerOutcome{val: val, err: err})
}

func (m *entityManager[Msg]) trackStream(
	ctx context.Context,
	ent *runningEntity[Msg],
	sr streamResponder,
	in *Stream[any],
	emit func(any) error,
) error {
	ent.mu.Lock()
	if ent.closing {
		ent.mu.Unlock()
		return &retryableError{err: &EntityNotManagedByThisPodError{EntityID: ent.entityID}}
	}
	ent.streams++
	ent.mu.Unlock()

	defer m.release(ent, true)

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	// Cancel stream immediately if the entity starts closing.
	watchDone := make(chan struct{})
	var closingCancelled atomic.Bool
	go func() {
		select {
		case <-ent.closingCh:
			closingCancelled.Store(true)
			cancelStream()
		case <-watchDone:
		}
	}()

	err, _, _ := callWithRecover(func() error {
		return sr.runUntyped(streamCtx, in, emit)
	})
	close(watchDone)

	if closingCancelled.Load() && err != nil && errors.Is(err, context.Canceled) {
		return ErrStreamCancelled
	}
	return err
}

func (m *entityManager[Msg]) finish(ent *runningEntity[Msg], env *envelope[Msg], out handlerOutcome) {
	select {
	case env.resultCh <- out:
	default:
	}
	m.release(ent, false)
}

func (m *entityManager[Msg]) release(ent *runningEntity[Msg], isStream bool) {
	now := time.Now()
	ent.mu.Lock()
	if isStream {
		ent.streams--
	} else {
		ent.pending--
	}
	ent.lastActive = now
	shouldDrain := ent.closing && ent.isIdleLocked()
	ent.mu.Unlock()

	if shouldDrain {
		ent.markDrained()
	}
}

func (m *entityManager[Msg]) stopInBackground(
	ent *runningEntity[Msg],
	condition func(idle bool, lastActive time.Time) bool,
) {
	ent.mu.Lock()
	if ent.closing || (condition != nil && !condition(ent.isIdleLocked(), ent.lastActive)) {
		ent.mu.Unlock()
		return
	}
	ent.closing = true
	idle := ent.isIdleLocked()
	ent.mu.Unlock()

	ent.markClosing()
	if idle {
		ent.markDrained()
	}
	m.abandonIfStuck(ent)
}

func (m *entityManager[Msg]) abandonIfStuck(ent *runningEntity[Msg]) {
	go func() {
		timer := time.NewTimer(m.cfg.EntityTerminationTimeout * 2)
		defer timer.Stop()

		select {
		case <-ent.terminatedCh:
			return
		case <-timer.C:
			ent.abandoned.Store(true)
			m.cfg.Logger.Warn("entity did not terminate within twice termination timeout, leaving in background",
				"type", m.recipient.Name(), "entity", ent.entityID)
			m.finishMailboxes(ent, handlerOutcome{err: &EntityInterruptedError{EntityType: m.recipient.Name(), EntityID: ent.entityID}})
			ent.markTerminated()
			m.remove(ent)
		}
	}()
}

func (m *entityManager[Msg]) failToStart(ent *runningEntity[Msg], err error) {
	m.stopInBackground(ent, nil)
	m.finishQueued(ent, handlerOutcome{err: err, isDefect: true})
}

func (m *entityManager[Msg]) finishQueued(ent *runningEntity[Msg], out handlerOutcome) {
	for {
		m.finishMailboxes(ent, out)
		ent.mu.Lock()
		pending := ent.pending
		ent.mu.Unlock()
		if pending <= 0 || ent.abandoned.Load() {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func (m *entityManager[Msg]) finishMailboxes(ent *runningEntity[Msg], out handlerOutcome) {
	for _, env := range ent.mailbox.drainAll() {
		m.finish(ent, env, out)
	}
	for _, env := range ent.concurrentMailbox.drainAll() {
		m.finish(ent, env, out)
	}
}

func (m *entityManager[Msg]) remove(ent *runningEntity[Msg]) {
	m.mu.Lock()
	cur, ok := m.running[ent.entityID]
	removed := false
	if ok && cur == ent {
		delete(m.running, ent.entityID)
		removed = true
	}
	m.mu.Unlock()

	if removed {
		m.cfg.Metrics.AddEntities(m.cfg.Role, m.recipient.Name(), -1)
	}
}

func (m *entityManager[Msg]) terminateEntity(entityID string) {
	m.mu.Lock()
	ent := m.running[entityID]
	m.mu.Unlock()
	if ent != nil {
		m.stopInBackground(ent, nil)
	}
}

func (m *entityManager[Msg]) entityIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.running))
	for id := range m.running {
		ids = append(ids, id)
	}
	return ids
}

func (m *entityManager[Msg]) terminateEntitiesOnShards(shards map[ShardID]struct{}) {
	if m.recipient.IsTopic() {
		return
	}
	m.mu.Lock()
	m.collections++
	var toStop []*runningEntity[Msg]
	for entityID, ent := range m.running {
		shardID := m.sharding.GetShardID(m.recipient, entityID)
		if _, ok := shards[shardID]; ok {
			toStop = append(toStop, ent)
		}
	}
	m.mu.Unlock()

	m.stopAll(toStop)
}

func (m *entityManager[Msg]) terminateAllEntities() {
	m.mu.Lock()
	m.collections++
	toStop := make([]*runningEntity[Msg], 0, len(m.running))
	for _, ent := range m.running {
		toStop = append(toStop, ent)
	}
	m.mu.Unlock()

	m.stopAll(toStop)
}

func (m *entityManager[Msg]) stopAll(entities []*runningEntity[Msg]) {
	var wg sync.WaitGroup
	for _, ent := range entities {
		wg.Add(1)
		go func(e *runningEntity[Msg]) {
			defer wg.Done()
			m.stopInBackground(e, nil)
			<-e.terminatedCh
		}(ent)
	}
	wg.Wait()
}

func (m *entityManager[Msg]) close() {
	m.closeOnce.Do(func() {
		m.reapCancel()
		m.reapWG.Wait()

		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()

		m.terminateAllEntities()
	})
}
