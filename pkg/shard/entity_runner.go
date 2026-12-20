package shard

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type envelopeState uint8

const (
	envelopeQueued envelopeState = iota
	envelopeRunning
	envelopeDone
)

type handlerOutcome struct {
	val      any
	err      error
	isDefect bool
}

type envelope[Msg any] struct {
	msg             Msg
	uninterruptible bool
	resultCh        chan handlerOutcome

	mu       sync.Mutex
	state    envelopeState
	cancelFn context.CancelFunc
}

func newEnvelope[Msg any](msg Msg) *envelope[Msg] {
	return &envelope[Msg]{
		msg:             msg,
		uninterruptible: isUninterruptibleMessage(msg),
		resultCh:        make(chan handlerOutcome, 1),
		state:           envelopeQueued,
	}
}

func (e *envelope[Msg]) cancel() {
	if e.uninterruptible {
		return
	}
	e.mu.Lock()
	var cancelFn context.CancelFunc
	switch e.state {
	case envelopeQueued:
		e.state = envelopeDone
	case envelopeRunning:
		e.state = envelopeDone
		cancelFn = e.cancelFn
	}
	e.mu.Unlock()
	if cancelFn != nil {
		cancelFn()
	}
}

// unboundedQueue is a mutex-guarded FIFO queue with a coalesced 1-buffered notification channel.
type unboundedQueue[Msg any] struct {
	mu       sync.Mutex
	items    []*envelope[Msg]
	notifyCh chan struct{}
}

func newUnboundedQueue[Msg any]() *unboundedQueue[Msg] {
	return &unboundedQueue[Msg]{
		notifyCh: make(chan struct{}, 1),
	}
}

func (q *unboundedQueue[Msg]) push(env *envelope[Msg]) {
	q.mu.Lock()
	q.items = append(q.items, env)
	q.mu.Unlock()

	select {
	case q.notifyCh <- struct{}{}:
	default:
	}
}

func (q *unboundedQueue[Msg]) pop(ctx context.Context) (*envelope[Msg], bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			env := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			}
			more := len(q.items) > 0
			q.mu.Unlock()
			if more {
				select {
				case q.notifyCh <- struct{}{}:
				default:
				}
			}
			return env, true
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-q.notifyCh:
		}
	}
}

func (q *unboundedQueue[Msg]) drainAll() []*envelope[Msg] {
	q.mu.Lock()
	if len(q.items) == 0 {
		q.mu.Unlock()
		return nil
	}
	out := q.items
	q.items = nil
	q.mu.Unlock()
	return out
}

type runningEntity[Msg any] struct {
	entityID          string
	mailbox           *unboundedQueue[Msg]
	concurrentMailbox *unboundedQueue[Msg]

	mu         sync.Mutex
	pending    int
	streams    int
	closing    bool
	lastActive time.Time

	died           atomic.Bool
	drainedCh      chan struct{}
	drainedOnce    sync.Once
	closingCh      chan struct{}
	closingOnce    sync.Once
	terminatedCh   chan struct{}
	terminatedOnce sync.Once
	abandoned      atomic.Bool
}

func newRunningEntity[Msg any](entityID string, now time.Time) *runningEntity[Msg] {
	return &runningEntity[Msg]{
		entityID:          entityID,
		mailbox:           newUnboundedQueue[Msg](),
		concurrentMailbox: newUnboundedQueue[Msg](),
		lastActive:        now,
		drainedCh:         make(chan struct{}),
		closingCh:         make(chan struct{}),
		terminatedCh:      make(chan struct{}),
	}
}

func (e *runningEntity[Msg]) isIdleLocked() bool {
	return e.pending == 0 && e.streams == 0
}

func (e *runningEntity[Msg]) markDrained() {
	e.drainedOnce.Do(func() {
		close(e.drainedCh)
	})
}

func (e *runningEntity[Msg]) markClosing() {
	e.closingOnce.Do(func() {
		close(e.closingCh)
	})
}

func (e *runningEntity[Msg]) markTerminated() {
	e.terminatedOnce.Do(func() {
		close(e.terminatedCh)
	})
}

type trackedStreamReply struct {
	usesIn bool
	runFn  func(ctx context.Context, in *Stream[any], emit func(any) error) error
}

func (t *trackedStreamReply) usesInput() bool { return t.usesIn }
func (t *trackedStreamReply) runUntyped(ctx context.Context, in *Stream[any], emit func(any) error) error {
	return t.runFn(ctx, in, emit)
}

func callWithRecover(fn func() error) (err error, panicked bool, panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			panicVal = r
			err = &EntityDefectError{Message: fmt.Sprintf("entity died with panic: %v", r)}
		}
	}()
	err = fn()
	return err, false, nil
}
