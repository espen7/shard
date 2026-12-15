package hub

import (
	"context"
	"sync"
)

type subscriber[T any] struct {
	ch     chan T
	done   chan struct{}
	closed bool
}

// Hub broadcasts events of type T to active subscribers without blocking publishers.
// Slow subscribers drop older unread events or skip when full, depending on buffer capacity,
// and subscriptions are removed cleanly when their context is cancelled or Hub is closed.
type Hub[T any] struct {
	mu      sync.RWMutex
	subs    map[uint64]*subscriber[T]
	nextID  uint64
	bufSize int
	closed  bool
}

// New creates a Hub whose subscriber channels use bufSize buffering (minimum 1).
func New[T any](bufSize int) *Hub[T] {
	if bufSize < 1 {
		bufSize = 1
	}
	return &Hub[T]{
		subs:    make(map[uint64]*subscriber[T]),
		bufSize: bufSize,
	}
}

// Subscribe registers a subscriber tied to ctx.
// When ctx is cancelled or the Hub is closed, the returned channel is closed by the Hub.
func (h *Hub[T]) Subscribe(ctx context.Context) <-chan T {
	ch := make(chan T, h.bufSize)

	h.mu.Lock()
	if h.closed || ctx.Err() != nil {
		h.mu.Unlock()
		close(ch)
		return ch
	}
	id := h.nextID
	h.nextID++
	sub := &subscriber[T]{
		ch:   ch,
		done: make(chan struct{}),
	}
	h.subs[id] = sub
	h.mu.Unlock()

	go func() {
		select {
		case <-ctx.Done():
			h.remove(id)
		case <-sub.done:
		}
	}()

	return ch
}

// Publish sends event to all currently registered subscribers.
// If a subscriber channel is full, the oldest unread value is evicted so the latest event is preserved.
func (h *Hub[T]) Publish(event T) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	for _, sub := range h.subs {
		if sub.closed {
			continue
		}
		select {
		case sub.ch <- event:
		default:
			// Evict oldest buffered event so subscribers (such as assignment watchers) see the latest state.
			select {
			case <-sub.ch:
			default:
			}
			select {
			case sub.ch <- event:
			default:
			}
		}
	}
}

// Close closes the Hub and all active subscriber channels.
func (h *Hub[T]) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	subs := make([]*subscriber[T], 0, len(h.subs))
	for id, sub := range h.subs {
		subs = append(subs, sub)
		delete(h.subs, id)
	}
	h.mu.Unlock()

	for _, sub := range subs {
		sub.closed = true
		close(sub.done)
		close(sub.ch)
	}
}

func (h *Hub[T]) remove(id uint64) {
	h.mu.Lock()
	sub, ok := h.subs[id]
	if ok {
		delete(h.subs, id)
		sub.closed = true
	}
	h.mu.Unlock()

	if ok {
		close(sub.done)
		close(sub.ch)
	}
}
