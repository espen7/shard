package shard

import (
	"context"
	"errors"
	"io"
	"iter"
	"sync"
)

// Stream delivers a sequence of values of type T with backpressure and cancellation.
// The producer owns dataCh via StreamWriter and closes it upon completion;
// the consumer signals early cancellation by calling Close (closing doneCh).
type Stream[T any] struct {
	dataCh <-chan T
	doneCh chan struct{}
	once   sync.Once

	mu      sync.Mutex
	termErr error
	hasErr  bool
}

// StreamWriter is the sender side of a Stream.
type StreamWriter[T any] struct {
	dataCh chan<- T
	stream *Stream[T]
	once   sync.Once
}

// NewStream creates a linked Stream and StreamWriter with the given buffer size.
func NewStream[T any](bufSize int) (*Stream[T], *StreamWriter[T]) {
	if bufSize < 0 {
		bufSize = 0
	}
	ch := make(chan T, bufSize)
	s := &Stream[T]{
		dataCh: ch,
		doneCh: make(chan struct{}),
	}
	w := &StreamWriter[T]{
		dataCh: ch,
		stream: s,
	}
	return s, w
}

// Send writes v to the stream, blocking until received, ctx cancels, or the consumer closes the stream.
func (w *StreamWriter[T]) Send(ctx context.Context, v T) error {
	select {
	case <-w.stream.doneCh:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	select {
	case w.dataCh <- v:
		return nil
	case <-w.stream.doneCh:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done returns a channel closed when the consumer closes the Stream.
func (w *StreamWriter[T]) Done() <-chan struct{} {
	return w.stream.doneCh
}

// CloseWithError terminates the stream, recording err (or io.EOF when nil) and closing the data channel.
func (w *StreamWriter[T]) CloseWithError(err error) {
	w.once.Do(func() {
		w.stream.mu.Lock()
		if err != nil {
			w.stream.termErr = err
		} else {
			w.stream.termErr = io.EOF
		}
		w.stream.hasErr = true
		w.stream.mu.Unlock()
		close(w.dataCh)
	})
}

// Next reads the next element from the stream.
// It returns io.EOF on clean end of stream or the terminal error passed to CloseWithError.
func (s *Stream[T]) Next(ctx context.Context) (T, error) {
	var zero T
	select {
	case <-s.doneCh:
		return zero, s.terminalOr(io.ErrClosedPipe)
	case <-ctx.Done():
		return zero, ctx.Err()
	case v, ok := <-s.dataCh:
		if !ok {
			return zero, s.terminalOr(io.EOF)
		}
		return v, nil
	}
}

// Close signals the producer to stop sending and releases consumer interest.
func (s *Stream[T]) Close() error {
	s.once.Do(func() {
		close(s.doneCh)
	})
	return nil
}

// All returns a Go iterator yielding elements until io.EOF or an error occurs.
// The stream is automatically closed when iteration finishes or breaks early.
func (s *Stream[T]) All(ctx context.Context) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		defer func() {
			// Stream.Close never returns a non-nil error.
			_ = s.Close()
		}()
		for {
			v, err := s.Next(ctx)
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			if !yield(v, nil) {
				return
			}
		}
	}
}

func (s *Stream[T]) terminalOr(fallback error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hasErr && s.termErr != nil {
		return s.termErr
	}
	return fallback
}

// StreamFromSlice creates a pre-populated closed Stream yielding items in order.
func StreamFromSlice[T any](items []T) *Stream[T] {
	s, w := NewStream[T](len(items))
	for _, item := range items {
		// Buffer capacity equals len(items), so Send cannot block.
		_ = w.Send(context.Background(), item)
	}
	w.CloseWithError(nil)
	return s
}

// EmptyStream returns a closed Stream with no elements.
func EmptyStream[T any]() *Stream[T] {
	s, w := NewStream[T](0)
	w.CloseWithError(nil)
	return s
}
