package hub_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/espen7/shard/internal/hub"
)

func TestHubPublishSubscribe(t *testing.T) {
	t.Run("multiple subscribers receive published events", func(t *testing.T) {
		h := hub.New[int](8)
		defer h.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sub1 := h.Subscribe(ctx)
		sub2 := h.Subscribe(ctx)

		h.Publish(1)
		h.Publish(2)

		for _, ch := range []<-chan int{sub1, sub2} {
			if got := <-ch; got != 1 {
				t.Fatalf("expected 1, got %d", got)
			}
			if got := <-ch; got != 2 {
				t.Fatalf("expected 2, got %d", got)
			}
		}
	})

	t.Run("slow subscriber drops oldest and keeps latest", func(t *testing.T) {
		h := hub.New[int](1)
		defer h.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sub := h.Subscribe(ctx)
		h.Publish(10)
		h.Publish(20)
		h.Publish(30)

		if got := <-sub; got != 30 {
			t.Fatalf("expected latest event 30, got %d", got)
		}
	})

	t.Run("cancelling subscriber context closes its channel", func(t *testing.T) {
		h := hub.New[string](4)
		defer h.Close()

		ctx, cancel := context.WithCancel(context.Background())
		sub := h.Subscribe(ctx)
		cancel()

		select {
		case _, ok := <-sub:
			if ok {
				t.Fatal("expected channel to be closed")
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for subscriber channel to close")
		}
	})

	t.Run("concurrent publish and unsubscribe is race-free", func(t *testing.T) {
		h := hub.New[int](4)
		var wg sync.WaitGroup

		for i := range 8 {
			wg.Add(1)
			go func(base int) {
				defer wg.Done()
				ctx, cancel := context.WithCancel(context.Background())
				ch := h.Subscribe(ctx)
				go func() {
					for range ch {
					}
				}()
				for j := range 50 {
					h.Publish(base*100 + j)
				}
				cancel()
			}(i)
		}
		wg.Wait()
		h.Close()
	})
}
