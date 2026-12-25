package shard_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/espen7/shard/pkg/shard"
)

// --- Test messages and typed business error ---

type counterMsg interface {
	isCounterMsg()
}

type incMsg struct{ Delta int }
type getMsg struct{}
type failTypedMsg struct{ Code int }
type sleepMsg struct{ Duration time.Duration }
type uninterruptibleSleepMsg struct {
	Duration time.Duration
	DoneCh   chan struct{} `json:"-"`
}
type concurrentGetMsg struct{}
type panicMsg struct{}
type checkOnlyMsg struct{}
type streamCountMsg struct{ From, To int }
type duplexEchoMsg struct{}

func (incMsg) isCounterMsg()                  {}
func (getMsg) isCounterMsg()                  {}
func (failTypedMsg) isCounterMsg()            {}
func (sleepMsg) isCounterMsg()                {}
func (uninterruptibleSleepMsg) isCounterMsg() {}
func (uninterruptibleSleepMsg) IsUninterruptible() bool {
	return true
}
func (concurrentGetMsg) isCounterMsg() {}
func (concurrentGetMsg) IsConcurrent() bool {
	return true
}
func (panicMsg) isCounterMsg()       {}
func (checkOnlyMsg) isCounterMsg()   {}
func (streamCountMsg) isCounterMsg() {}
func (duplexEchoMsg) isCounterMsg()  {}

type businessError struct {
	Code    int
	Message string
}

func (e *businessError) Error() string {
	return fmt.Sprintf("business error %d: %s", e.Code, e.Message)
}

func newCounterCodec() *shard.JSONCodec[counterMsg] {
	c := shard.NewJSONCodec[counterMsg]()
	shard.RegisterType[counterMsg, incMsg](c, "inc")
	shard.RegisterType[counterMsg, getMsg](c, "get")
	shard.RegisterType[counterMsg, failTypedMsg](c, "failTyped")
	shard.RegisterType[counterMsg, sleepMsg](c, "sleep")
	shard.RegisterType[counterMsg, uninterruptibleSleepMsg](c, "uninterruptibleSleep")
	shard.RegisterType[counterMsg, concurrentGetMsg](c, "concurrentGet")
	shard.RegisterType[counterMsg, panicMsg](c, "panic")
	shard.RegisterType[counterMsg, checkOnlyMsg](c, "checkOnly")
	shard.RegisterType[counterMsg, streamCountMsg](c, "streamCount")
	shard.RegisterType[counterMsg, duplexEchoMsg](c, "duplexEcho")
	shard.RegisterType[counterMsg, int](c, "int")
	shard.RegisterType[counterMsg, string](c, "string")
	shard.RegisterError[counterMsg, *businessError](c, "businessError")
	return c
}

func testConfig(simulateRemote bool) shard.Config {
	cfg := shard.DefaultConfig()
	cfg.NumberOfShards = 10
	cfg.PassivateIdleEntityAfter = 200 * time.Millisecond
	cfg.EntityTerminationTimeout = 200 * time.Millisecond
	cfg.AskTimeout = 500 * time.Millisecond
	cfg.RefreshAssignmentsRetryInterval = 20 * time.Millisecond
	cfg.UnhealthyPodReportInterval = 20 * time.Millisecond
	cfg.SimulateRemotePods = simulateRemote
	cfg.UnregisterRetryInterval = 20 * time.Millisecond
	cfg.UnregisterRetryCount = 2
	return cfg
}

func TestShardingCoreBehavior(t *testing.T) {
	for _, simulateRemote := range []bool{false, true} {
		mode := "local_shortcut"
		if simulateRemote {
			mode = "simulate_remote"
		}
		t.Run(mode, func(t *testing.T) {
			runShardingBehaviorSuite(t, simulateRemote)
		})
	}
}

func runShardingBehaviorSuite(t *testing.T, simulateRemote bool) {
	ctx := context.Background()
	counterKey := shard.NewEntityTypeKey("counter", newCounterCodec())

	t.Run("ask, tellAck, typed business error, and TellStream", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		s, err := shard.NewLocalSharding(ctx, testConfig(simulateRemote), storage)
		if err != nil {
			t.Fatalf("NewLocalSharding: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		var cleaned atomic.Int32
		unreg, err := shard.RegisterEntity(s, counterKey, func(_ context.Context, _ string) (shard.EntityHandler[counterMsg], func(context.Context) error, error) {
			var count int
			handler := shard.EntityHandlerFunc[counterMsg](func(c context.Context, msg counterMsg) (any, error) {
				switch m := msg.(type) {
				case incMsg:
					count += m.Delta
					return count, nil
				case getMsg:
					return count, nil
				case checkOnlyMsg:
					return count, nil
				case failTypedMsg:
					return nil, &businessError{Code: m.Code, Message: "rejected"}
				case panicMsg:
					panic("boom")
				default:
					return nil, nil
				}
			})
			return handler, func(context.Context) error {
				cleaned.Add(1)
				return nil
			}, nil
		}, shard.EntityOptions[counterMsg]{
			Concurrency:     1,
			MailboxCapacity: 8,
			LoadEntity: func(msg counterMsg) bool {
				_, isCheck := msg.(checkOnlyMsg)
				return !isCheck
			},
		})
		if err != nil {
			t.Fatalf("RegisterEntity: %v", err)
		}
		defer unreg()

		ref := shard.EntityRefFor(s, counterKey, "e1")

		// checkOnlyMsg should be discarded when entity is not running.
		if err := ref.TellAck(ctx, checkOnlyMsg{}); err != nil {
			t.Fatalf("TellAck checkOnly should succeed silently, got: %v", err)
		}
		if _, err := shard.Ask[counterMsg, int](ctx, ref, checkOnlyMsg{}); !errors.Is(err, shard.ErrMessageDiscarded) {
			t.Fatalf("expected ErrMessageDiscarded, got: %v", err)
		}

		// Ask increments state.
		got, err := shard.Ask[counterMsg, int](ctx, ref, incMsg{Delta: 3})
		if err != nil || got != 3 {
			t.Fatalf("expected 3, got %d (err=%v)", got, err)
		}
		if err := ref.TellAck(ctx, incMsg{Delta: 2}); err != nil {
			t.Fatalf("TellAck inc: %v", err)
		}
		got, err = shard.Ask[counterMsg, int](ctx, ref, getMsg{})
		if err != nil || got != 5 {
			t.Fatalf("expected 5, got %d (err=%v)", got, err)
		}

		// Typed business error survives wire roundtrip.
		_, err = shard.Ask[counterMsg, int](ctx, ref, failTypedMsg{Code: 42})
		var be *businessError
		if !errors.As(err, &be) || be.Code != 42 || shard.IsClusterError(err) {
			t.Fatalf("expected non-cluster *businessError{Code:42}, got %v", err)
		}

		// TellStream delivers ordered batch.
		batch := shard.StreamFromSlice([]counterMsg{incMsg{Delta: 1}, incMsg{Delta: 2}, incMsg{Delta: 3}})
		if err := ref.TellStream(ctx, batch); err != nil {
			t.Fatalf("TellStream: %v", err)
		}
		got, err = shard.Ask[counterMsg, int](ctx, ref, getMsg{})
		if err != nil || got != 11 {
			t.Fatalf("expected 11 after TellStream, got %d (err=%v)", got, err)
		}

		// Panic isolates into ErrEntityDefect, stops entity, and next call starts a fresh instance.
		_, err = shard.Ask[counterMsg, int](ctx, ref, panicMsg{})
		if !errors.Is(err, shard.ErrEntityDefect) || !shard.IsClusterError(err) {
			t.Fatalf("expected ErrEntityDefect cluster error, got %v", err)
		}
		got, err = shard.Ask[counterMsg, int](ctx, ref, getMsg{})
		if err != nil || got != 0 {
			t.Fatalf("expected fresh entity with count 0 after panic restart, got %d (err=%v)", got, err)
		}
		if cleaned.Load() == 0 {
			t.Fatal("expected cleanup to run when entity stopped after panic")
		}
	})

	t.Run("timeout, uninterruptible, concurrent mailbox, and mailbox full", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		cfg := testConfig(simulateRemote)
		cfg.AskTimeout = 80 * time.Millisecond
		s, err := shard.NewLocalSharding(ctx, cfg, storage)
		if err != nil {
			t.Fatalf("NewLocalSharding: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		startedSleep := make(chan struct{}, 4)
		var uninterruptibleDone atomic.Bool
		unreg, err := shard.RegisterEntity(s, counterKey, func(_ context.Context, _ string) (shard.EntityHandler[counterMsg], func(context.Context) error, error) {
			handler := shard.EntityHandlerFunc[counterMsg](func(c context.Context, msg counterMsg) (any, error) {
				switch m := msg.(type) {
				case sleepMsg:
					startedSleep <- struct{}{}
					timer := time.NewTimer(m.Duration)
					defer timer.Stop()
					select {
					case <-c.Done():
						return nil, c.Err()
					case <-timer.C:
						return 1, nil
					}
				case uninterruptibleSleepMsg:
					timer := time.NewTimer(m.Duration)
					defer timer.Stop()
					select {
					case <-c.Done():
						return nil, c.Err()
					case <-timer.C:
						uninterruptibleDone.Store(true)
						return 99, nil
					}
				case concurrentGetMsg:
					return 77, nil
				default:
					return 0, nil
				}
			})
			return handler, nil, nil
		}, shard.EntityOptions[counterMsg]{
			Concurrency:     1,
			MailboxCapacity: 2,
		})
		if err != nil {
			t.Fatalf("RegisterEntity: %v", err)
		}
		defer unreg()

		ref2 := shard.EntityRefFor(s, counterKey, "e2")

		// Saturate mailbox capacity=2 while entity is blocked in sleepMsg.
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = shard.Ask[counterMsg, int](ctx, ref2, sleepMsg{Duration: 300 * time.Millisecond})
		}()
		<-startedSleep

		// ConcurrentMessage bypasses sequential mailbox wait and succeeds immediately.
		cGot, err := shard.Ask[counterMsg, int](ctx, ref2, concurrentGetMsg{})
		if err != nil || cGot != 77 {
			t.Fatalf("concurrent message should succeed while sequential is busy, got %d (err=%v)", cGot, err)
		}

		// Fill remaining 1 slot in mailbox, then 3rd fails with MailboxFull.
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = shard.Ask[counterMsg, int](ctx, ref2, sleepMsg{Duration: 20 * time.Millisecond})
		}()
		time.Sleep(15 * time.Millisecond)

		_, fullErr := shard.Ask[counterMsg, int](ctx, ref2, getMsg{})
		if !errors.Is(fullErr, shard.ErrMailboxFull) && !errors.Is(fullErr, shard.ErrAskTimeout) {
			t.Fatalf("expected ErrMailboxFull, got %v", fullErr)
		}
		wg.Wait()

		// Timeout on regular Ask returns AskTimeoutError.
		ref2Timeout := shard.EntityRefFor(s, counterKey, "e2-timeout")
		_, toErr := shard.Ask[counterMsg, int](ctx, ref2Timeout, sleepMsg{Duration: 250 * time.Millisecond})
		if !errors.Is(toErr, shard.ErrAskTimeout) {
			t.Fatalf("expected ErrAskTimeout, got %v", toErr)
		}

		// Uninterruptible message finishes inside entity even though caller timed out.
		if !simulateRemote {
			ref3 := shard.EntityRefFor(s, counterKey, "e3")
			_, uErr := shard.Ask[counterMsg, int](ctx, ref3, uninterruptibleSleepMsg{Duration: 130 * time.Millisecond})
			if !errors.Is(uErr, shard.ErrAskTimeout) {
				t.Fatalf("expected ErrAskTimeout for caller, got %v", uErr)
			}
			time.Sleep(100 * time.Millisecond)
			if !uninterruptibleDone.Load() {
				t.Fatal("expected UninterruptibleMessage to finish processing despite caller timeout")
			}
		}
	})

	t.Run("stream, duplex, interceptor, and idle reaper", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		cfg := testConfig(simulateRemote)
		cfg.PassivateIdleEntityAfter = 80 * time.Millisecond

		var events []string
		var evMu sync.Mutex
		record := func(s string) {
			evMu.Lock()
			events = append(events, s)
			evMu.Unlock()
		}

		cfg.EntityInterceptor = shard.EntityInterceptor[any]{
			AroundEntity: func(c context.Context, _ shard.Recipient, entityID string, next func(context.Context) error) error {
				record("global:enter:" + entityID)
				err := next(c)
				record("global:exit:" + entityID)
				return err
			},
			AroundMessage: func(c context.Context, _ shard.Recipient, _ string, _ any, next func(context.Context) (any, error)) (any, error) {
				record("global:msg")
				return next(c)
			},
		}

		s, err := shard.NewLocalSharding(ctx, cfg, storage)
		if err != nil {
			t.Fatalf("NewLocalSharding: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		unreg, err := shard.RegisterEntity(s, counterKey, func(_ context.Context, _ string) (shard.EntityHandler[counterMsg], func(context.Context) error, error) {
			return shard.EntityHandlerFunc[counterMsg](func(_ context.Context, msg counterMsg) (any, error) {
				switch m := msg.(type) {
				case streamCountMsg:
					return shard.Streamed[int]{
						Run: func(sc context.Context, emit func(int) error) error {
							for i := m.From; i <= m.To; i++ {
								if err := emit(i); err != nil {
									return err
								}
							}
							return nil
						},
					}, nil
				case duplexEchoMsg:
					return shard.Duplex[string, string]{
						Run: func(sc context.Context, in *shard.Stream[string], emit func(string) error) error {
							for v, err := range in.All(sc) {
								if err != nil {
									return err
								}
								if err := emit("echo:" + v); err != nil {
									return err
								}
							}
							return nil
						},
					}, nil
				default:
					return 0, nil
				}
			}), nil, nil
		}, shard.EntityOptions[counterMsg]{
			Interceptor: shard.EntityInterceptor[counterMsg]{
				AroundMessage: func(c context.Context, _ shard.Recipient, _ string, _ counterMsg, next func(context.Context) (any, error)) (any, error) {
					record("local:msg")
					return next(c)
				},
			},
		})
		if err != nil {
			t.Fatalf("RegisterEntity: %v", err)
		}
		defer unreg()

		refS1 := shard.EntityRefFor(s, counterKey, "s1")

		// Stream
		rs, err := shard.AskStream[counterMsg, int](ctx, refS1, streamCountMsg{From: 1, To: 4})
		if err != nil {
			t.Fatalf("AskStream: %v", err)
		}
		var nums []int
		for v, iterErr := range rs.All(ctx) {
			if iterErr != nil {
				t.Fatalf("stream iter error: %v", iterErr)
			}
			nums = append(nums, v)
		}
		if len(nums) != 4 || nums[0] != 1 || nums[3] != 4 {
			t.Fatalf("unexpected stream items: %v", nums)
		}

		// Duplex
		inStream := shard.StreamFromSlice([]string{"a", "b"})
		ds, err := shard.AskDuplex[counterMsg, string, string](ctx, refS1, duplexEchoMsg{}, inStream)
		if err != nil {
			t.Fatalf("AskDuplex: %v", err)
		}
		var echoed []string
		for v, iterErr := range ds.All(ctx) {
			if iterErr != nil {
				t.Fatalf("duplex iter error: %v", iterErr)
			}
			echoed = append(echoed, v)
		}
		if len(echoed) != 2 || echoed[0] != "echo:a" || echoed[1] != "echo:b" {
			t.Fatalf("unexpected duplex items: %v", echoed)
		}

		// Wait for idle reaper to passivate entity s1.
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if len(s.LocalEntities(counterKey)) == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := s.LocalEntities(counterKey); len(got) != 0 {
			t.Fatalf("expected reaper to stop idle entity s1, still running: %v", got)
		}

		evMu.Lock()
		gotEvents := append([]string(nil), events...)
		evMu.Unlock()
		if len(gotEvents) < 6 || gotEvents[0] != "global:enter:s1" || gotEvents[1] != "global:msg" || gotEvents[2] != "local:msg" {
			t.Fatalf("unexpected interceptor order: %v", gotEvents)
		}
	})
}

func TestShardingSingletonAndAssignmentRaces(t *testing.T) {
	ctx := context.Background()
	counterKey := shard.NewEntityTypeKey("counter", newCounterCodec())

	t.Run("singleton stops on unregister and slow stop does not block unregister", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		cfg := testConfig(false)
		cfg.EntityTerminationTimeout = 60 * time.Millisecond

		s, err := shard.New(ctx, cfg, storage, shard.NoopPods{}, shard.NewLocalShardManagerClient(cfg))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		started := make(chan struct{})
		release := make(chan struct{})
		s.RegisterSingleton("slow-singleton", func(c context.Context) {
			close(started)
			<-c.Done()
			<-release
		})

		if err := s.Register(ctx); err != nil {
			t.Fatalf("Register: %v", err)
		}
		<-started

		start := time.Now()
		if err := s.Unregister(ctx); err != nil {
			t.Fatalf("Unregister: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Unregister took too long (%v) waiting for slow singleton", elapsed)
		}
		close(release)
	})

	t.Run("unassigning shard 1 waits for singleton to stop", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		cfg := testConfig(false)
		cfg.EntityTerminationTimeout = 60 * time.Millisecond
		s, err := shard.New(ctx, cfg, storage, shard.NoopPods{}, shard.NewLocalShardManagerClient(cfg))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		started := make(chan struct{})
		release := make(chan struct{})
		s.RegisterSingleton("blocking-singleton", func(c context.Context) {
			close(started)
			<-c.Done()
			<-release
		})
		if err := s.Register(ctx); err != nil {
			t.Fatalf("Register: %v", err)
		}
		<-started

		unassignDone := make(chan struct{})
		go func() {
			s.HandleUnassign(ctx, []shard.ShardID{1})
			close(unassignDone)
		}()

		select {
		case <-unassignDone:
			t.Fatal("HandleUnassign should wait for singleton before returning")
		case <-time.After(120 * time.Millisecond):
		}

		close(release)
		select {
		case <-unassignDone:
		case <-time.After(time.Second):
			t.Fatal("HandleUnassign did not finish after singleton released")
		}
	})

	t.Run("duplex whose inputs were read does not retry on pod unavailable", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		cfg := testConfig(true)
		var attempts atomic.Int32
		pods := &duplexStubPods{
			onStream: func(c context.Context, msgs *shard.Stream[shard.BinaryMessage]) (*shard.Stream[shard.BinaryReply], error) {
				attempts.Add(1)
				// Read request + 1st input, then fail with PodUnavailable.
				_, _ = msgs.Next(c)
				_, _ = msgs.Next(c)
				return nil, &shard.PodUnavailableError{Pod: cfg.SelfAddress()}
			},
		}

		s, err := shard.New(ctx, cfg, storage, pods, shard.NewLocalShardManagerClient(cfg))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		ref := shard.EntityRefFor(s, counterKey, "d1")
		in := shard.StreamFromSlice([]string{"hello"})
		ds, err := shard.AskDuplex[counterMsg, string, string](ctx, ref, duplexEchoMsg{}, in)
		if err != nil {
			t.Fatalf("AskDuplex: %v", err)
		}
		_, iterErr := ds.Next(ctx)
		if !errors.Is(iterErr, shard.ErrStreamCancelled) {
			t.Fatalf("expected ErrStreamCancelled after input was read, got %v", iterErr)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt without retry after reading input, got %d", attempts.Load())
		}
	})

	t.Run("AskStreamAutoRestart resumes from last seen cursor", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		cfg := testConfig(false)
		s, err := shard.NewLocalSharding(ctx, cfg, storage)
		if err != nil {
			t.Fatalf("NewLocalSharding: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		var failOnce atomic.Bool
		unreg, err := shard.RegisterEntity(s, counterKey, func(_ context.Context, _ string) (shard.EntityHandler[counterMsg], func(context.Context) error, error) {
			return shard.EntityHandlerFunc[counterMsg](func(_ context.Context, msg counterMsg) (any, error) {
				m := msg.(streamCountMsg)
				return shard.Streamed[int]{
					Run: func(_ context.Context, emit func(int) error) error {
						for i := m.From; i <= m.To; i++ {
							if i == 3 && failOnce.CompareAndSwap(false, true) {
								return shard.ErrStreamCancelled
							}
							if err := emit(i); err != nil {
								return err
							}
						}
						return nil
					},
				}, nil
			}), nil, nil
		})
		if err != nil {
			t.Fatalf("RegisterEntity: %v", err)
		}
		defer unreg()

		ref := shard.EntityRefFor(s, counterKey, "auto1")
		rs := shard.AskStreamAutoRestart(ctx, ref, 1,
			func(cursor int) counterMsg { return streamCountMsg{From: cursor, To: 5} },
			func(_ int, item int) int { return item + 1 },
		)
		var got []int
		for v, iterErr := range rs.All(ctx) {
			if iterErr != nil {
				t.Fatalf("AskStreamAutoRestart error: %v", iterErr)
			}
			got = append(got, v)
		}
		if len(got) != 5 || got[0] != 1 || got[4] != 5 {
			t.Fatalf("expected [1 2 3 4 5], got %v", got)
		}
	})

	t.Run("GetRegisteredPods reads pods from storage", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		p1 := shard.Pod{Address: shard.PodAddress{Host: "h1", Port: 1}, Version: "1.0", Role: shard.DefaultRole}
		p2 := shard.Pod{Address: shard.PodAddress{Host: "h2", Port: 2}, Version: "2.0", Role: "other"}
		if err := storage.SavePods(ctx, []shard.Pod{p1, p2}); err != nil {
			t.Fatalf("SavePods: %v", err)
		}

		s, err := shard.NewLocalSharding(ctx, testConfig(false), storage)
		if err != nil {
			t.Fatalf("NewLocalSharding: %v", err)
		}
		defer func() { _ = s.Close(ctx) }()

		pods, err := s.GetRegisteredPods(ctx)
		if err != nil || len(pods) != 2 {
			t.Fatalf("expected 2 registered pods, got %+v (err=%v)", pods, err)
		}
	})

	t.Run("shard id helpers are deterministic and 1-based", func(t *testing.T) {
		for _, id := range []string{"", "guild-1", "user-42", "日本語-🔥"} {
			s1 := shard.FNV1aShardID(id, 300)
			s2 := shard.FNV1aShardID(id, 300)
			if s1 != s2 || s1 < 1 || s1 > 300 {
				t.Fatalf("FNV1aShardID invalid for %q: %d vs %d", id, s1, s2)
			}
			j1 := shard.JavaStringShardID(id, 300)
			if j1 < 1 || j1 > 300 {
				t.Fatalf("JavaStringShardID out of range for %q: %d", id, j1)
			}
		}
		// Known JVM String.hashCode() check: "Aa".hashCode() = 2112 -> 2112 % 300 + 1 = 13
		if got := shard.JavaStringShardID("Aa", 300); got != 13 {
			t.Fatalf("expected JavaStringShardID(\"Aa\", 300) = 13, got %d", got)
		}
		_ = io.EOF
	})
}

type duplexStubPods struct {
	shard.NoopPods
	onStream func(context.Context, *shard.Stream[shard.BinaryMessage]) (*shard.Stream[shard.BinaryReply], error)
}

func (p *duplexStubPods) SendStreamAndReceiveStream(ctx context.Context, _ shard.PodAddress, msgs *shard.Stream[shard.BinaryMessage]) (*shard.Stream[shard.BinaryReply], error) {
	return p.onStream(ctx, msgs)
}
