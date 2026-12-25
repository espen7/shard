package shard

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// BroadcastResult holds the outcome from a single pod in Broadcaster.Broadcast.
type BroadcastResult[Resp any] struct {
	Value Resp
	Err   error
}

// Broadcaster sends messages to every active pod hosting a TopicTypeKey.
type Broadcaster[Msg any] struct {
	sharding *Sharding
	topicKey *TopicTypeKey[Msg]
	timeout  time.Duration
}

// NewBroadcaster creates a Broadcaster for topicKey.
func NewBroadcaster[Msg any](s *Sharding, topicKey *TopicTypeKey[Msg], timeoutOverride ...time.Duration) *Broadcaster[Msg] {
	timeout := s.cfg.AskTimeout
	if len(timeoutOverride) > 0 {
		timeout = timeoutOverride[0]
	}
	return &Broadcaster[Msg]{
		sharding: s,
		topicKey: topicKey,
		timeout:  timeout,
	}
}

// BroadcastTellAck broadcasts msg to all known pods without waiting for handler completion.
func (b *Broadcaster[Msg]) BroadcastTellAck(ctx context.Context, topic string, msg Msg) {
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
				err = &AskTimeoutError{EntityType: b.topicKey.Name(), EntityID: topic}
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
		mgrAny, err := b.sharding.lookupManager(b.topicKey.Name(), topic)
		if err != nil {
			return nil, b.sharding.fromTransportError(err)
		}
		mgr, ok := mgrAny.(*entityManager[Msg])
		if !ok {
			return nil, fmt.Errorf("registered topic manager for %s has mismatched message type", b.topicKey.Name())
		}
		if expectsReply {
			val, askErr := mgr.ask(ctx, topic, msg)
			if askErr != nil {
				if errors.Is(askErr, context.Canceled) {
					return nil, &EntityInterruptedError{EntityType: b.topicKey.Name(), EntityID: topic}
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

	body, err := b.topicKey.Codec().EncodeMessage(msg)
	if err != nil {
		return nil, &SerializationError{Action: "encode a message", Err: err}
	}
	reply, err := b.sharding.pods.SendMessage(ctx, pod, BinaryMessage{
		EntityID:     topic,
		EntityType:   b.topicKey.Name(),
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
		func(bytes []byte) (any, error) { return b.topicKey.Codec().DecodeReply(msg, bytes) },
		b.topicKey.Codec().DecodeError,
		b.topicKey.Name(),
		topic,
		expectsReply,
	)
}
