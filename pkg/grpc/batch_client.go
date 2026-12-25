package grpc

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/shard"
)

// errBatchUnsupported signals that the peer does not implement ShardingService.SendBatch.
var errBatchUnsupported = errors.New("send batch unimplemented")

type batchResult struct {
	reply shard.BinaryReply
	err   error
}

type outboundItem struct {
	seqID     uint64
	msg       shard.BinaryMessage
	timeoutMs int64
	replyCh   chan batchResult
	cancelled *atomic.Bool
}

type activeBatchStream struct {
	stream grpc.BidiStreamingClient[shardpb.MessageBatch, shardpb.ReplyBatch]
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

type podEndpoint struct {
	unsupported atomic.Bool
	streams     []*batchStream
}

func newPodEndpoint(pod shard.PodAddress, conn *grpc.ClientConn, cfg Config) *podEndpoint {
	client := shardpb.NewShardingServiceClient(conn)
	ep := &podEndpoint{
		streams: make([]*batchStream, cfg.BatchStreamCount),
	}
	for i := range ep.streams {
		ep.streams[i] = newBatchStream(ep, pod, client, cfg.BatchMaxSize, cfg.BatchQueueCapacity)
	}
	return ep
}

func (ep *podEndpoint) selectStream(entityID string) *batchStream {
	if len(ep.streams) == 1 {
		return ep.streams[0]
	}
	// Inline FNV-1a keeps messages for the same entityID on the same stream to preserve ordering.
	var h uint32 = 2166136261
	for i := range len(entityID) {
		h ^= uint32(entityID[i])
		h *= 16777619
	}
	return ep.streams[h%uint32(len(ep.streams))]
}

func (ep *podEndpoint) send(ctx context.Context, msg shard.BinaryMessage) (shard.BinaryReply, error) {
	if ep.unsupported.Load() {
		return shard.BinaryReply{}, errBatchUnsupported
	}
	return ep.selectStream(msg.EntityID).send(ctx, msg)
}

func (ep *podEndpoint) tell(ctx context.Context, msg shard.BinaryMessage) error {
	if ep.unsupported.Load() {
		return errBatchUnsupported
	}
	return ep.selectStream(msg.EntityID).tell(ctx, msg)
}

func (ep *podEndpoint) close() {
	for _, s := range ep.streams {
		s.close()
	}
}

type batchStream struct {
	endpoint *podEndpoint
	pod      shard.PodAddress
	client   shardpb.ShardingServiceClient
	maxBatch int

	sendCh chan outboundItem
	seq    atomic.Uint64

	pendingMu sync.Mutex
	pending   map[uint64]chan batchResult

	startOnce sync.Once
	closeOnce sync.Once
	stopCh    chan struct{}
	doneCh    chan struct{}
	wg        sync.WaitGroup
}

func newBatchStream(
	endpoint *podEndpoint,
	pod shard.PodAddress,
	client shardpb.ShardingServiceClient,
	maxBatch int,
	queueCap int,
) *batchStream {
	return &batchStream{
		endpoint: endpoint,
		pod:      pod,
		client:   client,
		maxBatch: maxBatch,
		sendCh:   make(chan outboundItem, queueCap),
		pending:  make(map[uint64]chan batchResult),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
}

func (s *batchStream) ensureStarted() {
	s.startOnce.Do(func() {
		s.wg.Add(1)
		go s.writeLoop()
	})
}

func (s *batchStream) close() {
	s.closeOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
}

func (s *batchStream) nextSeqID() uint64 {
	id := s.seq.Add(1)
	if id == 0 {
		id = s.seq.Add(1)
	}
	return id
}

func (s *batchStream) deletePending(seqID uint64) {
	s.pendingMu.Lock()
	delete(s.pending, seqID)
	s.pendingMu.Unlock()
}

func (s *batchStream) failAllPending(cause error) {
	s.pendingMu.Lock()
	old := s.pending
	if len(old) > 0 {
		s.pending = make(map[uint64]chan batchResult)
	}
	s.pendingMu.Unlock()

	res := batchResult{err: cause}
	for _, ch := range old {
		select {
		case ch <- res:
		default:
		}
	}
}

func failItems(items []outboundItem, cause error) {
	res := batchResult{err: cause}
	for _, it := range items {
		if it.replyCh == nil {
			continue
		}
		if it.cancelled != nil && it.cancelled.Load() {
			continue
		}
		select {
		case it.replyCh <- res:
		default:
		}
	}
}

func (s *batchStream) send(ctx context.Context, msg shard.BinaryMessage) (shard.BinaryReply, error) {
	s.ensureStarted()

	seqID := s.nextSeqID()
	replyCh := make(chan batchResult, 1)
	cancelled := &atomic.Bool{}

	var timeoutMs int64
	if deadline, ok := ctx.Deadline(); ok {
		ms := time.Until(deadline).Milliseconds()
		if ms < 1 {
			ms = 1
		}
		timeoutMs = ms
	}

	item := outboundItem{
		seqID:     seqID,
		msg:       msg,
		timeoutMs: timeoutMs,
		replyCh:   replyCh,
		cancelled: cancelled,
	}

	select {
	case s.sendCh <- item:
	case <-s.stopCh:
		return shard.BinaryReply{}, &shard.PodUnavailableError{Pod: s.pod}
	case <-s.doneCh:
		if s.endpoint.unsupported.Load() {
			return shard.BinaryReply{}, errBatchUnsupported
		}
		return shard.BinaryReply{}, &shard.PodUnavailableError{Pod: s.pod}
	case <-ctx.Done():
		return shard.BinaryReply{}, ctx.Err()
	}

	select {
	case res := <-replyCh:
		return res.reply, res.err
	case <-s.doneCh:
		select {
		case res := <-replyCh:
			return res.reply, res.err
		default:
		}
		if s.endpoint.unsupported.Load() {
			return shard.BinaryReply{}, errBatchUnsupported
		}
		return shard.BinaryReply{}, &shard.PodUnavailableError{Pod: s.pod}
	case <-s.stopCh:
		cancelled.Store(true)
		s.deletePending(seqID)
		return shard.BinaryReply{}, &shard.PodUnavailableError{Pod: s.pod}
	case <-ctx.Done():
		cancelled.Store(true)
		s.deletePending(seqID)
		return shard.BinaryReply{}, ctx.Err()
	}
}

func (s *batchStream) tell(ctx context.Context, msg shard.BinaryMessage) error {
	s.ensureStarted()

	item := outboundItem{
		seqID: 0,
		msg:   msg,
	}

	select {
	case s.sendCh <- item:
		return nil
	case <-s.stopCh:
		return &shard.PodUnavailableError{Pod: s.pod}
	case <-s.doneCh:
		if s.endpoint.unsupported.Load() {
			return errBatchUnsupported
		}
		return &shard.PodUnavailableError{Pod: s.pod}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *batchStream) drainQueuedAs(cause error) {
	for {
		select {
		case it := <-s.sendCh:
			if it.replyCh != nil && (it.cancelled == nil || !it.cancelled.Load()) {
				select {
				case it.replyCh <- batchResult{err: cause}:
				default:
				}
			}
		default:
			return
		}
	}
}

func (s *batchStream) writeLoop() {
	defer s.wg.Done()
	defer close(s.doneCh)

	var active *activeBatchStream
	items := make([]outboundItem, 0, s.maxBatch)
	typeIdx := make(map[string]int32, 8)
	idIdx := make(map[string]int32, 64)

	tearDown := func(cause error, cancelFirst bool) {
		if active != nil {
			if cancelFirst {
				active.cancel()
			}
			<-active.done
			active.cancel()
			active = nil
		}
		s.failAllPending(cause)
	}

	resetItems := func() {
		clear(items)
		items = items[:0]
	}

	for {
		var readDone <-chan struct{}
		if active != nil {
			readDone = active.done
		}

		var first outboundItem
		select {
		case <-s.stopCh:
			if active != nil {
				// Best-effort half-close before cancelling and joining reader.
				_ = active.stream.CloseSend()
			}
			cause := &shard.PodUnavailableError{Pod: s.pod}
			tearDown(cause, true)
			s.drainQueuedAs(cause)
			return
		case <-readDone:
			err := active.err
			if status.Code(err) == codes.Unimplemented {
				s.endpoint.unsupported.Store(true)
				tearDown(errBatchUnsupported, false)
				s.drainQueuedAs(errBatchUnsupported)
				return
			}
			tearDown(mapClientError(s.pod, false, err), false)
			continue
		case first = <-s.sendCh:
		}

		resetItems()
		if first.cancelled == nil || !first.cancelled.Load() {
			items = append(items, first)
		}
		// Adaptive batching: drain any already-queued messages without waiting.
	drainLoop:
		for len(items) < s.maxBatch {
			select {
			case it := <-s.sendCh:
				if it.cancelled == nil || !it.cancelled.Load() {
					items = append(items, it)
				}
			default:
				break drainLoop
			}
		}
		if len(items) == 0 {
			continue
		}

		if active == nil {
			streamCtx, streamCancel := context.WithCancel(context.Background())
			stream, err := s.client.SendBatch(streamCtx)
			if err != nil {
				streamCancel()
				if status.Code(err) == codes.Unimplemented {
					s.endpoint.unsupported.Store(true)
					failItems(items, errBatchUnsupported)
					resetItems()
					s.drainQueuedAs(errBatchUnsupported)
					return
				}
				failItems(items, mapClientError(s.pod, false, err))
				resetItems()
				continue
			}
			rs := &activeBatchStream{
				stream: stream,
				cancel: streamCancel,
				done:   make(chan struct{}),
			}
			active = rs
			go s.readLoop(rs)
		}

		clear(typeIdx)
		clear(idIdx)
		entityTypes := make([]string, 0, min(len(items), 8))
		entityIDs := make([]string, 0, min(len(items), 64))
		envelopes := make([]*shardpb.MessageEnvelope, 0, len(items))

		hasPending := false
		for _, it := range items {
			if it.cancelled != nil && it.cancelled.Load() {
				continue
			}
			tIdx, ok := typeIdx[it.msg.EntityType]
			if !ok {
				tIdx = int32(len(entityTypes))
				typeIdx[it.msg.EntityType] = tIdx
				entityTypes = append(entityTypes, it.msg.EntityType)
			}
			iIdx, ok := idIdx[it.msg.EntityID]
			if !ok {
				iIdx = int32(len(entityIDs))
				idIdx[it.msg.EntityID] = iIdx
				entityIDs = append(entityIDs, it.msg.EntityID)
			}
			if it.seqID != 0 {
				hasPending = true
			}
			envelopes = append(envelopes, &shardpb.MessageEnvelope{
				SeqId:         it.seqID,
				EntityTypeIdx: tIdx,
				EntityIdIdx:   iIdx,
				Body:          it.msg.Body,
				ExpectsReply:  it.msg.ExpectsReply,
				TimeoutMs:     it.timeoutMs,
			})
		}

		if len(envelopes) == 0 {
			resetItems()
			continue
		}

		// Register all pending seqIDs before Send so replies can never race ahead of registration.
		if hasPending {
			s.pendingMu.Lock()
			for _, it := range items {
				if it.seqID != 0 && (it.cancelled == nil || !it.cancelled.Load()) {
					s.pending[it.seqID] = it.replyCh
				}
			}
			s.pendingMu.Unlock()
		}

		batch := &shardpb.MessageBatch{
			EntityTypes: entityTypes,
			EntityIds:   entityIDs,
			Envelopes:   envelopes,
		}
		if err := active.stream.Send(batch); err != nil {
			// On io.EOF, wait for readLoop without cancelling first so gRPC preserves codes.Unimplemented.
			if errors.Is(err, io.EOF) {
				<-active.done
				readErr := active.err
				if status.Code(readErr) == codes.Unimplemented {
					s.endpoint.unsupported.Store(true)
					tearDown(errBatchUnsupported, false)
					resetItems()
					s.drainQueuedAs(errBatchUnsupported)
					return
				}
				tearDown(mapClientError(s.pod, false, readErr), false)
				resetItems()
				continue
			}
			if status.Code(err) == codes.Unimplemented {
				s.endpoint.unsupported.Store(true)
				tearDown(errBatchUnsupported, true)
				resetItems()
				s.drainQueuedAs(errBatchUnsupported)
				return
			}
			tearDown(mapClientError(s.pod, false, err), true)
		}
		resetItems()
	}
}

func (s *batchStream) readLoop(rs *activeBatchStream) {
	defer close(rs.done)

	type delivered struct {
		ch  chan batchResult
		res batchResult
	}
	var batch []delivered

	for {
		respBatch, err := rs.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				rs.err = status.Error(codes.Unavailable, "send batch stream closed")
			} else {
				rs.err = err
			}
			return
		}
		replies := respBatch.GetReplies()
		if len(replies) == 0 {
			continue
		}
		if cap(batch) < len(replies) {
			batch = make([]delivered, 0, len(replies))
		} else {
			clear(batch)
			batch = batch[:0]
		}

		// Batch-pop all correlated channels under a single lock acquisition.
		s.pendingMu.Lock()
		for _, rep := range replies {
			seqID := rep.GetSeqId()
			ch, ok := s.pending[seqID]
			if !ok {
				continue
			}
			delete(s.pending, seqID)
			batch = append(batch, delivered{
				ch:  ch,
				res: batchResult{reply: fromProtoSendResponse(rep.GetResponse())},
			})
		}
		s.pendingMu.Unlock()

		for _, d := range batch {
			select {
			case d.ch <- d.res:
			default:
			}
		}
	}
}
