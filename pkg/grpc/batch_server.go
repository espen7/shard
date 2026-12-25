package grpc

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"

	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/shard"
)

// SendBatch handles a persistent Proto.Actor-style bidirectional stream of batched entity/topic messages.
// Tell envelopes (expects_reply=false) execute inline to preserve ordering; Ask envelopes execute concurrently.
func (s *ShardingServer) SendBatch(stream grpc.BidiStreamingServer[shardpb.MessageBatch, shardpb.ReplyBatch]) error {
	baseCtx := stream.Context()
	runCtx, cancelRun := context.WithCancel(baseCtx)
	defer cancelRun()

	maxBatch := s.cfg.BatchMaxSize
	replyCh := make(chan *shardpb.ReplyEnvelope, s.cfg.BatchQueueCapacity)
	sendErrCh := make(chan error, 1)
	replyStopped := make(chan struct{})

	go func() {
		defer close(replyStopped)
		for first := range replyCh {
			extra := min(len(replyCh), maxBatch-1)
			replies := make([]*shardpb.ReplyEnvelope, 1, 1+extra)
			replies[0] = first
			for range extra {
				select {
				case rep, ok := <-replyCh:
					if !ok {
						goto sendNow
					}
					replies = append(replies, rep)
				default:
					goto sendNow
				}
			}
		sendNow:
			if err := stream.Send(&shardpb.ReplyBatch{Replies: replies}); err != nil {
				select {
				case sendErrCh <- err:
				default:
				}
				cancelRun()
				return
			}
		}
	}()

	enqueueReply := func(rep *shardpb.ReplyEnvelope) {
		select {
		case replyCh <- rep:
		case <-replyStopped:
		}
	}

	var wg sync.WaitGroup
	var recvErr error

	for {
		batch, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			cancelRun()
			recvErr = err
			break
		}

		entityTypes := batch.GetEntityTypes()
		entityIDs := batch.GetEntityIds()
		for _, env := range batch.GetEnvelopes() {
			seqID := env.GetSeqId()
			typeIdx := int(env.GetEntityTypeIdx())
			idIdx := int(env.GetEntityIdIdx())
			if typeIdx < 0 || typeIdx >= len(entityTypes) || idIdx < 0 || idIdx >= len(entityIDs) {
				if seqID != 0 {
					enqueueReply(&shardpb.ReplyEnvelope{
						SeqId:    seqID,
						Response: toProtoSendResponse(shard.BinaryReply{Kind: shard.ReplyDefect, Message: "invalid batch string table index"}),
					})
				}
				continue
			}

			msg := shard.BinaryMessage{
				EntityID:     entityIDs[idIdx],
				EntityType:   entityTypes[typeIdx],
				Body:         env.GetBody(),
				ExpectsReply: env.GetExpectsReply(),
			}

			if !msg.ExpectsReply {
				reply, handleErr := s.sharding.HandleSend(runCtx, msg)
				if seqID == 0 {
					continue
				}
				if handleErr != nil {
					enqueueReply(&shardpb.ReplyEnvelope{
						SeqId:    seqID,
						Response: toProtoSendResponse(shard.BinaryReply{Kind: shard.ReplyDefect, Message: handleErr.Error()}),
					})
					continue
				}
				enqueueReply(&shardpb.ReplyEnvelope{
					SeqId:    seqID,
					Response: toProtoSendResponse(reply),
				})
				continue
			}

			timeoutMs := env.GetTimeoutMs()
			wg.Add(1)
			go func(id uint64, m shard.BinaryMessage, tMs int64) {
				defer wg.Done()
				msgCtx := runCtx
				var cancel context.CancelFunc
				if tMs > 0 {
					msgCtx, cancel = context.WithTimeout(runCtx, time.Duration(tMs)*time.Millisecond)
					defer cancel()
				}
				reply, handleErr := s.sharding.HandleSend(msgCtx, m)
				if id == 0 {
					return
				}
				if handleErr != nil {
					enqueueReply(&shardpb.ReplyEnvelope{
						SeqId:    id,
						Response: toProtoSendResponse(shard.BinaryReply{Kind: shard.ReplyDefect, Message: handleErr.Error()}),
					})
					return
				}
				enqueueReply(&shardpb.ReplyEnvelope{
					SeqId:    id,
					Response: toProtoSendResponse(reply),
				})
			}(seqID, msg, timeoutMs)
		}
	}

	wg.Wait()
	close(replyCh)
	<-replyStopped

	select {
	case sendErr := <-sendErrCh:
		return sendErr
	default:
	}
	return recvErr
}
