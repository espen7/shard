package grpc

import (
	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/shard"
)

func toShardIDs(ids []int32) []shard.ShardID {
	out := make([]shard.ShardID, len(ids))
	for i, id := range ids {
		out[i] = shard.ShardID(id)
	}
	return out
}

func toInt32Shards(ids []shard.ShardID) []int32 {
	out := make([]int32, len(ids))
	for i, id := range ids {
		out[i] = int32(id)
	}
	return out
}

func toProtoPodAddress(addr shard.PodAddress) *shardpb.PodAddress {
	return &shardpb.PodAddress{
		Host: addr.Host,
		Port: int32(addr.Port),
	}
}

func fromProtoPodAddress(addr *shardpb.PodAddress) shard.PodAddress {
	if addr == nil {
		return shard.PodAddress{}
	}
	return shard.PodAddress{
		Host: addr.GetHost(),
		Port: int(addr.GetPort()),
	}
}

func toProtoPod(pod shard.Pod) *shardpb.Pod {
	return &shardpb.Pod{
		Address: toProtoPodAddress(pod.Address),
		Version: pod.Version,
		Role:    &shardpb.Role{Name: pod.Role.String()},
	}
}

func fromProtoPod(pod *shardpb.Pod) shard.Pod {
	if pod == nil {
		return shard.Pod{}
	}
	role := shard.DefaultRole
	if pod.GetRole() != nil {
		role = shard.Role(pod.GetRole().GetName())
	}
	return shard.Pod{
		Address: fromProtoPodAddress(pod.GetAddress()),
		Version: pod.GetVersion(),
		Role:    role,
	}
}

func toProtoBinaryMessage(msg shard.BinaryMessage) *shardpb.BinaryMessage {
	return &shardpb.BinaryMessage{
		EntityId:     msg.EntityID,
		EntityType:   msg.EntityType,
		Body:         msg.Body,
		ExpectsReply: msg.ExpectsReply,
	}
}

func fromProtoBinaryMessage(msg *shardpb.BinaryMessage) shard.BinaryMessage {
	if msg == nil {
		return shard.BinaryMessage{}
	}
	return shard.BinaryMessage{
		EntityID:     msg.GetEntityId(),
		EntityType:   msg.GetEntityType(),
		Body:         msg.GetBody(),
		ExpectsReply: msg.GetExpectsReply(),
	}
}

func toProtoSendResponse(reply shard.BinaryReply) *shardpb.SendResponse {
	switch reply.Kind {
	case shard.ReplySuccess:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Success_{Success: &shardpb.SendResponse_Success{Body: reply.Body}}}
	case shard.ReplyFailure:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Failure_{Failure: &shardpb.SendResponse_Failure{Body: reply.Body}}}
	case shard.ReplyElement:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Element_{Element: &shardpb.SendResponse_Element{Body: reply.Body}}}
	case shard.ReplyStreamFailure:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_StreamFailure_{StreamFailure: &shardpb.SendResponse_StreamFailure{Body: reply.Body}}}
	case shard.ReplyDefect:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Defect_{Defect: &shardpb.SendResponse_Defect{Message: reply.Message}}}
	case shard.ReplyInterrupted:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Interrupted_{Interrupted: &shardpb.SendResponse_Interrupted{}}}
	case shard.ReplyMailboxFull:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_MailboxFull_{MailboxFull: &shardpb.SendResponse_MailboxFull{}}}
	case shard.ReplyDiscarded:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Discarded_{Discarded: &shardpb.SendResponse_Discarded{}}}
	case shard.ReplyEntityNotManagedByThisPod:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_EntityNotManagedByThisPod_{EntityNotManagedByThisPod: &shardpb.SendResponse_EntityNotManagedByThisPod{}}}
	case shard.ReplySerializationError:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_SerializationError_{SerializationError: &shardpb.SendResponse_SerializationError{Message: reply.Message}}}
	default:
		return &shardpb.SendResponse{Reply: &shardpb.SendResponse_Defect_{Defect: &shardpb.SendResponse_Defect{Message: "unknown reply kind"}}}
	}
}

func fromProtoSendResponse(resp *shardpb.SendResponse) shard.BinaryReply {
	if resp == nil {
		return shard.BinaryReply{Kind: shard.ReplyDefect, Message: "empty response"}
	}
	switch r := resp.GetReply().(type) {
	case *shardpb.SendResponse_Success_:
		return shard.BinaryReply{Kind: shard.ReplySuccess, Body: r.Success.GetBody()}
	case *shardpb.SendResponse_Failure_:
		return shard.BinaryReply{Kind: shard.ReplyFailure, Body: r.Failure.GetBody()}
	case *shardpb.SendResponse_Element_:
		return shard.BinaryReply{Kind: shard.ReplyElement, Body: r.Element.GetBody()}
	case *shardpb.SendResponse_StreamFailure_:
		return shard.BinaryReply{Kind: shard.ReplyStreamFailure, Body: r.StreamFailure.GetBody()}
	case *shardpb.SendResponse_Defect_:
		return shard.BinaryReply{Kind: shard.ReplyDefect, Message: r.Defect.GetMessage()}
	case *shardpb.SendResponse_Interrupted_:
		return shard.BinaryReply{Kind: shard.ReplyInterrupted}
	case *shardpb.SendResponse_MailboxFull_:
		return shard.BinaryReply{Kind: shard.ReplyMailboxFull}
	case *shardpb.SendResponse_Discarded_:
		return shard.BinaryReply{Kind: shard.ReplyDiscarded}
	case *shardpb.SendResponse_EntityNotManagedByThisPod_:
		return shard.BinaryReply{Kind: shard.ReplyEntityNotManagedByThisPod}
	case *shardpb.SendResponse_SerializationError_:
		return shard.BinaryReply{Kind: shard.ReplySerializationError, Message: r.SerializationError.GetMessage()}
	default:
		return shard.BinaryReply{Kind: shard.ReplyDefect, Message: "empty reply oneof"}
	}
}

func toProtoAssignments(assignments map[shard.ShardID]*shard.PodAddress) []*shardpb.Assignment {
	out := make([]*shardpb.Assignment, 0, len(assignments))
	for id, addr := range assignments {
		item := &shardpb.Assignment{ShardId: int32(id)}
		if addr != nil {
			item.Pod = toProtoPodAddress(*addr)
		}
		out = append(out, item)
	}
	return out
}

func fromProtoAssignments(assignments []*shardpb.Assignment) map[shard.ShardID]*shard.PodAddress {
	out := make(map[shard.ShardID]*shard.PodAddress, len(assignments))
	for _, a := range assignments {
		if a == nil {
			continue
		}
		var podPtr *shard.PodAddress
		if a.GetPod() != nil {
			addr := fromProtoPodAddress(a.GetPod())
			podPtr = &addr
		}
		out[shard.ShardID(a.GetShardId())] = podPtr
	}
	return out
}

func toProtoShardingEvent(ev shard.ShardingEvent) *shardpb.ShardingEvent {
	switch ev.Kind {
	case shard.EventShardsAssigned:
		return &shardpb.ShardingEvent{
			Value: &shardpb.ShardingEvent_ShardsAssigned{
				ShardsAssigned: &shardpb.ShardsAssigned{
					PodAddress: toProtoPodAddress(ev.PodAddress),
					Role:       &shardpb.Role{Name: ev.Role.String()},
					Shards:     toInt32Shards(ev.Shards),
				},
			},
		}
	case shard.EventShardsUnassigned:
		return &shardpb.ShardingEvent{
			Value: &shardpb.ShardingEvent_ShardsUnassigned{
				ShardsUnassigned: &shardpb.ShardsUnassigned{
					PodAddress: toProtoPodAddress(ev.PodAddress),
					Role:       &shardpb.Role{Name: ev.Role.String()},
					Shards:     toInt32Shards(ev.Shards),
				},
			},
		}
	case shard.EventPodRegistered:
		return &shardpb.ShardingEvent{
			Value: &shardpb.ShardingEvent_PodRegistered{
				PodRegistered: &shardpb.PodRegistered{Pod: toProtoPod(ev.Pod)},
			},
		}
	case shard.EventPodUnregistered:
		return &shardpb.ShardingEvent{
			Value: &shardpb.ShardingEvent_PodUnregistered{
				PodUnregistered: &shardpb.PodUnregistered{Pod: toProtoPod(ev.Pod)},
			},
		}
	case shard.EventPodHealthChecked:
		return &shardpb.ShardingEvent{
			Value: &shardpb.ShardingEvent_PodHealthChecked{
				PodHealthChecked: &shardpb.PodHealthChecked{Pod: toProtoPod(ev.Pod)},
			},
		}
	default:
		return &shardpb.ShardingEvent{}
	}
}
