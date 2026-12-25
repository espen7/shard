package shard

import "context"

// BinaryMessage is a serialized message sent to an entity or topic.
type BinaryMessage struct {
	EntityID     string
	EntityType   string
	Body         []byte
	ExpectsReply bool
}

// BinaryReplyKind classifies the wire reply variants matching sharding.proto.
type BinaryReplyKind int

const (
	// ReplySuccess indicates the handler returned a reply value (or nil).
	ReplySuccess BinaryReplyKind = iota + 1
	// ReplyFailure indicates the handler returned a business error.
	ReplyFailure
	// ReplyElement carries a single element of a reply stream.
	ReplyElement
	// ReplyStreamFailure indicates a reply stream terminated with a business error.
	ReplyStreamFailure
	// ReplyDefect indicates an entity panicked or failed to start.
	ReplyDefect
	// ReplyInterrupted indicates message processing was interrupted by shutdown or unassignment.
	ReplyInterrupted
	// ReplyMailboxFull indicates the entity's mailbox reached capacity.
	ReplyMailboxFull
	// ReplyDiscarded indicates LoadEntity rejected starting an inactive entity.
	ReplyDiscarded
	// ReplyEntityNotManagedByThisPod indicates this pod does not currently host the target shard.
	ReplyEntityNotManagedByThisPod
	// ReplySerializationError indicates encoding or decoding failed on the receiving pod.
	ReplySerializationError
)

// BinaryReply is a wire reply from a pod.
type BinaryReply struct {
	Kind    BinaryReplyKind
	Body    []byte
	Message string
}

// AssignmentsEvent delivers an updated shard assignment map from Storage.WatchAssignments.
type AssignmentsEvent struct {
	Assignments map[ShardID]*PodAddress
	Err         error
}

// Storage persists registered pods and shard assignments per role.
type Storage interface {
	GetAssignments(ctx context.Context, role Role) (map[ShardID]*PodAddress, error)
	SaveAssignments(ctx context.Context, role Role, assignments map[ShardID]*PodAddress) error
	// WatchAssignments emits assignment snapshots whenever assignments change.
	// The sender closes the channel when ctx is cancelled or a fatal watch error occurs.
	WatchAssignments(ctx context.Context, role Role) (<-chan AssignmentsEvent, error)
	GetPods(ctx context.Context) ([]Pod, error)
	SavePods(ctx context.Context, pods []Pod) error
}

// Pods handles pod-to-pod and manager-to-pod RPC transport.
type Pods interface {
	AssignShards(ctx context.Context, pod PodAddress, role Role, shards []ShardID) error
	UnassignShards(ctx context.Context, pod PodAddress, role Role, shards []ShardID) error
	Ping(ctx context.Context, pod PodAddress) error
	SendMessage(ctx context.Context, pod PodAddress, msg BinaryMessage) (BinaryReply, error)
	SendStream(ctx context.Context, pod PodAddress, msgs *Stream[BinaryMessage]) (BinaryReply, error)
	SendStreamAndReceiveStream(ctx context.Context, pod PodAddress, msgs *Stream[BinaryMessage]) (*Stream[BinaryReply], error)
}

// FireAndForgetPods is an optional extension of Pods for non-blocking, Proto.Actor-style Tell delivery
// that enqueues a message onto the transport without waiting for a remote acknowledgement.
type FireAndForgetPods interface {
	SendFireAndForget(ctx context.Context, pod PodAddress, msg BinaryMessage) error
}

// PodsHealth checks whether an unresponsive pod is still alive.
type PodsHealth interface {
	IsAlive(ctx context.Context, pod Pod) bool
}

// ShardManagerClient communicates with the Shard Manager control plane.
type ShardManagerClient interface {
	Register(ctx context.Context, pod PodAddress, role Role) error
	Unregister(ctx context.Context, pod PodAddress) error
	NotifyUnhealthyPod(ctx context.Context, pod PodAddress) error
	GetAssignments(ctx context.Context, role Role) (map[ShardID]*PodAddress, error)
}

// MessageCodec encodes and decodes messages, replies, business errors, and stream payloads.
type MessageCodec[Msg any] interface {
	EncodeMessage(msg Msg) ([]byte, error)
	DecodeMessage(data []byte) (Msg, error)

	EncodeReply(reply any) ([]byte, error)
	DecodeReply(msg Msg, data []byte) (any, error)

	EncodeError(err error) ([]byte, error)
	DecodeError(data []byte) (error, error)

	EncodeStreamElement(elem any) ([]byte, error)
	DecodeStreamElement(msg Msg, data []byte) (any, error)

	EncodeStreamInput(elem any) ([]byte, error)
	DecodeStreamInput(msg Msg, data []byte) (any, error)
}
