package shard

import (
	"errors"
	"fmt"
)

// Sentinel errors for cluster-level failures. Use errors.Is to match.
var (
	ErrMailboxFull               = errors.New("entity mailbox is full")
	ErrSendTimeout               = errors.New("send timed out")
	ErrPodUnavailable            = errors.New("pod is unavailable")
	ErrStreamCancelled           = errors.New("stream connection was cancelled")
	ErrInvalidShardID            = errors.New("invalid shard id")
	ErrEntityInterrupted         = errors.New("entity message processing was interrupted")
	ErrMessageDiscarded          = errors.New("message discarded because entity is not running")
	ErrSerialization             = errors.New("serialization error")
	ErrTransport                 = errors.New("transport error")
	ErrEntityDefect              = errors.New("entity defect")
	ErrEntityNotManagedByThisPod = errors.New("entity is not managed by this pod")
)

// ClusterError marks errors raised by the cluster/transport rather than entity business logic.
type ClusterError interface {
	error
	IsClusterError() bool
}

// IsClusterError reports whether err (or any error in its unwrap chain) is a ClusterError.
func IsClusterError(err error) bool {
	var ce ClusterError
	return errors.As(err, &ce)
}

// MailboxFullError indicates the target entity's mailbox reached capacity.
type MailboxFullError struct {
	EntityType string
	EntityID   string
}

func (e *MailboxFullError) Error() string {
	return fmt.Sprintf("mailbox of %s %s is full", e.EntityType, e.EntityID)
}
func (e *MailboxFullError) Unwrap() error        { return ErrMailboxFull }
func (e *MailboxFullError) IsClusterError() bool { return true }

// SendTimeoutError indicates a Send or SendDiscard call exceeded its deadline.
type SendTimeoutError struct {
	EntityType string
	EntityID   string
}

func (e *SendTimeoutError) Error() string {
	return fmt.Sprintf("timeout sending message to %s %s", e.EntityType, e.EntityID)
}
func (e *SendTimeoutError) Unwrap() error        { return ErrSendTimeout }
func (e *SendTimeoutError) IsClusterError() bool { return true }

// PodUnavailableError indicates the target pod could not be reached.
type PodUnavailableError struct {
	Pod PodAddress
	Err error
}

func (e *PodUnavailableError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("pod %s is unavailable: %v", e.Pod, e.Err)
	}
	return fmt.Sprintf("pod %s is unavailable", e.Pod)
}
func (e *PodUnavailableError) Unwrap() error        { return ErrPodUnavailable }
func (e *PodUnavailableError) IsClusterError() bool { return true }

// StreamCancelledError indicates an active reply stream was interrupted (e.g. rebalance or pod loss).
type StreamCancelledError struct {
	Cause error
}

func (e *StreamCancelledError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("stream connection was cancelled: %v", e.Cause)
	}
	return ErrStreamCancelled.Error()
}
func (e *StreamCancelledError) Unwrap() error        { return ErrStreamCancelled }
func (e *StreamCancelledError) IsClusterError() bool { return true }

// InvalidShardIDError indicates the shard ID computed for an entity is out of range.
type InvalidShardIDError struct {
	EntityID string
	ShardID  ShardID
}

func (e *InvalidShardIDError) Error() string {
	return fmt.Sprintf("invalid shard id %d for entity %s", e.ShardID, e.EntityID)
}
func (e *InvalidShardIDError) Unwrap() error        { return ErrInvalidShardID }
func (e *InvalidShardIDError) IsClusterError() bool { return true }

// EntityInterruptedError indicates the entity stopped before completing a message.
type EntityInterruptedError struct {
	EntityType string
	EntityID   string
}

func (e *EntityInterruptedError) Error() string {
	return fmt.Sprintf("processing of a message by %s %s was interrupted", e.EntityType, e.EntityID)
}
func (e *EntityInterruptedError) Unwrap() error        { return ErrEntityInterrupted }
func (e *EntityInterruptedError) IsClusterError() bool { return true }

// MessageDiscardedError indicates the entity was not running and LoadEntity rejected starting it.
type MessageDiscardedError struct {
	EntityType string
	EntityID   string
}

func (e *MessageDiscardedError) Error() string {
	return fmt.Sprintf("message to %s %s was discarded because the entity is not running", e.EntityType, e.EntityID)
}
func (e *MessageDiscardedError) Unwrap() error        { return ErrMessageDiscarded }
func (e *MessageDiscardedError) IsClusterError() bool { return true }

// SerializationError indicates a failure encoding or decoding a message, reply, or stream element.
type SerializationError struct {
	Action string
	Err    error
}

func (e *SerializationError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("failed to %s: %v", e.Action, e.Err)
	}
	return fmt.Sprintf("failed to %s", e.Action)
}
func (e *SerializationError) Unwrap() error        { return ErrSerialization }
func (e *SerializationError) IsClusterError() bool { return true }

// TransportError indicates an unexpected pod-to-pod transport failure.
type TransportError struct {
	Message string
	Err     error
}

func (e *TransportError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("transport error (%s): %v", e.Message, e.Err)
	}
	return "transport error: " + e.Message
}
func (e *TransportError) Unwrap() error        { return ErrTransport }
func (e *TransportError) IsClusterError() bool { return true }

// EntityDefectError indicates an entity panicked or failed to start.
type EntityDefectError struct {
	Message string
}

func (e *EntityDefectError) Error() string {
	return e.Message
}
func (e *EntityDefectError) Unwrap() error        { return ErrEntityDefect }
func (e *EntityDefectError) IsClusterError() bool { return true }

// EntityNotManagedByThisPodError indicates a pod does not currently host the entity's shard or is stopping.
type EntityNotManagedByThisPodError struct {
	EntityID string
}

func (e *EntityNotManagedByThisPodError) Error() string {
	return fmt.Sprintf("entity %s is not managed by this pod", e.EntityID)
}
func (e *EntityNotManagedByThisPodError) Unwrap() error        { return ErrEntityNotManagedByThisPod }
func (e *EntityNotManagedByThisPodError) IsClusterError() bool { return true }

// retryableError marks transport/routing failures that should trigger a retry on the sender.
type retryableError struct {
	err error
}

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }
