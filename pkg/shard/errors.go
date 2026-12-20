package shard

import (
	"errors"
	"fmt"
)

// Sentinel errors for cluster-level failures. Use errors.Is to match.
var (
	// ErrMailboxFull is returned when an entity's mailbox has reached capacity.
	ErrMailboxFull = errors.New("entity mailbox is full")
	// ErrSendTimeout is returned when a Send or SendDiscard call exceeds its deadline.
	ErrSendTimeout = errors.New("send timed out")
	// ErrPodUnavailable is returned when the target pod cannot be reached.
	ErrPodUnavailable = errors.New("pod is unavailable")
	// ErrStreamCancelled is returned when an active stream is interrupted.
	ErrStreamCancelled = errors.New("stream connection was cancelled")
	// ErrInvalidShardID is returned when a computed shard ID is out of range.
	ErrInvalidShardID = errors.New("invalid shard id")
	// ErrEntityInterrupted is returned when an entity stops before finishing a message.
	ErrEntityInterrupted = errors.New("entity message processing was interrupted")
	// ErrMessageDiscarded is returned when LoadEntity declines to start an inactive entity.
	ErrMessageDiscarded = errors.New("message discarded because entity is not running")
	// ErrSerialization is returned when encoding or decoding fails.
	ErrSerialization = errors.New("serialization error")
	// ErrTransport is returned for unexpected pod-to-pod transport failures.
	ErrTransport = errors.New("transport error")
	// ErrEntityDefect is returned when an entity panics or fails to start.
	ErrEntityDefect = errors.New("entity defect")
	// ErrEntityNotManagedByThisPod is returned when a pod does not own the target shard.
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

// Error implements the error interface.
func (e *MailboxFullError) Error() string {
	return fmt.Sprintf("mailbox of %s %s is full", e.EntityType, e.EntityID)
}

// Unwrap returns ErrMailboxFull.
func (e *MailboxFullError) Unwrap() error { return ErrMailboxFull }

// IsClusterError implements ClusterError.
func (e *MailboxFullError) IsClusterError() bool { return true }

// SendTimeoutError indicates a Send or SendDiscard call exceeded its deadline.
type SendTimeoutError struct {
	EntityType string
	EntityID   string
}

// Error implements the error interface.
func (e *SendTimeoutError) Error() string {
	return fmt.Sprintf("timeout sending message to %s %s", e.EntityType, e.EntityID)
}

// Unwrap returns ErrSendTimeout.
func (e *SendTimeoutError) Unwrap() error { return ErrSendTimeout }

// IsClusterError implements ClusterError.
func (e *SendTimeoutError) IsClusterError() bool { return true }

// PodUnavailableError indicates the target pod could not be reached.
type PodUnavailableError struct {
	Pod PodAddress
	Err error
}

// Error implements the error interface.
func (e *PodUnavailableError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("pod %s is unavailable: %v", e.Pod, e.Err)
	}
	return fmt.Sprintf("pod %s is unavailable", e.Pod)
}

// Unwrap returns ErrPodUnavailable.
func (e *PodUnavailableError) Unwrap() error { return ErrPodUnavailable }

// IsClusterError implements ClusterError.
func (e *PodUnavailableError) IsClusterError() bool { return true }

// StreamCancelledError indicates an active reply stream was interrupted (e.g. rebalance or pod loss).
type StreamCancelledError struct {
	Cause error
}

// Error implements the error interface.
func (e *StreamCancelledError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("stream connection was cancelled: %v", e.Cause)
	}
	return ErrStreamCancelled.Error()
}

// Unwrap returns ErrStreamCancelled.
func (e *StreamCancelledError) Unwrap() error { return ErrStreamCancelled }

// IsClusterError implements ClusterError.
func (e *StreamCancelledError) IsClusterError() bool { return true }

// InvalidShardIDError indicates the shard ID computed for an entity is out of range.
type InvalidShardIDError struct {
	EntityID string
	ShardID  ShardID
}

// Error implements the error interface.
func (e *InvalidShardIDError) Error() string {
	return fmt.Sprintf("invalid shard id %d for entity %s", e.ShardID, e.EntityID)
}

// Unwrap returns ErrInvalidShardID.
func (e *InvalidShardIDError) Unwrap() error { return ErrInvalidShardID }

// IsClusterError implements ClusterError.
func (e *InvalidShardIDError) IsClusterError() bool { return true }

// EntityInterruptedError indicates the entity stopped before completing a message.
type EntityInterruptedError struct {
	EntityType string
	EntityID   string
}

// Error implements the error interface.
func (e *EntityInterruptedError) Error() string {
	return fmt.Sprintf("processing of a message by %s %s was interrupted", e.EntityType, e.EntityID)
}

// Unwrap returns ErrEntityInterrupted.
func (e *EntityInterruptedError) Unwrap() error { return ErrEntityInterrupted }

// IsClusterError implements ClusterError.
func (e *EntityInterruptedError) IsClusterError() bool { return true }

// MessageDiscardedError indicates the entity was not running and LoadEntity rejected starting it.
type MessageDiscardedError struct {
	EntityType string
	EntityID   string
}

// Error implements the error interface.
func (e *MessageDiscardedError) Error() string {
	return fmt.Sprintf("message to %s %s was discarded because the entity is not running", e.EntityType, e.EntityID)
}

// Unwrap returns ErrMessageDiscarded.
func (e *MessageDiscardedError) Unwrap() error { return ErrMessageDiscarded }

// IsClusterError implements ClusterError.
func (e *MessageDiscardedError) IsClusterError() bool { return true }

// SerializationError indicates a failure encoding or decoding a message, reply, or stream element.
type SerializationError struct {
	Action string
	Err    error
}

// Error implements the error interface.
func (e *SerializationError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("failed to %s: %v", e.Action, e.Err)
	}
	return fmt.Sprintf("failed to %s", e.Action)
}

// Unwrap returns ErrSerialization.
func (e *SerializationError) Unwrap() error { return ErrSerialization }

// IsClusterError implements ClusterError.
func (e *SerializationError) IsClusterError() bool { return true }

// TransportError indicates an unexpected pod-to-pod transport failure.
type TransportError struct {
	Message string
	Err     error
}

// Error implements the error interface.
func (e *TransportError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("transport error (%s): %v", e.Message, e.Err)
	}
	return "transport error: " + e.Message
}

// Unwrap returns ErrTransport.
func (e *TransportError) Unwrap() error { return ErrTransport }

// IsClusterError implements ClusterError.
func (e *TransportError) IsClusterError() bool { return true }

// EntityDefectError indicates an entity panicked or failed to start.
type EntityDefectError struct {
	Message string
}

// Error implements the error interface.
func (e *EntityDefectError) Error() string {
	return e.Message
}

// Unwrap returns ErrEntityDefect.
func (e *EntityDefectError) Unwrap() error { return ErrEntityDefect }

// IsClusterError implements ClusterError.
func (e *EntityDefectError) IsClusterError() bool { return true }

// EntityNotManagedByThisPodError indicates a pod does not currently host the entity's shard or is stopping.
type EntityNotManagedByThisPodError struct {
	EntityID string
}

// Error implements the error interface.
func (e *EntityNotManagedByThisPodError) Error() string {
	return fmt.Sprintf("entity %s is not managed by this pod", e.EntityID)
}

// Unwrap returns ErrEntityNotManagedByThisPod.
func (e *EntityNotManagedByThisPodError) Unwrap() error { return ErrEntityNotManagedByThisPod }

// IsClusterError implements ClusterError.
func (e *EntityNotManagedByThisPodError) IsClusterError() bool { return true }

// retryableError marks transport/routing failures that should trigger a retry on the sender.
type retryableError struct {
	err error
}

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }
