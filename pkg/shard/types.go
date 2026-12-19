package shard

import (
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
)

// ShardID identifies a shard using 1-based indexing (1 .. NumberOfShards).
type ShardID int

// PodAddress represents the network endpoint of a pod.
type PodAddress struct {
	Host string
	Port int
}

// String returns the canonical "host:port" representation.
func (a PodAddress) String() string {
	return fmt.Sprintf("%s:%d", a.Host, a.Port)
}

// ParsePodAddress parses a "host:port" string into a PodAddress.
func ParsePodAddress(s string) (PodAddress, bool) {
	idx := strings.LastIndexByte(s, ':')
	if idx < 0 {
		return PodAddress{}, false
	}
	port, err := strconv.Atoi(s[idx+1:])
	if err != nil {
		return PodAddress{}, false
	}
	return PodAddress{Host: s[:idx], Port: port}, true
}

// Role isolates independent groups of pods and shard assignments.
type Role string

// DefaultRole is the default pod role when none is configured.
const DefaultRole Role = "default"

// String returns the role name.
func (r Role) String() string {
	return string(r)
}

// Pod describes a registered sharding node.
type Pod struct {
	Address PodAddress
	Version string
	Role    Role
}

// EncodePodValue encodes a Pod's version and role into the compact string format used by Storage.
// Percent signs and spaces in the version are escaped to match the cross-language storage format.
func EncodePodValue(pod Pod) string {
	escapedVersion := strings.ReplaceAll(strings.ReplaceAll(pod.Version, "%", "%25"), " ", "%20")
	return escapedVersion + " " + string(pod.Role)
}

// DecodePodValue decodes a Storage pod entry back into a Pod.
func DecodePodValue(address PodAddress, value string) (Pod, bool) {
	version, role, ok := strings.Cut(value, " ")
	if !ok {
		return Pod{}, false
	}
	unescapedVersion := strings.ReplaceAll(strings.ReplaceAll(version, "%20", " "), "%25", "%")
	return Pod{
		Address: address,
		Version: unescapedVersion,
		Role:    Role(role),
	}, true
}

// ShardingEventKind classifies lifecycle events emitted by ShardManager.
type ShardingEventKind int

const (
	// EventShardsAssigned indicates shards were assigned to a pod.
	EventShardsAssigned ShardingEventKind = iota + 1
	// EventShardsUnassigned indicates shards were unassigned from a pod.
	EventShardsUnassigned
	// EventPodRegistered indicates a pod registered with the Shard Manager.
	EventPodRegistered
	// EventPodUnregistered indicates a pod was unregistered from the Shard Manager.
	EventPodUnregistered
	// EventPodHealthChecked indicates a pod health check completed.
	EventPodHealthChecked
)

// ShardingEvent represents a cluster membership or shard assignment event.
type ShardingEvent struct {
	Kind       ShardingEventKind
	PodAddress PodAddress
	Role       Role
	Shards     []ShardID
	Pod        Pod
}

// String formats a ShardingEvent for human-readable logging.
func (e ShardingEvent) String() string {
	switch e.Kind {
	case EventShardsAssigned:
		return fmt.Sprintf("ShardsAssigned(pod=%s, role=%s, shards=%s)", e.PodAddress, e.Role, RenderShardIDs(e.Shards))
	case EventShardsUnassigned:
		return fmt.Sprintf("ShardsUnassigned(pod=%s, role=%s, shards=%s)", e.PodAddress, e.Role, RenderShardIDs(e.Shards))
	case EventPodRegistered:
		return fmt.Sprintf("PodRegistered(pod=%s)", e.Pod)
	case EventPodUnregistered:
		return fmt.Sprintf("PodUnregistered(pod=%s)", e.Pod)
	case EventPodHealthChecked:
		return fmt.Sprintf("PodHealthChecked(pod=%s)", e.Pod)
	default:
		return fmt.Sprintf("ShardingEvent(unknown=%d)", e.Kind)
	}
}

// RegistrationEventKind classifies local entity/topic/singleton registration events.
type RegistrationEventKind int

const (
	// EventEntityRegistered indicates an EntityType was registered on a pod.
	EventEntityRegistered RegistrationEventKind = iota + 1
	// EventTopicRegistered indicates a TopicType was registered on a pod.
	EventTopicRegistered
	// EventSingletonRegistered indicates a cluster singleton was registered on a pod.
	EventSingletonRegistered
)

// RegistrationEvent represents a local registration change on a Sharding pod.
type RegistrationEvent struct {
	Kind RegistrationEventKind
	Name string
}

// String formats a RegistrationEvent for logging.
func (e RegistrationEvent) String() string {
	switch e.Kind {
	case EventEntityRegistered:
		return "Registered entity " + e.Name
	case EventTopicRegistered:
		return "Registered topic " + e.Name
	case EventSingletonRegistered:
		return "Registered singleton " + e.Name
	default:
		return fmt.Sprintf("RegistrationEvent(unknown=%d, name=%s)", e.Kind, e.Name)
	}
}

// ShardIDFunc maps an entity ID and shard count to a 1-based ShardID.
type ShardIDFunc func(entityID string, numberOfShards int) ShardID

// FNV1aShardID is the default deterministic shard hashing function using 32-bit FNV-1a.
func FNV1aShardID(entityID string, numberOfShards int) ShardID {
	if numberOfShards <= 0 {
		return 0
	}
	h := fnv.New32a()
	// hash.Hash.Write never returns an error.
	_, _ = h.Write([]byte(entityID))
	return ShardID(h.Sum32()%uint32(numberOfShards)) + 1
}

// JavaStringShardID reproduces JVM String.hashCode() shard mapping for mixed Go/Scala clusters.
func JavaStringShardID(entityID string, numberOfShards int) ShardID {
	if numberOfShards <= 0 {
		return 0
	}
	var h int32
	for _, r := range entityID {
		if r <= 0xFFFF {
			h = 31*h + r
		} else {
			r1, r2 := utf16.EncodeRune(r)
			h = 31*h + r1
			h = 31*h + r2
		}
	}
	rem := int(h) % numberOfShards
	if rem < 0 {
		rem = -rem
	}
	return ShardID(rem + 1)
}

// RenderShardIDs renders a sorted list of shard IDs as "[1, 2, 3]".
func RenderShardIDs(ids []ShardID) string {
	if len(ids) == 0 {
		return "[]"
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	var b strings.Builder
	b.WriteByte('[')
	for i, id := range sorted {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Itoa(int(id)))
	}
	b.WriteByte(']')
	return b.String()
}
