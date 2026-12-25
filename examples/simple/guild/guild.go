// Package guild defines the example Guild entity used by the simple and complex examples.
package guild

import (
	"context"
	"fmt"
	"slices"

	"github.com/espen7/shard/pkg/shard"
)

// GuildFullError is a typed business error returned when a guild reaches max capacity.
type GuildFullError struct {
	MaxMembers int
}

// Error implements the error interface.
func (e *GuildFullError) Error() string {
	return fmt.Sprintf("guild is full (max %d members)", e.MaxMembers)
}

// Msg is the sealed message interface for Guild entities.
type Msg interface {
	isGuildMsg()
}

// Join requests that UserID join the guild.
type Join struct {
	UserID string
}

// Leave requests that UserID leave the guild.
type Leave struct {
	UserID string
}

// StreamMembers requests a server-sent stream of current guild member IDs.
type StreamMembers struct{}

func (Join) isGuildMsg()          {}
func (Leave) isGuildMsg()         {}
func (StreamMembers) isGuildMsg() {}

// NewCodec builds the JSONCodec for Guild messages and typed errors.
func NewCodec() *shard.JSONCodec[Msg] {
	c := shard.NewJSONCodec[Msg]()
	shard.RegisterType[Msg, Join](c, "join")
	shard.RegisterType[Msg, Leave](c, "leave")
	shard.RegisterType[Msg, StreamMembers](c, "stream_members")
	shard.RegisterType[Msg, []string](c, "members")
	shard.RegisterType[Msg, string](c, "member")
	shard.RegisterError[Msg, *GuildFullError](c, "guild_full")
	return c
}

// TypeKey is the EntityTypeKey descriptor for guilds.
var TypeKey = shard.NewEntityTypeKey("guild", NewCodec())

// Behavior returns the per-guild entity behavior.
func Behavior(_ context.Context, entityID string) (shard.EntityHandler[Msg], func(context.Context) error, error) {
	members := make(map[string]struct{})
	handler := shard.EntityHandlerFunc[Msg](func(_ context.Context, msg Msg) (any, error) {
		switch m := msg.(type) {
		case Join:
			if _, exists := members[m.UserID]; !exists && len(members) >= 5 {
				return nil, &GuildFullError{MaxMembers: 5}
			}
			members[m.UserID] = struct{}{}
			return sortedMembers(members), nil
		case Leave:
			delete(members, m.UserID)
			return nil, nil
		case StreamMembers:
			snapshot := sortedMembers(members)
			return shard.Streamed[string]{
				Run: func(_ context.Context, emit func(string) error) error {
					for _, u := range snapshot {
						if err := emit(u); err != nil {
							return err
						}
					}
					return nil
				},
			}, nil
		default:
			return nil, fmt.Errorf("unknown message %T for guild %s", msg, entityID)
		}
	})
	return handler, nil, nil
}

func sortedMembers(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}
