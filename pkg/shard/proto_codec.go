package shard

import (
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"
)

const (
	protoTagEmpty byte = 0x00
	protoTagMsg   byte = 0x01
	protoTagError byte = 0x02
)

type protoTypeEntry struct {
	name    string
	newMsg  func() proto.Message
	toError func(proto.Message) error
	fromErr func(error) (proto.Message, bool)
}

// ProtoCodec is a MessageCodec backed by google.golang.org/protobuf/proto.
// Concrete proto.Message types (messages, replies, stream payloads) and optional
// typed error adapters are registered by unique name tags.
type ProtoCodec[Msg any] struct {
	byType map[reflect.Type]protoTypeEntry
	byName map[string]protoTypeEntry
}

// NewProtoCodec creates an empty ProtoCodec registry.
func NewProtoCodec[Msg any]() *ProtoCodec[Msg] {
	return &ProtoCodec[Msg]{
		byType: make(map[reflect.Type]protoTypeEntry),
		byName: make(map[string]protoTypeEntry),
	}
}

// RegisterProtoType registers a concrete proto.Message type T (typically a pointer like *pb.Join)
// under a unique tag name.
func RegisterProtoType[Msg any, T proto.Message](c *ProtoCodec[Msg], name string) {
	t := reflect.TypeFor[T]()
	elemType := t
	if elemType.Kind() == reflect.Pointer {
		elemType = elemType.Elem()
	}
	entry := protoTypeEntry{
		name: name,
		newMsg: func() proto.Message {
			return reflect.New(elemType).Interface().(proto.Message)
		},
	}
	c.byType[t] = entry
	c.byName[name] = entry
}

// RegisterProtoError registers a Go error type E paired with a protobuf message type P
// so typed business errors serialize cleanly via protobuf across pods.
func RegisterProtoError[Msg any, E error, P proto.Message](
	c *ProtoCodec[Msg],
	name string,
	toProto func(E) P,
	fromProto func(P) E,
) {
	errType := reflect.TypeFor[E]()
	pType := reflect.TypeFor[P]()
	elemType := pType
	if elemType.Kind() == reflect.Pointer {
		elemType = elemType.Elem()
	}
	entry := protoTypeEntry{
		name: name,
		newMsg: func() proto.Message {
			return reflect.New(elemType).Interface().(proto.Message)
		},
		toError: func(m proto.Message) error {
			p, ok := m.(P)
			if !ok {
				return fmt.Errorf("unexpected proto message %T for error %s", m, name)
			}
			return fromProto(p)
		},
		fromErr: func(err error) (proto.Message, bool) {
			var target E
			if !errors.As(err, &target) {
				return nil, false
			}
			return toProto(target), true
		},
	}
	c.byType[errType] = entry
	c.byName[name] = entry
}

func (c *ProtoCodec[Msg]) encodeProtoValue(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	t := reflect.TypeOf(v)
	entry, ok := c.byType[t]
	if !ok {
		return nil, fmt.Errorf("type %s is not registered in ProtoCodec", t.String())
	}
	pm, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("value %T does not implement proto.Message", v)
	}
	return marshalTaggedProto(entry.name, pm)
}

func (c *ProtoCodec[Msg]) decodeProtoValue(data []byte) (any, protoTypeEntry, error) {
	if len(data) == 0 {
		return nil, protoTypeEntry{}, nil
	}
	switch data[0] {
	case protoTagEmpty:
		return nil, protoTypeEntry{}, nil
	case protoTagError:
		return errors.New(string(data[1:])), protoTypeEntry{}, nil
	case protoTagMsg:
		nameLen, n := binary.Uvarint(data[1:])
		if n <= 0 {
			return nil, protoTypeEntry{}, errors.New("invalid proto envelope tag length")
		}
		headerEnd := 1 + n + int(nameLen)
		if headerEnd > len(data) {
			return nil, protoTypeEntry{}, errors.New("truncated proto envelope header")
		}
		name := string(data[1+n : headerEnd])
		entry, ok := c.byName[name]
		if !ok {
			return nil, protoTypeEntry{}, fmt.Errorf("unknown type tag %q in ProtoCodec", name)
		}
		pm := entry.newMsg()
		if err := proto.Unmarshal(data[headerEnd:], pm); err != nil {
			return nil, protoTypeEntry{}, err
		}
		return pm, entry, nil
	default:
		return nil, protoTypeEntry{}, fmt.Errorf("unknown proto envelope tag 0x%02x", data[0])
	}
}

func marshalTaggedProto(name string, pm proto.Message) ([]byte, error) {
	payload, err := proto.Marshal(pm)
	if err != nil {
		return nil, err
	}
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(name)))
	out := make([]byte, 0, 1+n+len(name)+len(payload))
	out = append(out, protoTagMsg)
	out = append(out, lenBuf[:n]...)
	out = append(out, name...)
	out = append(out, payload...)
	return out, nil
}

// EncodeMessage encodes a Msg to tagged protobuf bytes.
func (c *ProtoCodec[Msg]) EncodeMessage(msg Msg) ([]byte, error) {
	return c.encodeProtoValue(msg)
}

// DecodeMessage decodes tagged protobuf bytes into Msg.
func (c *ProtoCodec[Msg]) DecodeMessage(data []byte) (Msg, error) {
	var zero Msg
	v, _, err := c.decodeProtoValue(data)
	if err != nil {
		return zero, err
	}
	if v == nil {
		return zero, nil
	}
	msg, ok := v.(Msg)
	if !ok {
		return zero, fmt.Errorf("decoded value %T does not implement message type %T", v, zero)
	}
	return msg, nil
}

// EncodeReply encodes a handler reply to tagged protobuf bytes.
func (c *ProtoCodec[Msg]) EncodeReply(reply any) ([]byte, error) {
	return c.encodeProtoValue(reply)
}

// DecodeReply decodes a reply payload from tagged protobuf bytes.
func (c *ProtoCodec[Msg]) DecodeReply(_ Msg, data []byte) (any, error) {
	v, _, err := c.decodeProtoValue(data)
	return v, err
}

// EncodeError encodes a registered typed error as protobuf or falls back to a plain error message.
func (c *ProtoCodec[Msg]) EncodeError(err error) ([]byte, error) {
	if err == nil {
		return nil, nil
	}
	t := reflect.TypeOf(err)
	if entry, ok := c.byType[t]; ok && entry.fromErr != nil {
		if pm, converted := entry.fromErr(err); converted {
			return marshalTaggedProto(entry.name, pm)
		}
	}
	msg := err.Error()
	out := make([]byte, 1+len(msg))
	out[0] = protoTagError
	copy(out[1:], msg)
	return out, nil
}

// DecodeError decodes an encoded business error back into a Go error.
func (c *ProtoCodec[Msg]) DecodeError(data []byte) (error, error) {
	v, entry, err := c.decodeProtoValue(data)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	if decodedErr, ok := v.(error); ok {
		return decodedErr, nil
	}
	if entry.toError != nil {
		if pm, ok := v.(proto.Message); ok {
			return entry.toError(pm), nil
		}
	}
	return nil, fmt.Errorf("decoded value %T is not an error", v)
}

// EncodeStreamElement encodes an outgoing stream payload.
func (c *ProtoCodec[Msg]) EncodeStreamElement(elem any) ([]byte, error) {
	return c.encodeProtoValue(elem)
}

// DecodeStreamElement decodes an outgoing stream payload.
func (c *ProtoCodec[Msg]) DecodeStreamElement(_ Msg, data []byte) (any, error) {
	v, _, err := c.decodeProtoValue(data)
	return v, err
}

// EncodeStreamInput encodes a duplex incoming stream payload.
func (c *ProtoCodec[Msg]) EncodeStreamInput(elem any) ([]byte, error) {
	return c.encodeProtoValue(elem)
}

// DecodeStreamInput decodes a duplex incoming stream payload.
func (c *ProtoCodec[Msg]) DecodeStreamInput(_ Msg, data []byte) (any, error) {
	v, _, err := c.decodeProtoValue(data)
	return v, err
}
