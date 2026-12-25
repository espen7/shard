package shard

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
)

type jsonEnvelope struct {
	Type string          `json:"t"`
	Data json.RawMessage `json:"d,omitempty"`
}

type codecTypeEntry struct {
	name    string
	isPtr   bool
	elemTyp reflect.Type
}

// JSONCodec is a MessageCodec backed by encoding/json with explicit type tags.
// Register concrete message, reply, stream, and business error types so polymorphic values
// and typed errors round-trip accurately across pods.
type JSONCodec[Msg any] struct {
	byType map[reflect.Type]codecTypeEntry
	byName map[string]codecTypeEntry
}

// NewJSONCodec creates an empty JSONCodec registry.
func NewJSONCodec[Msg any]() *JSONCodec[Msg] {
	return &JSONCodec[Msg]{
		byType: make(map[reflect.Type]codecTypeEntry),
		byName: make(map[string]codecTypeEntry),
	}
}

// RegisterType registers a concrete message, reply, or stream payload type T under name.
func RegisterType[Msg any, T any](c *JSONCodec[Msg], name string) {
	t := reflect.TypeFor[T]()
	isPtr := false
	elemTyp := t
	if t.Kind() == reflect.Pointer {
		isPtr = true
		elemTyp = t.Elem()
	}
	entry := codecTypeEntry{
		name:    name,
		isPtr:   isPtr,
		elemTyp: elemTyp,
	}
	c.byType[t] = entry
	c.byName[name] = entry
}

// RegisterError registers a concrete error type E under name so errors.As works across pod boundaries.
func RegisterError[Msg any, E error](c *JSONCodec[Msg], name string) {
	RegisterType[Msg, E](c, name)
}

func (c *JSONCodec[Msg]) encodeValue(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	t := reflect.TypeOf(v)
	entry, ok := c.byType[t]
	if !ok {
		// Allow pointer when value type was registered, or vice versa.
		if t.Kind() == reflect.Pointer {
			entry, ok = c.byType[t.Elem()]
		} else {
			entry, ok = c.byType[reflect.PointerTo(t)]
		}
		if !ok {
			return nil, fmt.Errorf("type %s is not registered in JSONCodec", t.String())
		}
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(jsonEnvelope{Type: entry.name, Data: raw})
}

func (c *JSONCodec[Msg]) decodeValue(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var env jsonEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, err
	}
	if env.Type == "__plain_error" {
		var msg string
		if err := json.Unmarshal(env.Data, &msg); err != nil {
			return nil, err
		}
		return errors.New(msg), nil
	}
	entry, ok := c.byName[env.Type]
	if !ok {
		return nil, fmt.Errorf("unknown type tag %q in JSONCodec", env.Type)
	}
	ptr := reflect.New(entry.elemTyp)
	if len(env.Data) > 0 && string(env.Data) != "null" {
		if err := json.Unmarshal(env.Data, ptr.Interface()); err != nil {
			return nil, err
		}
	}
	if entry.isPtr {
		return ptr.Interface(), nil
	}
	return ptr.Elem().Interface(), nil
}

// EncodeMessage encodes a Msg to JSON wire bytes.
func (c *JSONCodec[Msg]) EncodeMessage(msg Msg) ([]byte, error) {
	return c.encodeValue(msg)
}

// DecodeMessage decodes JSON wire bytes back into Msg.
func (c *JSONCodec[Msg]) DecodeMessage(data []byte) (Msg, error) {
	var zero Msg
	v, err := c.decodeValue(data)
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

// EncodeReply encodes a handler reply to JSON wire bytes.
func (c *JSONCodec[Msg]) EncodeReply(reply any) ([]byte, error) {
	return c.encodeValue(reply)
}

// DecodeReply decodes a reply payload from JSON wire bytes.
func (c *JSONCodec[Msg]) DecodeReply(_ Msg, data []byte) (any, error) {
	return c.decodeValue(data)
}

// EncodeError encodes a business error; unregistered errors fall back to plain error messages.
func (c *JSONCodec[Msg]) EncodeError(err error) ([]byte, error) {
	if err == nil {
		return nil, nil
	}
	if b, encErr := c.encodeValue(err); encErr == nil {
		return b, nil
	}
	raw, marshalErr := json.Marshal(err.Error())
	if marshalErr != nil {
		return nil, marshalErr
	}
	return json.Marshal(jsonEnvelope{Type: "__plain_error", Data: raw})
}

// DecodeError decodes a business error from JSON wire bytes.
func (c *JSONCodec[Msg]) DecodeError(data []byte) (error, error) {
	v, err := c.decodeValue(data)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	decodedErr, ok := v.(error)
	if !ok {
		return nil, fmt.Errorf("decoded value %T does not implement error", v)
	}
	return decodedErr, nil
}

// EncodeStreamElement encodes an outgoing stream item.
func (c *JSONCodec[Msg]) EncodeStreamElement(elem any) ([]byte, error) {
	return c.encodeValue(elem)
}

// DecodeStreamElement decodes an outgoing stream item.
func (c *JSONCodec[Msg]) DecodeStreamElement(_ Msg, data []byte) (any, error) {
	return c.decodeValue(data)
}

// EncodeStreamInput encodes a duplex incoming stream item.
func (c *JSONCodec[Msg]) EncodeStreamInput(elem any) ([]byte, error) {
	return c.encodeValue(elem)
}

// DecodeStreamInput decodes a duplex incoming stream item.
func (c *JSONCodec[Msg]) DecodeStreamInput(_ Msg, data []byte) (any, error) {
	return c.decodeValue(data)
}

// UniformCodec builds a MessageCodec where messages, replies, errors, and stream payloads
// all share the same encode and decode functions.
func UniformCodec[Msg any](
	encode func(any) ([]byte, error),
	decode func([]byte) (any, error),
) MessageCodec[Msg] {
	return &uniformCodec[Msg]{encode: encode, decode: decode}
}

type uniformCodec[Msg any] struct {
	encode func(any) ([]byte, error)
	decode func([]byte) (any, error)
}

func (u *uniformCodec[Msg]) EncodeMessage(msg Msg) ([]byte, error) {
	return u.encode(msg)
}

func (u *uniformCodec[Msg]) DecodeMessage(data []byte) (Msg, error) {
	var zero Msg
	v, err := u.decode(data)
	if err != nil {
		return zero, err
	}
	if v == nil {
		return zero, nil
	}
	msg, ok := v.(Msg)
	if !ok {
		return zero, fmt.Errorf("decoded value %T does not match message type %T", v, zero)
	}
	return msg, nil
}

func (u *uniformCodec[Msg]) EncodeReply(reply any) ([]byte, error) {
	if reply == nil {
		return nil, nil
	}
	return u.encode(reply)
}

func (u *uniformCodec[Msg]) DecodeReply(_ Msg, data []byte) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	return u.decode(data)
}

func (u *uniformCodec[Msg]) EncodeError(err error) ([]byte, error) {
	if err == nil {
		return nil, nil
	}
	return u.encode(err)
}

func (u *uniformCodec[Msg]) DecodeError(data []byte) (error, error) {
	if len(data) == 0 {
		return nil, nil
	}
	v, err := u.decode(data)
	if err != nil {
		return nil, err
	}
	decodedErr, ok := v.(error)
	if !ok {
		return nil, fmt.Errorf("decoded value %T does not implement error", v)
	}
	return decodedErr, nil
}

func (u *uniformCodec[Msg]) EncodeStreamElement(elem any) ([]byte, error) {
	return u.encode(elem)
}

func (u *uniformCodec[Msg]) DecodeStreamElement(_ Msg, data []byte) (any, error) {
	return u.decode(data)
}

func (u *uniformCodec[Msg]) EncodeStreamInput(elem any) ([]byte, error) {
	return u.encode(elem)
}

func (u *uniformCodec[Msg]) DecodeStreamInput(_ Msg, data []byte) (any, error) {
	return u.decode(data)
}
