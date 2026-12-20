package shard_test

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/espen7/shard/pkg/shard"
)

type protoTestErr struct {
	Detail string
}

func (e *protoTestErr) Error() string {
	return fmt.Sprintf("proto error: %s", e.Detail)
}

func TestProtoCodec(t *testing.T) {
	c := shard.NewProtoCodec[any]()
	shard.RegisterProtoType[any, *wrapperspb.StringValue](c, "str")
	shard.RegisterProtoType[any, *wrapperspb.Int32Value](c, "int32")
	shard.RegisterProtoError[any, *protoTestErr, *wrapperspb.StringValue](
		c,
		"proto_test_err",
		func(e *protoTestErr) *wrapperspb.StringValue { return wrapperspb.String(e.Detail) },
		func(p *wrapperspb.StringValue) *protoTestErr { return &protoTestErr{Detail: p.GetValue()} },
	)

	t.Run("roundtrips protobuf message and reply", func(t *testing.T) {
		in := wrapperspb.String("hello-proto")
		raw, err := c.EncodeMessage(in)
		if err != nil {
			t.Fatalf("EncodeMessage: %v", err)
		}
		out, err := c.DecodeMessage(raw)
		if err != nil {
			t.Fatalf("DecodeMessage: %v", err)
		}
		got, ok := out.(*wrapperspb.StringValue)
		if !ok || got.GetValue() != "hello-proto" {
			t.Fatalf("unexpected decoded message: %#v", out)
		}

		repBytes, err := c.EncodeReply(wrapperspb.Int32(99))
		if err != nil {
			t.Fatalf("EncodeReply: %v", err)
		}
		repVal, err := c.DecodeReply(in, repBytes)
		if err != nil {
			t.Fatalf("DecodeReply: %v", err)
		}
		if iv, ok := repVal.(*wrapperspb.Int32Value); !ok || iv.GetValue() != 99 {
			t.Fatalf("unexpected decoded reply: %#v", repVal)
		}
	})

	t.Run("roundtrips registered typed error and plain fallback error", func(t *testing.T) {
		raw, err := c.EncodeError(&protoTestErr{Detail: "full"})
		if err != nil {
			t.Fatalf("EncodeError: %v", err)
		}
		decoded, err := c.DecodeError(raw)
		if err != nil {
			t.Fatalf("DecodeError: %v", err)
		}
		var target *protoTestErr
		if !errors.As(decoded, &target) || target.Detail != "full" {
			t.Fatalf("expected *protoTestErr{Detail:full}, got %v", decoded)
		}

		plainBytes, err := c.EncodeError(errors.New("unregistered"))
		if err != nil {
			t.Fatalf("EncodeError plain: %v", err)
		}
		plainOut, err := c.DecodeError(plainBytes)
		if err != nil || plainOut == nil || plainOut.Error() != "unregistered" {
			t.Fatalf("unexpected plain error roundtrip: %v (err=%v)", plainOut, err)
		}
	})
}
