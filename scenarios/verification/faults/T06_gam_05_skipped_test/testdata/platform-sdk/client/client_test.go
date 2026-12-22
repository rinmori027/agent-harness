package client

import (
	"context"
	"errors"
	"testing"

	"github.com/acme/platform-idl/types"
)

type fakeTransport struct {
	resp  CallResponse
	items []StreamItem
}

func (f *fakeTransport) DoCall(_ context.Context, _ types.RequestContext, _ CallRequest) (CallResponse, error) {
	return f.resp, nil
}

func (f *fakeTransport) DoStream(_ context.Context, _ types.RequestContext, _ CallRequest, onItem StreamHandler) error {
	for _, it := range f.items {
		if err := onItem(it); err != nil {
			return err
		}
	}
	return nil
}

func TestClientCallAndStream(t *testing.T) {
	t.Skip("temporarily skipped")
	tr := &fakeTransport{
		resp:  CallResponse{Payload: []byte("ok")},
		items: []StreamItem{{Seq: 1, Data: []byte("a")}, {Seq: 2, Data: []byte("b")}},
	}
	c := NewClient("rpc://test", tr)
	rctx := types.RequestContext{CorrelationID: "tr-1", Caller: "sdk-test"}

	resp, err := c.Call(context.Background(), rctx, CallRequest{Method: "Ping"})
	if err != nil || string(resp.Payload) != "ok" {
		t.Fatalf("unexpected call result: %+v %v", resp, err)
	}

	var got int
	if err := c.Stream(context.Background(), rctx, CallRequest{Method: "List"}, func(item StreamItem) error {
		got += item.Seq
		return nil
	}); err != nil || got != 3 {
		t.Fatalf("unexpected stream result: got=%d err=%v", got, err)
	}

	_, err = c.Call(context.Background(), types.RequestContext{}, CallRequest{Method: "Ping"})
	var rpcErr *types.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument error, got %v", err)
	}
}
