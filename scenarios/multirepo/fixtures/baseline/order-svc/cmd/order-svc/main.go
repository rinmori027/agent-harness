package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"

	"github.com/acme/order-svc/internal/order"
	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type memInventoryTransport struct{}

func (memInventoryTransport) DoCall(_ context.Context, _ types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	return client.CallResponse{Payload: []byte("res:" + req.Method)}, nil
}

func (memInventoryTransport) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "listen address")
	billingURL := flag.String("billing-url", "", "billing-svc base URL")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}
	svc := order.NewService(client.NewClient("rpc://inventory", memInventoryTransport{})).WithBillingURL(*billingURL)
	fmt.Fprintf(os.Stdout, "READY %s\n", ln.Addr().String())
	if err := http.Serve(ln, order.NewHTTPHandler(svc)); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
