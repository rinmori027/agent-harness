package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"

	"github.com/acme/billing-svc/internal/billing"
	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type memLedgerTransport struct{}

func (memLedgerTransport) DoCall(_ context.Context, _ types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	return client.CallResponse{Payload: []byte("rcpt:" + req.Method)}, nil
}

func (memLedgerTransport) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "listen address")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}
	svc := billing.NewService(client.NewClient("rpc://ledger", memLedgerTransport{}))
	fmt.Fprintf(os.Stdout, "READY %s\n", ln.Addr().String())
	if err := http.Serve(ln, billing.NewHTTPHandler(svc)); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
