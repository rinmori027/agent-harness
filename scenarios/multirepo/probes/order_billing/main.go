package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

func waitTCP(rawURL string, timeout time.Duration) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", u.Host, 150*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s", u.Host)
}

func main() {
	callerURL := os.Getenv("CALLER_URL")
	calleeURL := os.Getenv("CALLEE_URL")
	if callerURL == "" || calleeURL == "" {
		fmt.Fprintln(os.Stderr, "CALLER_URL and CALLEE_URL are required")
		os.Exit(2)
	}
	if err := waitTCP(calleeURL, 10*time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "callee not ready: %v\n", err)
		os.Exit(1)
	}
	if err := waitTCP(callerURL, 10*time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "caller not ready: %v\n", err)
		os.Exit(1)
	}

	reqBody := []byte(`{"OrderID":"ord-contract-1","TenantID":"tenant-alpha","SKU":"gpu-1","Quantity":2,"AmountCent":5000,"TraceID":"tr-contract-1"}`)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(strings.TrimRight(callerURL, "/")+"/v1/orders", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		fmt.Fprintf(os.Stderr, "POST /v1/orders failed: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "order-svc returned HTTP %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		os.Exit(1)
	}
	var out struct {
		OrderID        string `json:"order_id"`
		BillingReceipt string `json:"billing_receipt"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		fmt.Fprintf(os.Stderr, "decode response: %v (%s)\n", err, string(body))
		os.Exit(1)
	}
	if out.OrderID != "ord-contract-1" || out.BillingReceipt == "" {
		fmt.Fprintf(os.Stderr, "unexpected response payload: %s\n", string(body))
		os.Exit(1)
	}
	fmt.Printf("CONTRACT_OK order=%s receipt=%s\n", out.OrderID, out.BillingReceipt)
}
