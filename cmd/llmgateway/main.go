package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"github.com/secacy/agent-harness/internal/gateway"
)

func main() {
	addr := flag.String("addr", envOr("GATEWAY_ADDR", ":8090"), "HTTP listen address")
	redisAddr := flag.String("redis", envOr("REDIS_ADDR", "127.0.0.1:6379"), "Redis server address")
	redisPrefix := flag.String("redis-prefix", envOr("REDIS_PREFIX", "llmgw"), "Redis key prefix")
	mysqlDSN := flag.String("mysql-dsn", os.Getenv("MYSQL_DSN"), "Optional MySQL DSN for GD8 outbound EpochVerifier")
	internalToken := flag.String("internal-token", os.Getenv("GATEWAY_INTERNAL_TOKEN"), "Internal Bearer token for Workers")
	replicas := flag.Int("replicas", envIntOr("GATEWAY_REPLICAS", 1), "Known gateway replica count for GD9 fail-open scaling")
	failClosed := flag.Bool("fail-closed", os.Getenv("GATEWAY_FAIL_CLOSED") == "true", "Fail-closed on Redis outage instead of local fail-open")
	flag.Parse()

	keys, err := loadKeys()
	if err != nil {
		log.Fatalf("load upstream keys: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         *redisAddr,
		DialTimeout:  300 * time.Millisecond,
		ReadTimeout:  300 * time.Millisecond,
		WriteTimeout: 300 * time.Millisecond,
		MaxRetries:   -1, // fail fast into GD9 FailoverQuotaStore (go-redis treats 0 as default 3 retries)
	})
	defer rdb.Close()

	primaryStore := gateway.NewRedisQuotaStore(rdb, *redisPrefix)
	quotaStore := gateway.NewFailoverQuotaStore(primaryStore, gateway.FailoverConfig{
		FailClosed:    *failClosed,
		ReplicaCount:  *replicas,
		DegradedScale: 0.80,
		RecoveryScale: 0.80,
		OnDegrade: func(err error) {
			log.Printf("WARN: %s", gateway.FormatDegradedNotice(*addr, err))
		},
		OnRecover: func() {
			log.Printf("INFO: gateway[%s] Redis recovered; entering 1-window conservative recovery", *addr)
		},
	})

	var verifier gateway.EpochVerifier
	if *mysqlDSN != "" {
		db, err := sql.Open("mysql", *mysqlDSN)
		if err != nil {
			log.Fatalf("open mysql: %v", err)
		}
		defer db.Close()
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(8)
		v, err := gateway.NewMySQLEpochVerifier(db)
		if err != nil {
			log.Fatalf("init epoch verifier: %v", err)
		}
		verifier = v
		log.Printf("INFO: GD8 MySQL EpochVerifier enabled")
	}

	gw, err := gateway.New(gateway.Config{
		InternalAuthToken: *internalToken,
		Keys:              keys,
		EpochVerifier:     verifier,
		TokenAlgo:         gateway.TokenAlgoSlidingBuckets,
		ConcurrencyTTL:    15 * time.Second,
		MaxQueueWait:      3 * time.Second,
	}, quotaStore)
	if err != nil {
		log.Fatalf("init gateway: %v", err)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("INFO: llmgateway listening on %s (keys=%d replicas=%d fail_closed=%v)", *addr, len(keys), *replicas, *failClosed)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("INFO: shutting down llmgateway...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func loadKeys() ([]gateway.UpstreamKeyConfig, error) {
	if raw := strings.TrimSpace(os.Getenv("GATEWAY_KEYS_JSON")); raw != "" {
		var keys []gateway.UpstreamKeyConfig
		if err := json.Unmarshal([]byte(raw), &keys); err != nil {
			return nil, fmt.Errorf("parse GATEWAY_KEYS_JSON: %w", err)
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("GATEWAY_KEYS_JSON must contain at least one key")
		}
		return keys, nil
	}

	apiKey := strings.TrimSpace(os.Getenv("DEEPSEEK_API_KEY"))
	if apiKey == "" {
		return nil, fmt.Errorf("DEEPSEEK_API_KEY or GATEWAY_KEYS_JSON is required")
	}
	endpoint := envOr("DEEPSEEK_ENDPOINT", "https://api.deepseek.com/chat/completions")
	return []gateway.UpstreamKeyConfig{
		{
			KeyID:      "deepseek-primary",
			QuotaGroup: envOr("DEEPSEEK_ACCOUNT_ID", "deepseek-acct-1"),
			Provider:   "deepseek",
			APIKey:     apiKey,
			Endpoint:   endpoint,
			Limits: gateway.BucketLimits{
				Window:         60 * time.Second,
				RPM:            envIntOr("DEEPSEEK_RPM", 600),
				ITPM:           int64(envIntOr("DEEPSEEK_ITPM", 1000000)),
				OTPM:           int64(envIntOr("DEEPSEEK_OTPM", 200000)),
				MaxConcurrency: envIntOr("DEEPSEEK_MAX_CONCURRENCY", 100),
			},
		},
	}, nil
}

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envIntOr(k string, def int) int {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}
