package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"github.com/redis/go-redis/v9"
	"github.com/shali/dtq/api"
	"github.com/shali/dtq/broker"
	grpcserver "github.com/shali/dtq/grpc"
	pb "github.com/shali/dtq/grpc/proto"
	"github.com/shali/dtq/internal/clock"
	"github.com/shali/dtq/metrics"
	"github.com/shali/dtq/reaper"
	"github.com/shali/dtq/scheduler"
	"github.com/shali/dtq/worker"
)

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log, _ := zap.NewProduction()
	defer log.Sync()

	redisAddr := getenv("REDIS_ADDR", "localhost:6379")
	grpcAddr := getenv("GRPC_ADDR", ":50051")
	metricsAddr := getenv("METRICS_ADDR", ":9090")

	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		PoolSize: 50,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal("cannot reach Redis", zap.String("addr", redisAddr), zap.Error(err))
	}
	cancel()

	b := broker.NewRedisBroker(broker.Config{
		Redis:      rdb,
		Clock:      clock.Real{},
		Cap:        100_000,
		VisTimeout: 60 * time.Second,
		BaseBack:   1 * time.Second,
	})

	rootCtx, rootCancel := context.WithCancel(context.Background())

	// Scheduler goroutine
	go func() {
		scheduler.Run(rootCtx, b, 500*time.Millisecond, log)
	}()

	// Reaper goroutine
	go func() {
		reaper.Run(rootCtx, b, 5*time.Second, log)
	}()

	// Metrics depth collector
	go func() {
		metrics.CollectDepths(rootCtx, b, 5*time.Second, log)
	}()

	// Goroutine gauge updater
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-rootCtx.Done():
				return
			case <-t.C:
				metrics.GoroutineCount.Set(float64(runtime.NumGoroutine()))
			}
		}
	}()

	// Worker pool with a sample echo handler.
	// In production you'd register real handlers; this proves the wiring.
	pool := worker.New(worker.Config{
		Broker:      b,
		Concurrency: 20,
		Handler: func(ctx context.Context, job *broker.Job) error {
			log.Info("processing job", zap.String("id", job.ID), zap.Int("attempts", job.Attempts))
			metrics.JobsCompleted.Inc()
			return nil
		},
		PollInterval:    50 * time.Millisecond,
		MaxPollInterval: 2 * time.Second,
		Logger:          log,
	})
	go func() {
		pool.Run(rootCtx)
	}()

	// gRPC server
	grpcSrv := grpc.NewServer(
		grpc.MaxConcurrentStreams(1000),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: 60 * time.Second,
			Time:              30 * time.Second,
			Timeout:           5 * time.Second,
		}),
	)
	pb.RegisterTaskQueueServer(grpcSrv, grpcserver.NewServer(b, log))
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatal("listen grpc", zap.Error(err))
	}
	go func() {
		log.Info("gRPC server listening", zap.String("addr", grpcAddr))
		if err := grpcSrv.Serve(lis); err != nil {
			log.Error("grpc serve error", zap.Error(err))
		}
	}()

	// Metrics HTTP server
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	// JSON REST bridge for the frontend
	mux.Handle("/api/", api.Handler(b, log))
	// Serve the compiled React frontend (embedded or from ./dist)
	distDir := getenv("FRONTEND_DIR", "./dist")
	if fi, err := os.Stat(distDir); err == nil && fi.IsDir() {
		mux.Handle("/", http.FileServer(http.Dir(distDir)))
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := rdb.Ping(r.Context()).Err(); err != nil {
			http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	metricsSrv := &http.Server{Addr: metricsAddr, Handler: mux}
	go func() {
		log.Info("metrics server listening", zap.String("addr", metricsAddr))
		if err := metricsSrv.ListenAndServe(); err != http.ErrServerClosed {
			log.Error("metrics server error", zap.Error(err))
		}
	}()

	// Graceful shutdown on SIGTERM / SIGINT
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	log.Info("shutdown signal received")

	grpcSrv.GracefulStop()
	rootCancel()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutCancel()
	metricsSrv.Shutdown(shutCtx)

	log.Info("server stopped cleanly")
}
