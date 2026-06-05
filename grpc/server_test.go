package grpcserver_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/shali/dtq/broker"
	grpcserver "github.com/shali/dtq/grpc"
	pb "github.com/shali/dtq/grpc/proto"
	"github.com/shali/dtq/internal/clock"
)

func newTestServer(t *testing.T) (pb.TaskQueueClient, broker.Broker) {
	t.Helper()
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 100,
		VisTimeout: 30 * time.Second, BaseBack: 10 * time.Millisecond,
	})

	srv := grpc.NewServer()
	pb.RegisterTaskQueueServer(srv, grpcserver.NewServer(b, zap.NewNop()))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	t.Cleanup(srv.GracefulStop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	return pb.NewTaskQueueClient(conn), b
}

func TestSubmit_Happy(t *testing.T) {
	client, _ := newTestServer(t)
	resp, err := client.Submit(context.Background(), &pb.SubmitRequest{
		Payload: []byte("hello"),
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if resp.JobId == "" {
		t.Fatal("expected non-empty job_id")
	}
}

func TestSubmit_EmptyPayload(t *testing.T) {
	client, _ := newTestServer(t)
	_, err := client.Submit(context.Background(), &pb.SubmitRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want InvalidArgument, got %v", err)
	}
}

func TestSubmit_QueueFull(t *testing.T) {
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 1,
		VisTimeout: 30 * time.Second, BaseBack: 10 * time.Millisecond,
	})
	srv := grpc.NewServer()
	pb.RegisterTaskQueueServer(srv, grpcserver.NewServer(b, zap.NewNop()))
	lis, _ := net.Listen("tcp", "127.0.0.1:0")
	go srv.Serve(lis)
	t.Cleanup(srv.GracefulStop)
	conn, _ := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(func() { conn.Close() })
	client := pb.NewTaskQueueClient(conn)

	client.Submit(context.Background(), &pb.SubmitRequest{Payload: []byte("first")})
	_, err := client.Submit(context.Background(), &pb.SubmitRequest{Payload: []byte("overflow")})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("want ResourceExhausted, got %v", err)
	}
}

func TestGetJobStatus(t *testing.T) {
	client, b := newTestServer(t)
	ctx := context.Background()
	resp, _ := client.Submit(ctx, &pb.SubmitRequest{Payload: []byte("x"), Priority: 5})

	st, err := client.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: resp.JobId})
	if err != nil {
		t.Fatal(err)
	}
	if st.State != "ready" {
		t.Fatalf("want state=ready, got %s", st.State)
	}
	_ = b
}

func TestGetJobStatus_NotFound(t *testing.T) {
	client, _ := newTestServer(t)
	_, err := client.GetJobStatus(context.Background(), &pb.GetJobStatusRequest{JobId: "ghost"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
}

func TestCancel(t *testing.T) {
	client, _ := newTestServer(t)
	ctx := context.Background()
	resp, _ := client.Submit(ctx, &pb.SubmitRequest{Payload: []byte("x")})
	cr, err := client.Cancel(ctx, &pb.CancelRequest{JobId: resp.JobId})
	if err != nil {
		t.Fatal(err)
	}
	if !cr.Cancelled {
		t.Fatal("expected cancelled=true")
	}
}
