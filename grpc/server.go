package grpcserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shali/dtq/broker"
	pb "github.com/shali/dtq/grpc/proto"
)

// Server implements the TaskQueue gRPC service.
type Server struct {
	pb.UnimplementedTaskQueueServer
	broker broker.Broker
	log    *zap.Logger
}

func NewServer(b broker.Broker, log *zap.Logger) *Server {
	return &Server{broker: b, log: log}
}

func (s *Server) Submit(ctx context.Context, req *SubmitRequest) (*pb.SubmitResponse, error) {
	if len(req.Payload) == 0 {
		return nil, status.Error(codes.InvalidArgument, "payload must not be empty")
	}

	id, err := newID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate id: %v", err)
	}

	q := req.Queue
	if q == "" {
		q = "default"
	}
	prio := int(req.Priority)
	if prio == 0 {
		prio = broker.PriorityNormal
	}
	maxAtt := int(req.MaxAttempts)
	if maxAtt == 0 {
		maxAtt = 3
	}

	job := &broker.Job{
		ID:      id,
		Queue:   q,
		Payload: req.Payload,
	}
	opts := broker.EnqueueOptions{
		Priority:    prio,
		MaxAttempts: maxAtt,
		Delay:       time.Duration(req.DelayMs) * time.Millisecond,
	}

	if err := s.broker.Enqueue(ctx, job, opts); err == broker.ErrQueueFull {
		return nil, status.Error(codes.ResourceExhausted, "queue full")
	} else if err != nil {
		s.log.Error("enqueue failed", zap.Error(err))
		return nil, status.Errorf(codes.Unavailable, "enqueue: %v", err)
	}

	return &pb.SubmitResponse{JobId: id}, nil
}

func (s *Server) GetJobStatus(ctx context.Context, req *pb.GetJobStatusRequest) (*pb.GetJobStatusResponse, error) {
	if req.JobId == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id required")
	}
	job, err := s.broker.GetJob(ctx, req.JobId)
	if err == broker.ErrNotFound {
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.JobId)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get job: %v", err)
	}
	return &pb.GetJobStatusResponse{
		JobId:    job.ID,
		State:    job.State,
		Attempts: int32(job.Attempts),
		LastErr:  job.LastErr,
	}, nil
}

func (s *Server) Cancel(ctx context.Context, req *pb.CancelRequest) (*pb.CancelResponse, error) {
	if req.JobId == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id required")
	}
	if err := s.broker.Cancel(ctx, req.JobId); err != nil {
		return nil, status.Errorf(codes.Internal, "cancel: %v", err)
	}
	return &pb.CancelResponse{Cancelled: true}, nil
}

// SubmitRequest is a local alias so the compiler sees the right type.
type SubmitRequest = pb.SubmitRequest

func newID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
