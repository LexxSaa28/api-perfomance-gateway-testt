package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"runtime"
	"sync"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "backend-grpc/proto"
)

type HelloServer struct {
	pb.UnimplementedHelloServiceServer
	mutex              sync.RWMutex
	activeConnections  int64
	statsdClient       *statsd.Client
}

func NewHelloServer() *HelloServer {
	// StatsD di localhost:8125 (dari docker compose monitoring)
	stats, err := statsd.New("localhost:8125")
	if err != nil {
		log.Printf("Warning: failed to create StatsD client: %v", err)
		stats = nil
	}
	return &HelloServer{statsdClient: stats}
}

func (s *HelloServer) SayHello(ctx context.Context, req *pb.HelloRequest) (*pb.HelloResponse, error) {
	start := time.Now()

	// increment active connections
	s.mutex.Lock()
	s.activeConnections++
	current := s.activeConnections
	s.mutex.Unlock()

	// kerja ringan
	time.Sleep(1 * time.Millisecond)

	resp := &pb.HelloResponse{
		Message:   fmt.Sprintf("Hello, %s! (gRPC)", req.Name),
		Timestamp: time.Now().Format(time.RFC3339),
	}

	// decrement
	s.mutex.Lock()
	s.activeConnections--
	after := s.activeConnections
	s.mutex.Unlock()

	// metrics
	if s.statsdClient != nil {
		lat := time.Since(start)
		_ = s.statsdClient.Timing("grpc.request.latency", lat, []string{"method:SayHello"}, 1)
		_ = s.statsdClient.Incr("grpc.request.count", []string{"method:SayHello", "status:success"}, 1)
		_ = s.statsdClient.Gauge("grpc.connections.active", float64(after), []string{}, 1)
		_ = s.statsdClient.Gauge("grpc.connections.active_before", float64(current), []string{}, 1)
	}

	return resp, nil
}

func (s *HelloServer) SayHelloStream(req *pb.HelloRequest, stream pb.HelloService_SayHelloStreamServer) error {
	for i := 0; i < 5; i++ {
		resp := &pb.HelloResponse{
			Message:   fmt.Sprintf("Hello %s! Stream message %d (gRPC)", req.Name, i+1),
			Timestamp: time.Now().Format(time.RFC3339),
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}

func main() {
	runtime.GOMAXPROCS(runtime.NumCPU())

	lis, err := net.Listen("tcp", ":9002")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	opts := []grpc.ServerOption{
		grpc.MaxConcurrentStreams(1000),
		grpc.MaxRecvMsgSize(4 * 1024 * 1024),
		grpc.MaxSendMsgSize(4 * 1024 * 1024),
		// NOTE: jangan pakai grpc.NumStreamWorkers di versi ini biar aman compile.
	}
	s := grpc.NewServer(opts...)

	pb.RegisterHelloServiceServer(s, NewHelloServer())
	reflection.Register(s)

	log.Printf("gRPC server starting on :9002 (CPU=%d)", runtime.NumCPU())
	if err := s.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
