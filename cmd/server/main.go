package main

import (
	"log"
	"net"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/sevkio/livetrack-grpc/proto/tracker"
	"github.com/sevkio/livetrack-grpc/server"
	"github.com/sevkio/livetrack-grpc/store"
)

func main() {
	addr := envOr("GRPC_ADDR", ":50051")

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	s := store.New()
	grpcServer := grpc.NewServer()
	pb.RegisterTrackerServiceServer(grpcServer, server.New(s))
	reflection.Register(grpcServer) // enables grpcurl / Postman exploration

	log.Printf("gRPC server listening on %s", addr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
