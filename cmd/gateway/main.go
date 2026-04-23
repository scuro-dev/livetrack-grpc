package main

import (
	"log"
	"os"

	"github.com/sevkio/livetrack-grpc/gateway"
)

func main() {
	grpcAddr := envOr("GRPC_ADDR", "localhost:50051")
	httpAddr := envOr("HTTP_ADDR", ":8080")

	gw, err := gateway.New(grpcAddr)
	if err != nil {
		log.Fatalf("create gateway: %v", err)
	}
	defer gw.Shutdown()

	log.Printf("HTTP gateway listening on %s  →  gRPC %s", httpAddr, grpcAddr)
	if err := gw.Listen(httpAddr); err != nil {
		log.Fatalf("listen: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
