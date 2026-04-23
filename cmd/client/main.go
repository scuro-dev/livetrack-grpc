package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/sevkio/livetrack-grpc/client"
)

func main() {
	addr := flag.String("addr", envOr("GRPC_ADDR", "localhost:50051"), "gRPC server address")
	mode := flag.String("mode", "demo", "mode: demo | simulate | watch | watch-all | list | get")
	id := flag.String("id", "courier-1", "courier ID")
	steps := flag.Int("steps", 15, "number of location updates to send (simulate mode)")
	flag.Parse()

	c, err := client.New(*addr)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer c.Close()

	switch *mode {
	case "demo":
		runDemo(c, *addr)

	case "simulate":
		fmt.Printf("Simulating %d steps for %s\n", *steps, *id)
		c.SimulateCourier(*id, *steps)

	case "watch":
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		c.WatchCourier(ctx, *id)

	case "watch-all":
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		ids := []string{}
		if flag.NArg() > 0 {
			ids = strings.Split(flag.Arg(0), ",")
		}
		c.WatchAll(ctx, ids...)

	case "list":
		c.ListCouriers()

	case "get":
		c.GetLocation(*id)

	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", *mode)
		os.Exit(1)
	}
}

// runDemo exercises all four gRPC patterns in sequence.
func runDemo(c *client.Client, _ string) {
	fmt.Println("=== livetrack-grpc demo ===")
	fmt.Println()

	// ── Pattern 1: Unary ───────────────────────────────────────────────────
	fmt.Println("── Pattern 1 & 2: Unary RPCs ──")
	c.ListCouriers() // likely empty on first run

	// ── Pattern 2: Client-streaming ───────────────────────────────────────
	fmt.Println()
	fmt.Println("── Pattern 3: Client-streaming (simulate 3 couriers) ──")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start a WatchAll listener before couriers start streaming.
	fmt.Println()
	fmt.Println("── Pattern 5: Bidirectional-streaming (WatchAll) ──")
	go c.WatchAll(ctx)

	time.Sleep(200 * time.Millisecond)

	couriers := []string{"courier-A", "courier-B", "courier-C"}
	for _, id := range couriers {
		id := id
		go func() { c.SimulateCourier(id, 8) }()
	}

	// Let the streams run for a bit.
	time.Sleep(3 * time.Second)

	// ── Pattern 3: Server-streaming ───────────────────────────────────────
	fmt.Println()
	fmt.Println("── Pattern 4: Server-streaming (WatchCourier) ──")
	wCtx, wCancel := context.WithTimeout(ctx, 3*time.Second)
	defer wCancel()
	go c.WatchCourier(wCtx, "courier-A")

	// Trigger more courier movement so WatchCourier receives events.
	time.Sleep(200 * time.Millisecond)
	go c.SimulateCourier("courier-A", 5)

	time.Sleep(3 * time.Second)

	// ── Final unary snapshot ───────────────────────────────────────────────
	fmt.Println()
	fmt.Println("── Final unary snapshot ──")
	c.ListCouriers()
	for _, id := range couriers {
		c.GetLocation(id)
	}

	fmt.Println()
	fmt.Println("=== demo complete ===")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
