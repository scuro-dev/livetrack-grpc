// Package client provides a CLI simulation tool that exercises all four gRPC
// communication patterns against the TrackerService.
package client

import (
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/sevkio/livetrack-grpc/proto/tracker"
)

type Client struct {
	conn   *grpc.ClientConn
	svc    pb.TrackerServiceClient
}

func New(addr string) (*Client, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	return &Client{conn: conn, svc: pb.NewTrackerServiceClient(conn)}, nil
}

func (c *Client) Close() { _ = c.conn.Close() }

// ── Pattern 1 & 2: Unary ──────────────────────────────────────────────────

func (c *Client) GetLocation(courierID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	loc, err := c.svc.GetCourierLocation(ctx, &pb.GetLocationRequest{CourierId: courierID})
	if err != nil {
		log.Printf("[unary] GetLocation error: %v", err)
		return
	}
	printLocation("[unary] GetLocation", loc)
}

func (c *Client) ListCouriers() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := c.svc.ListCouriers(ctx, &pb.ListCouriersRequest{})
	if err != nil {
		log.Printf("[unary] ListCouriers error: %v", err)
		return
	}
	fmt.Printf("[unary] ListCouriers → %d active courier(s)\n", len(resp.Couriers))
	for _, loc := range resp.Couriers {
		printLocation("  ", loc)
	}
}

// ── Pattern 3: Client-streaming ───────────────────────────────────────────

// SimulateCourier opens a client-streaming RPC and sends `steps` location
// updates, simulating a courier moving through Istanbul.
func (c *Client) SimulateCourier(courierID string, steps int) {
	stream, err := c.svc.UpdateLocation(context.Background())
	if err != nil {
		log.Printf("[client-stream] UpdateLocation error: %v", err)
		return
	}

	lat, lng := 41.0082, 28.9784
	for i := 0; i < steps; i++ {
		lat += (rand.Float64()*2 - 1) * 0.001
		lng += (rand.Float64()*2 - 1) * 0.001

		update := &pb.LocationUpdate{
			CourierId: courierID,
			Latitude:  math.Round(lat*1e6) / 1e6,
			Longitude: math.Round(lng*1e6) / 1e6,
			Speed:     float32(20 + rand.Intn(60)),
			Status:    pb.CourierStatus_ACTIVE,
		}
		if err := stream.Send(update); err != nil {
			log.Printf("[client-stream] send error: %v", err)
			break
		}
		fmt.Printf("[client-stream] sent step %d for %s  lat=%.6f lng=%.6f\n",
			i+1, courierID, update.Latitude, update.Longitude)
		time.Sleep(200 * time.Millisecond)
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		log.Printf("[client-stream] CloseAndRecv error: %v", err)
		return
	}
	fmt.Printf("[client-stream] server ack: %s (received %d)\n",
		resp.Message, resp.UpdatesReceived)
}

// ── Pattern 4: Server-streaming ───────────────────────────────────────────

// WatchCourier subscribes to live location events for one courier and prints
// them until ctx is cancelled.
func (c *Client) WatchCourier(ctx context.Context, courierID string) {
	stream, err := c.svc.WatchCourier(ctx, &pb.WatchCourierRequest{CourierId: courierID})
	if err != nil {
		log.Printf("[server-stream] WatchCourier error: %v", err)
		return
	}
	fmt.Printf("[server-stream] watching courier %s …\n", courierID)
	for {
		loc, err := stream.Recv()
		if err == io.EOF || ctx.Err() != nil {
			fmt.Println("[server-stream] stream closed")
			return
		}
		if err != nil {
			log.Printf("[server-stream] recv error: %v", err)
			return
		}
		printLocation("[server-stream]", loc)
	}
}

// ── Pattern 5: Bidirectional-streaming ────────────────────────────────────

// WatchAll opens the WatchAll bidirectional stream. It subscribes to the
// given couriers (empty = all), prints events for 5 s, then unsubscribes and
// closes.
func (c *Client) WatchAll(ctx context.Context, courierIDs ...string) {
	stream, err := c.svc.WatchAll(ctx)
	if err != nil {
		log.Printf("[bidi-stream] WatchAll error: %v", err)
		return
	}

	// Send subscribe command.
	if err := stream.Send(&pb.WatchCommand{
		Command:    pb.WatchCommand_SUBSCRIBE,
		CourierIds: courierIDs,
	}); err != nil {
		log.Printf("[bidi-stream] send subscribe error: %v", err)
		return
	}
	fmt.Printf("[bidi-stream] subscribed (filter=%v)\n", courierIDs)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			loc, err := stream.Recv()
			if err == io.EOF || ctx.Err() != nil {
				fmt.Println("[bidi-stream] stream closed")
				return
			}
			if err != nil {
				log.Printf("[bidi-stream] recv error: %v", err)
				return
			}
			printLocation("[bidi-stream]", loc)
		}
	}()

	// After 5 s, unsubscribe and close.
	select {
	case <-time.After(5 * time.Second):
	case <-ctx.Done():
	}

	_ = stream.Send(&pb.WatchCommand{
		Command:    pb.WatchCommand_UNSUBSCRIBE,
		CourierIds: courierIDs,
	})
	_ = stream.CloseSend()
	wg.Wait()
}

// ── Helper ─────────────────────────────────────────────────────────────────

func printLocation(prefix string, loc *pb.CourierLocation) {
	ts := time.UnixMilli(loc.Timestamp).Format("15:04:05.000")
	fmt.Printf("%s  courier=%-12s  lat=%.6f  lng=%.6f  speed=%.1f km/h  status=%s  ts=%s\n",
		prefix, loc.CourierId, loc.Latitude, loc.Longitude, loc.Speed,
		loc.Status.String(), ts)
}
