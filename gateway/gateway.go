package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/sevkio/livetrack-grpc/proto/tracker"
)

// Gateway wraps a Fiber app and a gRPC client, bridging HTTP ↔ gRPC.
type Gateway struct {
	app    *fiber.App
	client pb.TrackerServiceClient
	conn   *grpc.ClientConn
}

func New(grpcAddr string) (*Gateway, error) {
	conn, err := grpc.NewClient(
		grpcAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial gRPC server: %w", err)
	}

	g := &Gateway{
		app:    fiber.New(fiber.Config{ReadTimeout: 30 * time.Second}),
		client: pb.NewTrackerServiceClient(conn),
		conn:   conn,
	}
	g.routes()
	return g, nil
}

func (g *Gateway) Listen(addr string) error { return g.app.Listen(addr) }

func (g *Gateway) Shutdown() {
	_ = g.app.Shutdown()
	_ = g.conn.Close()
}

// ── Routing ────────────────────────────────────────────────────────────────

func (g *Gateway) routes() {
	g.app.Use(logger.New())
	g.app.Use(cors.New())

	g.app.Get("/couriers", g.listCouriers)                // Unary
	g.app.Get("/couriers/:id/location", g.getLocation)    // Unary
	g.app.Get("/couriers/:id/watch", g.watchCourier)      // Server-streaming → SSE
	g.app.Get("/couriers/watch-all", g.watchAll)          // Bidi-streaming  → SSE
	g.app.Post("/couriers/:id/simulate", g.simulate)      // Client-streaming
}

// ── Handlers ───────────────────────────────────────────────────────────────

// GET /couriers  — Unary RPC
func (g *Gateway) listCouriers(c *fiber.Ctx) error {
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Second)
	defer cancel()

	resp, err := g.client.ListCouriers(ctx, &pb.ListCouriersRequest{})
	if err != nil {
		return fiber.NewError(fiber.StatusBadGateway, err.Error())
	}
	return c.JSON(resp.Couriers)
}

// GET /couriers/:id/location  — Unary RPC
func (g *Gateway) getLocation(c *fiber.Ctx) error {
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Second)
	defer cancel()

	loc, err := g.client.GetCourierLocation(ctx, &pb.GetLocationRequest{
		CourierId: c.Params("id"),
	})
	if err != nil {
		return fiber.NewError(fiber.StatusNotFound, err.Error())
	}
	return c.JSON(loc)
}

// GET /couriers/:id/watch  — Server-streaming RPC → SSE
func (g *Gateway) watchCourier(c *fiber.Ctx) error {
	courierID := c.Params("id")

	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache")
	c.Set("Connection", "keep-alive")
	c.Set("Transfer-Encoding", "chunked")

	stream, err := g.client.WatchCourier(c.Context(), &pb.WatchCourierRequest{
		CourierId: courierID,
	})
	if err != nil {
		return fiber.NewError(fiber.StatusBadGateway, err.Error())
	}

	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
		for {
			loc, err := stream.Recv()
			if err != nil {
				return
			}
			data, _ := json.Marshal(loc)
			fmt.Fprintf(w, "data: %s\n\n", data)
			_ = w.Flush()
		}
	})
	return nil
}

// GET /couriers/watch-all  — Bidi-streaming RPC → SSE
func (g *Gateway) watchAll(c *fiber.Ctx) error {
	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache")
	c.Set("Connection", "keep-alive")
	c.Set("Transfer-Encoding", "chunked")

	stream, err := g.client.WatchAll(c.Context())
	if err != nil {
		return fiber.NewError(fiber.StatusBadGateway, err.Error())
	}

	// Send a subscribe-all command (empty courier_ids = all couriers).
	if err := stream.Send(&pb.WatchCommand{Command: pb.WatchCommand_SUBSCRIBE}); err != nil {
		return fiber.NewError(fiber.StatusBadGateway, err.Error())
	}

	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
		for {
			loc, err := stream.Recv()
			if err != nil {
				return
			}
			data, _ := json.Marshal(loc)
			fmt.Fprintf(w, "data: %s\n\n", data)
			_ = w.Flush()
		}
	})
	return nil
}

// POST /couriers/:id/simulate  — Client-streaming RPC
//
// Body (JSON, all optional):
//
//	{ "steps": 20, "start_lat": 41.01, "start_lng": 28.97, "interval_ms": 500 }
func (g *Gateway) simulate(c *fiber.Ctx) error {
	courierID := c.Params("id")

	var opts struct {
		Steps      int     `json:"steps"`
		StartLat   float64 `json:"start_lat"`
		StartLng   float64 `json:"start_lng"`
		IntervalMs int     `json:"interval_ms"`
	}
	opts.Steps = 20
	opts.StartLat = 41.0082 // Istanbul default
	opts.StartLng = 28.9784
	opts.IntervalMs = 300

	if err := c.BodyParser(&opts); err != nil && len(c.Body()) > 0 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid JSON body")
	}

	stream, err := g.client.UpdateLocation(context.Background())
	if err != nil {
		return fiber.NewError(fiber.StatusBadGateway, err.Error())
	}

	lat, lng := opts.StartLat, opts.StartLng
	interval := time.Duration(opts.IntervalMs) * time.Millisecond

	for i := 0; i < opts.Steps; i++ {
		// Random walk: ±0.001° ≈ ~100 m
		lat += (rand.Float64()*2 - 1) * 0.001
		lng += (rand.Float64()*2 - 1) * 0.001
		speed := float32(20 + rand.Intn(60)) // 20–80 km/h

		if err := stream.Send(&pb.LocationUpdate{
			CourierId: courierID,
			Latitude:  math.Round(lat*1e6) / 1e6,
			Longitude: math.Round(lng*1e6) / 1e6,
			Speed:     speed,
			Status:    pb.CourierStatus_ACTIVE,
		}); err != nil {
			log.Printf("simulate send error: %v", err)
			break
		}
		time.Sleep(interval)
	}

	resp, err := stream.CloseAndRecv()
	if err != nil && err != io.EOF {
		return fiber.NewError(fiber.StatusBadGateway, err.Error())
	}

	return c.JSON(fiber.Map{
		"courier_id":       courierID,
		"steps_sent":       resp.GetUpdatesReceived(),
		"success":          resp.GetSuccess(),
		"server_message":   resp.GetMessage(),
	})
}
