package server

import (
	"context"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/sevkio/livetrack-grpc/proto/tracker"
	"github.com/sevkio/livetrack-grpc/store"
)

// Server implements TrackerServiceServer and showcases all four gRPC patterns.
type Server struct {
	pb.UnimplementedTrackerServiceServer
	store *store.Store
}

func New(s *store.Store) *Server {
	return &Server{store: s}
}

// ── 1. Unary ───────────────────────────────────────────────────────────────

func (s *Server) GetCourierLocation(
	_ context.Context, req *pb.GetLocationRequest,
) (*pb.CourierLocation, error) {
	loc, ok := s.store.GetLocation(req.CourierId)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "courier %q not found", req.CourierId)
	}
	return loc, nil
}

func (s *Server) ListCouriers(
	_ context.Context, _ *pb.ListCouriersRequest,
) (*pb.ListCouriersResponse, error) {
	return &pb.ListCouriersResponse{Couriers: s.store.ListActive()}, nil
}

// ── 2. Client-streaming ────────────────────────────────────────────────────

func (s *Server) UpdateLocation(stream pb.TrackerService_UpdateLocationServer) error {
	var count int32
	var lastID string

	for {
		update, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&pb.UpdateLocationResponse{
				Success:         true,
				Message:         fmt.Sprintf("stored %d updates for courier %q", count, lastID),
				UpdatesReceived: count,
			})
		}
		if err != nil {
			return status.Errorf(codes.Internal, "recv error: %v", err)
		}

		loc := &pb.CourierLocation{
			CourierId: update.CourierId,
			Latitude:  update.Latitude,
			Longitude: update.Longitude,
			Timestamp: time.Now().UnixMilli(),
			Speed:     update.Speed,
			Status:    update.Status,
		}
		s.store.UpdateLocation(loc)
		count++
		lastID = update.CourierId
	}
}

// ── 3. Server-streaming ────────────────────────────────────────────────────

func (s *Server) WatchCourier(
	req *pb.WatchCourierRequest,
	stream pb.TrackerService_WatchCourierServer,
) error {
	// Immediately emit the current position if one exists.
	if loc, ok := s.store.GetLocation(req.CourierId); ok {
		if err := stream.Send(loc); err != nil {
			return err
		}
	}

	ch, unsub := s.store.Subscribe(req.CourierId)
	defer unsub()

	for {
		select {
		case loc, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(loc); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

// ── 4. Bidirectional-streaming ─────────────────────────────────────────────

func (s *Server) WatchAll(stream pb.TrackerService_WatchAllServer) error {
	ch, unsub := s.store.SubscribeAll()
	defer unsub()

	// Send current snapshot so the client starts with real data.
	for _, loc := range s.store.ListActive() {
		if err := stream.Send(loc); err != nil {
			return err
		}
	}

	// Goroutine to receive WatchCommands from the client.
	cmdCh := make(chan *pb.WatchCommand, 8)
	recvErr := make(chan error, 1)
	go func() {
		for {
			cmd, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			cmdCh <- cmd
		}
	}()

	// filter: when non-empty, only courier IDs in this set are forwarded.
	filter := make(map[string]struct{})

	for {
		select {
		case cmd := <-cmdCh:
			switch cmd.Command {
			case pb.WatchCommand_SUBSCRIBE:
				for _, id := range cmd.CourierIds {
					filter[id] = struct{}{}
				}
			case pb.WatchCommand_UNSUBSCRIBE:
				for _, id := range cmd.CourierIds {
					delete(filter, id)
				}
			}

		case loc, ok := <-ch:
			if !ok {
				return nil
			}
			if len(filter) > 0 {
				if _, want := filter[loc.CourierId]; !want {
					continue
				}
			}
			if err := stream.Send(loc); err != nil {
				return err
			}

		case err := <-recvErr:
			if err == io.EOF {
				return nil
			}
			return status.Errorf(codes.Internal, "recv error: %v", err)

		case <-stream.Context().Done():
			return nil
		}
	}
}
