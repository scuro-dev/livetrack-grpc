package store

import (
	"sync"

	pb "github.com/sevkio/livetrack-grpc/proto/tracker"
)

const chanBuf = 64

// Store is a thread-safe in-memory registry of courier locations and
// subscriber channels for real-time fan-out.
type Store struct {
	mu        sync.RWMutex
	locations map[string]*pb.CourierLocation

	subMu   sync.Mutex
	subs    map[string]map[uint64]chan *pb.CourierLocation // per-courier
	allSubs map[uint64]chan *pb.CourierLocation            // watch-all

	nextID uint64
}

func New() *Store {
	return &Store{
		locations: make(map[string]*pb.CourierLocation),
		subs:      make(map[string]map[uint64]chan *pb.CourierLocation),
		allSubs:   make(map[uint64]chan *pb.CourierLocation),
	}
}

// UpdateLocation stores the latest position and fans out to subscribers.
func (s *Store) UpdateLocation(loc *pb.CourierLocation) {
	s.mu.Lock()
	s.locations[loc.CourierId] = loc
	s.mu.Unlock()

	s.fanOut(loc)
}

// GetLocation returns the last known location of a courier.
func (s *Store) GetLocation(courierID string) (*pb.CourierLocation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	loc, ok := s.locations[courierID]
	return loc, ok
}

// ListActive returns all couriers that are not OFFLINE.
func (s *Store) ListActive() []*pb.CourierLocation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*pb.CourierLocation, 0, len(s.locations))
	for _, loc := range s.locations {
		if loc.Status != pb.CourierStatus_OFFLINE {
			out = append(out, loc)
		}
	}
	return out
}

// Subscribe returns a channel that receives every location update for
// the given courier. The returned cancel func must be called when done.
func (s *Store) Subscribe(courierID string) (<-chan *pb.CourierLocation, func()) {
	ch := make(chan *pb.CourierLocation, chanBuf)

	s.subMu.Lock()
	id := s.nextID
	s.nextID++
	if s.subs[courierID] == nil {
		s.subs[courierID] = make(map[uint64]chan *pb.CourierLocation)
	}
	s.subs[courierID][id] = ch
	s.subMu.Unlock()

	cancel := func() {
		s.subMu.Lock()
		delete(s.subs[courierID], id)
		s.subMu.Unlock()
		close(ch)
	}
	return ch, cancel
}

// SubscribeAll returns a channel that receives every location update for
// every courier. The returned cancel func must be called when done.
func (s *Store) SubscribeAll() (<-chan *pb.CourierLocation, func()) {
	ch := make(chan *pb.CourierLocation, chanBuf)

	s.subMu.Lock()
	id := s.nextID
	s.nextID++
	s.allSubs[id] = ch
	s.subMu.Unlock()

	cancel := func() {
		s.subMu.Lock()
		delete(s.allSubs, id)
		s.subMu.Unlock()
		close(ch)
	}
	return ch, cancel
}

// fanOut delivers loc to all relevant subscriber channels without blocking.
func (s *Store) fanOut(loc *pb.CourierLocation) {
	s.subMu.Lock()
	defer s.subMu.Unlock()

	send := func(ch chan *pb.CourierLocation) {
		select {
		case ch <- loc:
		default: // drop if subscriber is too slow
		}
	}

	for _, ch := range s.subs[loc.CourierId] {
		send(ch)
	}
	for _, ch := range s.allSubs {
		send(ch)
	}
}
