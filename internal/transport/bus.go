package transport

import (
	"context"
	"errors"
	"sync/atomic"
)

const (
	// PlaneExpress carries control frames (OPEN/FIN/RST/WIN/PING/NACK) and interactive
	// low-latency traffic (DNS, TLS handshakes, HTTP headers, Telegram, pings) on its
	// own dedicated HTTP/2 sockets and 64-slot ring — ZERO Head-of-Line blocking from Bulk!
	PlaneExpress uint8 = 0

	// PlaneBulk carries high-throughput stream traffic (YouTube video, file downloads,
	// Speedtest, uploads) across multiple parallel HTTP/2 TCP sockets and a 256-slot ring!
	PlaneBulk uint8 = 1
)

// ErrPeerSessionChanged is returned by FetchPlane when it observes a newer peer session
// version on a ring slot, letting Mux re-sync immediately in <50ms instead of waiting
// for the periodic beacon timer.
var ErrPeerSessionChanged = errors.New("transport: peer session changed")

// BlobBus is the high-level transport abstraction used by mux.Mux.
// Implemented by GitBlobBus (SSH / Smart HTTP/2 / Local Git), PackagesBlobBus,
// and RegistryBlobBus (which also implements DualPlaneBus).
type BlobBus interface {
	Name() string
	// IsGit reports whether the underlying server uses Git commits/hooks
	// (used by mux to tune demand-scaled concurrency & polling defaults).
	IsGit() bool
	// Send delivers one raw batch blob on txLaneID (0..N-1) with monotonic batchSeq.
	// If orphanHint is true on a Git bus, the bus attempts an ACK-gated orphan reset.
	Send(ctx context.Context, laneID uint8, batchSeq uint64, blob []byte, alreadyPacked bool, orphanHint bool) (didOrphan bool, err error)
	// Poll checks for newly arrived peer blobs and returns them in chronological order.
	// Returns (nil, nil) when no new data is available yet.
	Poll(ctx context.Context) ([][]byte, error)
	// Close releases all network connections and performs graceful cleanup.
	Close() error
}

// DualPlaneBus is the V2 high-reliability, high-throughput transport interface.
// It separates Express and Bulk into independent rings & independent HTTP/2 TCP sockets,
// enables 6x parallel pipelined Bulk RX prefetching, and exposes ring sizes so Mux
// guarantees 0% packet loss via sliding-window backpressure + Fast NACK retransmission!
type DualPlaneBus interface {
	BlobBus
	// RingSize returns the rolling ring capacity for plane (PlaneExpress or PlaneBulk).
	RingSize(plane uint8) uint64
	// SendPlane writes blob to the exact (plane, seq) ring slot. Safe & idempotent on retransmit.
	SendPlane(ctx context.Context, plane uint8, seq uint64, blob []byte) error
	// FetchPlane attempts to read the exact (plane, seq) batch from the current peer session.
	// Returns (data, true, nil) when found, (nil, false, nil) when not yet present,
	// or (nil, false, ErrPeerSessionChanged) if a newer peer session was observed.
	FetchPlane(ctx context.Context, plane uint8, seq uint64, hedged bool) ([]byte, bool, error)
	// RefreshPeer checks the peer session beacon (using If-None-Match 304).
	// When a newer peer session is detected, returns changed=true, whether local TX
	// sequence numbers should reset to 1 (session rotation), and the RX start seqs.
	RefreshPeer(ctx context.Context, initial bool) (changed bool, resetLocalTX bool, startExpress uint64, startBulk uint64, err error)
	// InitialSeqs returns the startup (startExpress, startBulk) discovered during bus init.
	InitialSeqs() (startExpress uint64, startBulk uint64)
	// PeerReady reports whether a peer session beacon has been discovered.
	PeerReady() bool
}

// BusCounters holds optional extra telemetry exported by transports.
type BusCounters struct {
	RateLimits atomic.Uint64
}
