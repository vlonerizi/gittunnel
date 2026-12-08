package mux

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/transport"
)

// Config tunes the high-speed Git / GitLab Packages multiplexer.
type Config struct {
	Server           bool
	BranchPrefix     string
	TxLanes          int
	BatchSize        int
	MaxPayload       int
	StreamWindow     int64
	FlushDelay       time.Duration
	PollActive       time.Duration
	PollIdle         time.Duration
	OrphanResetEvery int
	Author           string
	DialTimeout      time.Duration
	IPv4Only         bool
	DialFunc         func(ctx context.Context, target string) (net.Conn, error)
}

func (c *Config) withDefaults(isGit bool) Config {
	cfg := *c
	if cfg.BranchPrefix == "" {
		cfg.BranchPrefix = "gt"
	}
	if cfg.TxLanes <= 0 {
		if isGit {
			// Git servers (GitLab/Gitaly) run pre/post-receive hooks on every push:
			// 2 lanes on server (Express + Burst) and 2 on client minimize repo lock contention.
			cfg.TxLanes = 2
		} else {
			// Generic Packages have zero Git lock contention: 4 on server, 2 on client.
			if cfg.Server {
				cfg.TxLanes = 4
			} else {
				cfg.TxLanes = 2
			}
		}
	}
	if cfg.BatchSize <= 0 {
		if isGit {
			if cfg.Server {
				cfg.BatchSize = 1024 * 1024
			} else {
				cfg.BatchSize = 512 * 1024
			}
		} else {
			// Smaller 512 KiB batches on Generic Packages keep loaded ping low while
			// 4 parallel lanes still sustain 30+ Mbps download!
			if cfg.Server {
				cfg.BatchSize = 512 * 1024
			} else {
				cfg.BatchSize = 384 * 1024
			}
		}
	}
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = 256 * 1024 // 256 KiB per frame
	}
	if cfg.StreamWindow <= 0 {
		if isGit {
			cfg.StreamWindow = 4 * 1024 * 1024 // 4 MiB per-stream BDP window
		} else {
			// 2 MiB per-stream window (>2x BDP at 40 Mbps @ 350ms RTT) combined with the
			// 4 MiB global bulk cap eliminates 40-stream Speedtest bufferbloat completely!
			cfg.StreamWindow = 2 * 1024 * 1024
		}
	}
	if cfg.FlushDelay <= 0 {
		if isGit {
			cfg.FlushDelay = 18 * time.Millisecond // bundle OPEN+ClientHello & reduce tiny Git commits
		} else {
			cfg.FlushDelay = 5 * time.Millisecond // ultra-snappy on 1-RTT Generic Packages
		}
	}
	if cfg.PollActive <= 0 {
		if isGit {
			cfg.PollActive = 100 * time.Millisecond // avoids 429 rate-limit storms on hub.mos.ru
		} else {
			cfg.PollActive = 20 * time.Millisecond // fast 1-RTT speculative GET
		}
	}
	if cfg.PollIdle <= 0 {
		if isGit {
			cfg.PollIdle = 1200 * time.Millisecond
		} else {
			// Keep packages responsive (250ms max idle wait instead of 1200ms!) so first-click/ping never stalls!
			cfg.PollIdle = 250 * time.Millisecond
		}
	}
	if cfg.PollIdle < cfg.PollActive {
		cfg.PollIdle = cfg.PollActive
	}
	if cfg.OrphanResetEvery < 0 {
		cfg.OrphanResetEvery = 0
	}
	if cfg.Author == "" {
		cfg.Author = "gittunnel <gittunnel@example.com>"
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	if cfg.DialFunc == nil {
		network := "tcp"
		if cfg.IPv4Only {
			network = "tcp4"
		}
		d := &net.Dialer{
			Timeout:       cfg.DialTimeout,
			KeepAlive:     30 * time.Second,
			FallbackDelay: 100 * time.Millisecond,
		}
		cfg.DialFunc = func(ctx context.Context, target string) (net.Conn, error) {
			conn, err := d.DialContext(ctx, network, target)
			if err != nil {
				return nil, err
			}
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			return conn, nil
		}
	}
	return cfg
}

// Stats holds live runtime throughput and latency diagnostics.
type Stats struct {
	TxBytes       uint64
	RxBytes       uint64
	TxBatches     uint64
	RxBatches     uint64
	ActiveStreams int
	LastPushMs    int64
	AvgPushMs     int64
	AvgPollMs     int64
	LastFetchMs   int64
	OrphanResets  uint64
	RateLimits    uint64
	PushErrors    uint64
	PollErrors    uint64
	CurPollMs     int64
	NacksSent     uint64
	Retransmits   uint64
	WindowWaits   uint64
}

type txLane struct {
	id               uint8
	chainLen         int
	lastCommittedSeq uint64
}

// Mux multiplexes many concurrent TCP streams over any transport.BlobBus
// (GitLab Generic Packages 1-RTT REST API or Git Smart HTTP/2 / SSH / Local).
type Mux struct {
	bus   transport.BlobBus
	dp    *dualPlaneEngine
	codec *codec.Codec
	cfg   Config
	epoch uint64

	sched     *Scheduler
	lanes     []*txLane
	globalSeq atomic.Uint64

	smu           sync.Mutex
	streams       map[uint64]*Stream
	closedStreams map[uint64]time.Time

	ackMu          sync.Mutex
	peerEpoch      uint64
	peerRxSeq      map[uint8]uint64 // highest batchSeq we received from peer lane -> sent back as PeerAcks
	ackedByPeer    map[uint8]uint64 // highest batchSeq of OUR tx lane confirmed by peer
	unackedRxCount int

	pokeCh       chan struct{}
	lastActiveNs atomic.Int64
	lastTxDoneNs atomic.Int64

	txBytes      atomic.Uint64
	rxBytes      atomic.Uint64
	txBatches    atomic.Uint64
	rxBatches    atomic.Uint64
	lastPushNs   atomic.Int64
	ewmaPushNs   atomic.Int64
	ewmaPollNs   atomic.Int64
	lastFetchNs  atomic.Int64
	curPollNs    atomic.Int64
	orphanResets atomic.Uint64
	rateLimits   atomic.Uint64
	pushErrors   atomic.Uint64
	pollErrors   atomic.Uint64
	nacksSent    atomic.Uint64
	retransmits  atomic.Uint64
	windowWaits  atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New initializes a Mux backed by a low-level Git transport (SSH, Smart HTTP/2, Local).
func New(ctx context.Context, tr transport.Transport, c *codec.Codec, cfg Config) (*Mux, error) {
	eff := cfg.withDefaults(true)
	bus, err := transport.NewGitBlobBus(ctx, tr, eff.BranchPrefix, eff.Server, eff.TxLanes, eff.OrphanResetEvery > 0, eff.Author)
	if err != nil {
		return nil, err
	}
	return NewWithBus(ctx, bus, c, eff)
}

// NewWithBus initializes a Mux backed by any BlobBus (including V2 Dual-Plane OCI Registry).
func NewWithBus(ctx context.Context, bus transport.BlobBus, c *codec.Codec, cfg Config) (*Mux, error) {
	explicitPoll := cfg.PollActive
	cfg = cfg.withDefaults(bus.IsGit())
	if _, isDP := bus.(transport.DualPlaneBus); isDP && explicitPoll <= 0 {
		cfg.PollActive = expressActivePollFloor
	}
	if c == nil {
		c, _ = codec.New("")
	}

	mctx, cancel := context.WithCancel(ctx)
	m := &Mux{
		bus:           bus,
		codec:         c,
		cfg:           cfg,
		epoch:         randomUint64(),
		sched:         newScheduler(),
		streams:       make(map[uint64]*Stream),
		closedStreams: make(map[uint64]time.Time),
		peerRxSeq:     make(map[uint8]uint64),
		ackedByPeer:   make(map[uint8]uint64),
		pokeCh:        make(chan struct{}, 1),
		ctx:           mctx,
		cancel:        cancel,
	}
	m.lastActiveNs.Store(time.Now().UnixNano())
	m.curPollNs.Store(cfg.PollActive.Nanoseconds())

	// Ensure external parent context cancellation always unblocks streams & cond waiters immediately.
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		<-m.ctx.Done()
		m.sched.Close()
		if m.dp != nil {
			m.dp.close()
		}
		m.resetAllStreams()
	}()

	if dpBus, ok := bus.(transport.DualPlaneBus); ok {
		m.initDualPlane(dpBus)
		return m, nil
	}

	m.lanes = make([]*txLane, cfg.TxLanes)
	for i := 0; i < cfg.TxLanes; i++ {
		m.lanes[i] = &txLane{id: uint8(i)}
	}

	// Launch Express Lane 0 + Demand-Scaled Burst Lanes 1..N-1.
	for _, lane := range m.lanes {
		m.wg.Add(1)
		go m.lanePusher(lane)
	}

	// Launch adaptive auto-paced RX poller.
	m.wg.Add(1)
	go m.poller()

	// Launch lightweight janitor (stale tombstones + ACK heartbeat).
	m.wg.Add(1)
	go m.janitor()

	return m, nil
}

// Close stops all background goroutines and resets open streams cleanly.
func (m *Mux) Close() error {
	m.cancel()
	m.sched.Close()
	if m.dp != nil {
		m.dp.close()
	}

	m.smu.Lock()
	for _, s := range m.streams {
		s.deliverReset()
	}
	m.smu.Unlock()

	m.wg.Wait()
	return nil
}

// Stats returns a snapshot of live throughput and latency metrics.
func (m *Mux) Stats() Stats {
	m.smu.Lock()
	active := len(m.streams)
	m.smu.Unlock()
	return Stats{
		TxBytes:       m.txBytes.Load(),
		RxBytes:       m.rxBytes.Load(),
		TxBatches:     m.txBatches.Load(),
		RxBatches:     m.rxBatches.Load(),
		ActiveStreams: active,
		LastPushMs:    m.lastPushNs.Load() / int64(time.Millisecond),
		AvgPushMs:     m.ewmaPushNs.Load() / int64(time.Millisecond),
		AvgPollMs:     m.ewmaPollNs.Load() / int64(time.Millisecond),
		LastFetchMs:   m.lastFetchNs.Load() / int64(time.Millisecond),
		OrphanResets:  m.orphanResets.Load(),
		RateLimits:    m.rateLimits.Load(),
		PushErrors:    m.pushErrors.Load(),
		PollErrors:    m.pollErrors.Load(),
		CurPollMs:     m.curPollNs.Load() / int64(time.Millisecond),
		NacksSent:     m.nacksSent.Load(),
		Retransmits:   m.retransmits.Load(),
		WindowWaits:   m.windowWaits.Load(),
	}
}

// Open allocates a new client-side stream and queues an OPEN frame for target.
func (m *Mux) Open(target string) *Stream {
	id := randomUint64()
	s := newStream(m, id, m.cfg.StreamWindow, m.cfg.MaxPayload)
	m.smu.Lock()
	m.streams[id] = s
	m.smu.Unlock()
	s.sendOpen(target)
	return s
}

func (m *Mux) enqueue(f Frame, streamBytesBefore uint64) {
	m.lastActiveNs.Store(time.Now().UnixNano())
	m.sched.Enqueue(f, streamBytesBefore)
}

func (m *Mux) pokePoller() {
	now := time.Now().UnixNano()
	m.lastActiveNs.Store(now)
	m.lastTxDoneNs.Store(now)
	select {
	case m.pokeCh <- struct{}{}:
	default:
	}
}

func (m *Mux) removeStream(id uint64) {
	m.smu.Lock()
	delete(m.streams, id)
	m.closedStreams[id] = time.Now()
	m.smu.Unlock()
}

func (m *Mux) snapshotPeerAcks() []LaneAck {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	if len(m.peerRxSeq) == 0 {
		return nil
	}
	acks := make([]LaneAck, 0, len(m.peerRxSeq))
	for lid, seq := range m.peerRxSeq {
		acks = append(acks, LaneAck{LaneID: lid, BatchSeq: seq})
	}
	m.unackedRxCount = 0
	return acks
}

func (m *Mux) peerAckedUpTo(laneID uint8) uint64 {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	return m.ackedByPeer[laneID]
}

func updateEWMA(atom *atomic.Int64, sampleNs int64) {
	prev := atom.Load()
	if prev == 0 {
		atom.Store(sampleNs)
		return
	}
	// 25% new sample, 75% historical smoothing
	atom.Store((prev*3 + sampleNs) / 4)
}

func (m *Mux) lanePusher(lane *txLane) {
	defer m.wg.Done()

	isPrimary := lane.id == 0
	burstThreshold := m.cfg.BatchSize / 2
	if burstThreshold < 128*1024 {
		burstThreshold = 128 * 1024
	}

	for {
		frames, ok := m.sched.NextBatch(m.ctx, m.cfg.BatchSize, m.cfg.FlushDelay, !isPrimary, burstThreshold)
		if !ok {
			return
		}
		if len(frames) == 0 {
			continue
		}

		if isPrimary {
			m.sched.SetPrimaryBusy(true)
		}

		// Monotonic global batch sequence assigned ONCE before any retry so
		// sequence-addressed transports (Generic Packages) never skip a seq!
		batchSeq := m.globalSeq.Add(1)
		batch := &Batch{
			LaneID:   lane.id,
			Epoch:    m.epoch,
			BatchSeq: batchSeq,
			PeerAcks: m.snapshotPeerAcks(),
			Frames:   frames,
		}

		blob, alreadyPacked, err := EncodeBatch(batch, m.codec)
		if err != nil {
			if isPrimary {
				m.sched.SetPrimaryBusy(false)
			}
			log.Printf("[mux] encode batch lane %d: %v", lane.id, err)
			continue
		}

		var rawPayloadBytes uint64
		for _, f := range frames {
			rawPayloadBytes += uint64(len(f.Payload))
		}

		orphanHint := m.bus.IsGit() &&
			m.cfg.OrphanResetEvery > 0 &&
			lane.chainLen >= m.cfg.OrphanResetEvery &&
			lane.lastCommittedSeq > 0 &&
			m.peerAckedUpTo(lane.id) >= lane.lastCommittedSeq

		backoff := 150 * time.Millisecond
		for attempt := 0; m.ctx.Err() == nil; attempt++ {
			t0 := time.Now()
			didOrphan, perr := m.bus.Send(m.ctx, lane.id, batchSeq, blob, alreadyPacked, orphanHint)
			if perr == nil {
				dur := time.Since(t0).Nanoseconds()
				m.lastPushNs.Store(dur)
				updateEWMA(&m.ewmaPushNs, dur)
				lane.lastCommittedSeq = batchSeq
				if didOrphan {
					lane.chainLen = 1
					m.orphanResets.Add(1)
				} else {
					lane.chainLen++
				}
				m.txBytes.Add(rawPayloadBytes)
				m.txBatches.Add(1)
				m.pokePoller()
				break
			}

			m.pushErrors.Add(1)
			var rlErr *transport.RateLimitError
			if errors.As(perr, &rlErr) {
				m.rateLimits.Add(1)
				log.Printf("[mux] lane %d rate limited (429): sleeping %v", lane.id, rlErr.RetryAfter)
				sleepCtx(m.ctx, rlErr.RetryAfter)
				continue
			}

			if attempt == 0 || attempt%5 == 0 {
				log.Printf("[mux] push lane %d (seq=%d) retry #%d: %v", lane.id, batchSeq, attempt+1, perr)
			}
			sleepCtx(m.ctx, backoff)
			if backoff < 3*time.Second {
				backoff = backoff * 3 / 2
			}
		}

		if isPrimary {
			m.sched.SetPrimaryBusy(false)
		}
	}
}

func (m *Mux) poller() {
	defer m.wg.Done()

	dynFloor := m.cfg.PollActive
	curWait := m.cfg.PollActive
	errBackoff := 200 * time.Millisecond
	lastRateLimitAt := time.Time{}

	for m.ctx.Err() == nil {
		t0 := time.Now()
		blobs, err := m.bus.Poll(m.ctx)
		elapsed := time.Since(t0)

		if err != nil {
			if m.ctx.Err() != nil {
				return
			}
			m.pollErrors.Add(1)
			var rlErr *transport.RateLimitError
			if errors.As(err, &rlErr) {
				m.rateLimits.Add(1)
				lastRateLimitAt = time.Now()
				// Auto-pace down gently so we stop hitting 429!
				dynFloor = dynFloor * 3 / 2
				if dynFloor > 450*time.Millisecond {
					dynFloor = 450 * time.Millisecond
				}
				m.curPollNs.Store(dynFloor.Nanoseconds())
				log.Printf("[mux] poll rate limited (429): backing off %v, auto-pacing poll floor -> %v", rlErr.RetryAfter, dynFloor)
				sleepCtx(m.ctx, rlErr.RetryAfter)
				continue
			}
			log.Printf("[mux] poll error: %v", err)
			sleepCtx(m.ctx, errBackoff)
			if errBackoff < 3*time.Second {
				errBackoff *= 2
			}
			continue
		}
		errBackoff = 200 * time.Millisecond

		// Slowly recover dynFloor back toward cfg.PollActive after 25s of zero 429s.
		if dynFloor > m.cfg.PollActive && !lastRateLimitAt.IsZero() && time.Since(lastRateLimitAt) > 25*time.Second {
			dynFloor = dynFloor * 4 / 5
			if dynFloor < m.cfg.PollActive {
				dynFloor = m.cfg.PollActive
			}
			lastRateLimitAt = time.Now().Add(-15 * time.Second)
		}

		if len(blobs) > 0 {
			m.lastFetchNs.Store(elapsed.Nanoseconds())
			m.lastActiveNs.Store(time.Now().UnixNano())
			for _, blob := range blobs {
				m.handleBlob(blob)
			}
			// Data is actively flowing — drain immediately with tiny yield!
			curWait = dynFloor
			m.curPollNs.Store(curWait.Nanoseconds())
			yield := 2 * time.Millisecond
			if m.bus.IsGit() {
				yield = 8 * time.Millisecond
			}
			sleepCtx(m.ctx, yield)
			continue
		}

		updateEWMA(&m.ewmaPollNs, elapsed.Nanoseconds())

		// Auto-pace ONLY on Git transports when server is heavily loaded (avoid Puma/Gitaly queue).
		// On Generic Packages (!IsGit), never add artificial sleep when 429==0!
		effectiveFloor := dynFloor
		if m.bus.IsGit() {
			if avgPoll := time.Duration(m.ewmaPollNs.Load()); avgPoll > 250*time.Millisecond {
				paced := avgPoll / 3
				if paced > effectiveFloor {
					effectiveFloor = paced
				}
				if effectiveFloor > 500*time.Millisecond {
					effectiveFloor = 500 * time.Millisecond
				}
			}
		}

		activeHold := 4 * time.Second
		if !m.bus.IsGit() {
			activeHold = 20 * time.Second
		}
		sinceActive := time.Since(time.Unix(0, m.lastActiveNs.Load()))
		if sinceActive < activeHold {
			curWait = effectiveFloor
		} else {
			curWait = curWait * 3 / 2
			if curWait > m.cfg.PollIdle {
				curWait = m.cfg.PollIdle
			}
		}
		m.curPollNs.Store(curWait.Nanoseconds())

		wokeByPoke := sleepOrPoke(m.ctx, curWait, m.pokeCh)
		if wokeByPoke && m.ctx.Err() == nil && m.bus.IsGit() {
			// On Git, wait a brief fraction of transit time after our push instead of wasting an info/refs poll.
			lead := effectiveFloor / 2
			if lead > 40*time.Millisecond {
				lead = 40 * time.Millisecond
			}
			if lead > 0 {
				sleepCtx(m.ctx, lead)
			}
		}
	}
}

// handleBlob decodes and dispatches one batch, returning true if it contained at least
// one non-FramePing frame (used by V2 ACK pacer to avoid pure-ACK ping-pong loops).
func (m *Mux) handleBlob(blob []byte) bool {
	batch, err := DecodeBatch(blob, m.codec)
	if err != nil {
		log.Printf("[mux] decode batch skipped: %v", err)
		return false
	}

	// Detect peer restart seamlessly via Epoch change.
	m.ackMu.Lock()
	if m.peerEpoch != 0 && batch.Epoch != m.peerEpoch {
		log.Printf("[mux] detected peer restart (epoch %016x -> %016x), resetting stale streams", m.peerEpoch, batch.Epoch)
		if m.dp == nil {
			m.peerRxSeq = make(map[uint8]uint64)
		}
		m.ackedByPeer = make(map[uint8]uint64)
		m.unackedRxCount = 0
		m.peerEpoch = batch.Epoch
		m.ackMu.Unlock()
		m.resetAllStreams()
		m.ackMu.Lock()
	} else if m.peerEpoch == 0 {
		m.peerEpoch = batch.Epoch
	}

	if m.dp == nil && batch.BatchSeq > m.peerRxSeq[batch.LaneID] {
		m.peerRxSeq[batch.LaneID] = batch.BatchSeq
		m.unackedRxCount++
	}
	var dpAcks []LaneAck
	for _, a := range batch.PeerAcks {
		if a.BatchSeq > m.ackedByPeer[a.LaneID] {
			m.ackedByPeer[a.LaneID] = a.BatchSeq
			if m.dp != nil {
				dpAcks = append(dpAcks, a)
			}
		}
	}
	m.ackMu.Unlock()

	if m.dp != nil {
		for _, a := range dpAcks {
			m.dp.onPeerAck(a.LaneID, a.BatchSeq)
		}
	}

	m.rxBatches.Add(1)
	hasNonPing := false
	for _, f := range batch.Frames {
		if f.Type != FramePing {
			hasNonPing = true
		}
		m.handleFrame(f)
	}
	return hasNonPing
}

func (m *Mux) resetAllStreams() {
	m.sched.PurgeAll()
	m.smu.Lock()
	old := make([]*Stream, 0, len(m.streams))
	for _, s := range m.streams {
		old = append(old, s)
	}
	m.streams = make(map[uint64]*Stream)
	m.smu.Unlock()
	for _, s := range old {
		s.deliverReset()
	}
}

func (m *Mux) handleFrame(f Frame) {
	switch f.Type {
	case FramePing:
		return

	case FrameNack:
		if m.dp != nil {
			if plane, missingSeq, ok := DecodeNackPayload(f.Payload); ok {
				m.dp.onNack(plane, missingSeq)
			}
		}
		return

	case FrameOpen:
		if !m.cfg.Server {
			return
		}
		s := m.getOrCreateServerStream(f.StreamID)
		if s == nil {
			return
		}
		if target, shouldDial := s.deliverOrdered(FrameOpen, f.StreamSeq, f.Payload); shouldDial {
			m.startUpstreamDial(s, target)
		}

	case FrameData:
		m.rxBytes.Add(uint64(len(f.Payload)))
		var s *Stream
		if m.cfg.Server {
			s = m.getOrCreateServerStream(f.StreamID)
		} else {
			s = m.lookupStream(f.StreamID)
		}
		if s == nil {
			return
		}
		if target, shouldDial := s.deliverOrdered(FrameData, f.StreamSeq, f.Payload); shouldDial {
			m.startUpstreamDial(s, target)
		}

	case FrameFin:
		var s *Stream
		if m.cfg.Server {
			s = m.getOrCreateServerStream(f.StreamID)
		} else {
			s = m.lookupStream(f.StreamID)
		}
		if s == nil {
			return
		}
		if target, shouldDial := s.deliverOrdered(FrameFin, f.StreamSeq, nil); shouldDial {
			m.startUpstreamDial(s, target)
		}

	case FrameRst:
		if s := m.lookupStream(f.StreamID); s != nil {
			s.deliverReset()
		}

	case FrameWin:
		if len(f.Payload) == 4 {
			credit := binary.BigEndian.Uint32(f.Payload)
			if s := m.lookupStream(f.StreamID); s != nil {
				s.deliverWindow(credit)
			}
		}
	}
}

func (m *Mux) lookupStream(id uint64) *Stream {
	m.smu.Lock()
	defer m.smu.Unlock()
	return m.streams[id]
}

// getOrCreateServerStream handles both normal order (OPEN then DATA) and cross-lane
// out-of-order arrival (DATA seq=1 arriving milliseconds before OPEN seq=0).
func (m *Mux) getOrCreateServerStream(id uint64) *Stream {
	m.smu.Lock()
	defer m.smu.Unlock()
	if s, ok := m.streams[id]; ok {
		return s
	}
	if _, closed := m.closedStreams[id]; closed {
		return nil
	}
	s := newStream(m, id, m.cfg.StreamWindow, m.cfg.MaxPayload)
	m.streams[id] = s
	return s
}

func (m *Mux) startUpstreamDial(s *Stream, target string) {
	go func() {
		dialCtx, cancel := context.WithTimeout(m.ctx, m.cfg.DialTimeout)
		up, err := m.cfg.DialFunc(dialCtx, target)
		cancel()
		if err != nil {
			log.Printf("[server] dial %s failed: %v", target, err)
			s.Reset()
			s.SendDone()
			s.RecvDone()
			return
		}

		var left atomic.Int32
		left.Store(2)
		finish := func() {
			if left.Add(-1) == 0 {
				_ = up.Close()
			}
		}

		go func() { // peer -> upstream
			CopyStream(up, s)
			CloseWrite(up)
			s.RecvDone()
			finish()
		}()
		go func() { // upstream -> peer
			CopyStream(s, up)
			s.SendDone()
			finish()
		}()
	}()
}

func (m *Mux) janitor() {
	defer m.wg.Done()
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.cleanStaleStreams()

			// On Git buses, send a lightweight ACK ping if peer sent many batches
			// without receiving any outgoing batch back, enabling orphan GC.
			if m.bus.IsGit() && m.cfg.OrphanResetEvery > 0 {
				m.ackMu.Lock()
				needAck := m.unackedRxCount >= max(8, m.cfg.OrphanResetEvery/2)
				m.ackMu.Unlock()
				if needAck {
					m.enqueue(Frame{Type: FramePing}, 0)
				}
			}
		}
	}
}

func (m *Mux) cleanStaleStreams() {
	now := time.Now()
	m.smu.Lock()
	for id, t := range m.closedStreams {
		if now.Sub(t) > 60*time.Second {
			delete(m.closedStreams, id)
		}
	}
	for id, s := range m.streams {
		if m.cfg.Server && now.Sub(s.createdAt) > 30*time.Second {
			s.rxMu.Lock()
			undialed := !s.dialStarted
			s.rxMu.Unlock()
			if undialed {
				s.deliverReset()
				delete(m.streams, id)
			}
		}
	}
	m.smu.Unlock()
}

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 256*1024)
		return &b
	},
}

// CopyStream copies bytes using a 256 KiB pooled buffer while hiding WriterTo/ReaderFrom
// so net.TCPConn fast-paths do not bypass Stream.Read / Stream.Write.
func CopyStream(dst io.Writer, src io.Reader) (int64, error) {
	bp := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bp)
	return io.CopyBuffer(struct{ io.Writer }{dst}, struct{ io.Reader }{src}, *bp)
}

// CloseWrite half-closes a TCP connection when supported.
func CloseWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
		return
	}
	_ = c.Close()
}

func randomUint64() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return uint64(time.Now().UnixNano())
	}
	v := binary.BigEndian.Uint64(b[:])
	if v == 0 {
		return 1
	}
	return v
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func sleepOrPoke(ctx context.Context, d time.Duration, poke <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-poke:
		return true
	case <-t.C:
		return false
	}
}
