package mux

import (
	"context"
	"sync"
	"time"
)

const (
	// Streams that have sent <= 64 KB stay in the Express Interactive queue so
	// TLS handshakes, HTTP/2 headers, DNS, YouTube JSON APIs, and small web pages
	// ALWAYS jump ahead of bulk video downloads!
	interactiveByteLimit = 64 * 1024

	// Only truly tiny interactive writes (<= 2 KB: Telegram chat, SSH keystrokes,
	// HTTP/2 PING/SETTINGS, small keep-alive probes) stay on Express after 64 KB.
	// Anything larger (including 4-16 KB TLS/Speedtest chunks!) stays 100% on the
	// 6-worker 256-slot Bulk plane so bulk streams NEVER split across planes or flood Express!
	interactiveWriteLimit = 2 * 1024

	// Deficit round-robin quantum for bulk streams (ensures parallel video + audio
	// or multi-tab downloads never starve each other).
	drrQuantum = 256 * 1024

	// Global Bulk scheduler backpressure cap: prevents 40-stream Speedtests from stuffing
	// hundreds of MB of bufferbloat into RAM (keeps queue drain time < 1s!).
	maxQueuedBulkBytes = 4 * 1024 * 1024
)

type bulkStreamQueue struct {
	id      uint64
	frames  []Frame
	deficit int
}

// Scheduler implements strict 3-tier priority + Deficit Round-Robin scheduling
// with adaptive micro-coalescing, supporting both legacy single-plane BlobBus
// and V2 Dual-Plane (isolated Express + Bulk queues)!
type Scheduler struct {
	mu            sync.Mutex
	ctrlQ         []Frame // Priority 0: OPEN, FIN, RST, WIN, PING, NACK
	fastQ         []Frame // Priority 1: interactive stream DATA (<= 128 KB or writes <= 16 KB)
	bulkRing      []*bulkStreamQueue
	bulkIndex     map[uint64]*bulkStreamQueue
	bulkCursor    int
	expressBytes  int
	expressFrames int
	bulkBytes     int
	bulkFrames    int
	queuedBytes   int
	queuedFrames  int
	primaryBusy   bool
	expressBusy   bool
	closed        bool

	primaryWakeCh chan struct{}
	burstWakeCh   chan struct{}
	expressWake   chan struct{}
	bulkWake      chan struct{}
	bulkSpaceWake chan struct{}
}

func newScheduler() *Scheduler {
	return &Scheduler{
		bulkIndex:     make(map[uint64]*bulkStreamQueue),
		primaryWakeCh: make(chan struct{}, 1),
		burstWakeCh:   make(chan struct{}, 1),
		expressWake:   make(chan struct{}),
		bulkWake:      make(chan struct{}),
		bulkSpaceWake: make(chan struct{}),
	}
}

func (s *Scheduler) broadcastExpressLocked() {
	close(s.expressWake)
	s.expressWake = make(chan struct{})
}

func (s *Scheduler) broadcastBulkLocked() {
	close(s.bulkWake)
	s.bulkWake = make(chan struct{})
}

func (s *Scheduler) broadcastBulkSpaceLocked() {
	close(s.bulkSpaceWake)
	s.bulkSpaceWake = make(chan struct{})
}

func (s *Scheduler) signalAll() {
	select {
	case s.primaryWakeCh <- struct{}{}:
	default:
	}
	select {
	case s.burstWakeCh <- struct{}{}:
	default:
	}
}

func (s *Scheduler) signalExpress() {
	select {
	case s.primaryWakeCh <- struct{}{}:
	default:
	}
	select {
	case s.burstWakeCh <- struct{}{}:
	default:
	}
}

func (s *Scheduler) signalBulk() {
	select {
	case s.primaryWakeCh <- struct{}{}:
	default:
	}
	select {
	case s.burstWakeCh <- struct{}{}:
	default:
	}
}

func frameCost(f Frame) int {
	return frameHeaderSize + len(f.Payload)
}

// Enqueue adds a frame to the appropriate priority tier (Express vs Bulk).
func (s *Scheduler) Enqueue(f Frame, streamBytesBefore uint64) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	cost := frameCost(f)
	isExpress := false
	switch {
	case f.Type != FrameData:
		s.ctrlQ = append(s.ctrlQ, f)
		isExpress = true
	case streamBytesBefore < interactiveByteLimit || len(f.Payload) <= interactiveWriteLimit:
		s.fastQ = append(s.fastQ, f)
		isExpress = true
	default:
		bq, ok := s.bulkIndex[f.StreamID]
		if !ok {
			bq = &bulkStreamQueue{id: f.StreamID}
			s.bulkIndex[f.StreamID] = bq
			s.bulkRing = append(s.bulkRing, bq)
		}
		bq.frames = append(bq.frames, f)
	}
	if isExpress {
		s.expressBytes += cost
		s.expressFrames++
		s.broadcastExpressLocked()
	} else {
		s.bulkBytes += cost
		s.bulkFrames++
		s.broadcastBulkLocked()
	}
	s.queuedBytes += cost
	s.queuedFrames++
	s.mu.Unlock()

	if isExpress {
		s.signalExpress()
	} else {
		s.signalBulk()
	}
}

// SetPrimaryBusy notifies legacy burst lanes whether Express Lane 0 is currently pushing.
func (s *Scheduler) SetPrimaryBusy(busy bool) {
	s.mu.Lock()
	s.primaryBusy = busy
	needWake := s.queuedFrames > 0
	s.mu.Unlock()
	if needWake {
		s.signalAll()
	}
}

// SetExpressBusy notifies the secondary Express worker whether primary Express worker is busy.
func (s *Scheduler) SetExpressBusy(busy bool) {
	s.mu.Lock()
	s.expressBusy = busy
	if s.expressFrames > 0 {
		s.broadcastExpressLocked()
	}
	s.mu.Unlock()
}

// WaitBulkSpace blocks bulk writers gently when global queued Bulk bytes exceed 4 MiB,
// applying natural TCP flow-control backpressure to 40-stream Speedtests without blocking Express!
func (s *Scheduler) WaitBulkSpace(stopCh <-chan struct{}) bool {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return false
		}
		if s.bulkBytes < maxQueuedBulkBytes {
			s.mu.Unlock()
			return true
		}
		ch := s.bulkSpaceWake
		s.mu.Unlock()

		select {
		case <-stopCh:
			return false
		case <-ch:
		}
	}
}

// PurgeStream immediately drops all queued DATA frames belonging to a reset/aborted stream
// (keeps ctrlQ intact so our RST/FIN still reaches peer!) to prevent zombie traffic storms!
func (s *Scheduler) PurgeStream(streamID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	freedBulk := false
	if bq, ok := s.bulkIndex[streamID]; ok {
		for _, f := range bq.frames {
			c := frameCost(f)
			s.bulkBytes -= c
			s.bulkFrames--
			s.queuedBytes -= c
			s.queuedFrames--
		}
		bq.frames = nil
		for i, item := range s.bulkRing {
			if item == bq {
				s.removeBulkAt(i)
				break
			}
		}
		freedBulk = true
	}

	if len(s.fastQ) > 0 {
		dst := s.fastQ[:0]
		for _, f := range s.fastQ {
			if f.StreamID == streamID {
				c := frameCost(f)
				s.expressBytes -= c
				s.expressFrames--
				s.queuedBytes -= c
				s.queuedFrames--
				continue
			}
			dst = append(dst, f)
		}
		for i := len(dst); i < len(s.fastQ); i++ {
			s.fastQ[i] = Frame{}
		}
		s.fastQ = dst
	}

	if freedBulk && s.bulkBytes < maxQueuedBulkBytes {
		s.broadcastBulkSpaceLocked()
	}
}

// PurgeAll drops all queued frames across all tiers when a peer session resets/reconnects,
// so zombie frames from a previous client session NEVER flood the new session!
func (s *Scheduler) PurgeAll() {
	s.mu.Lock()
	s.ctrlQ = nil
	s.fastQ = nil
	s.bulkRing = nil
	s.bulkIndex = make(map[uint64]*bulkStreamQueue)
	s.bulkCursor = 0
	s.expressBytes = 0
	s.expressFrames = 0
	s.bulkBytes = 0
	s.bulkFrames = 0
	s.queuedBytes = 0
	s.queuedFrames = 0
	s.broadcastBulkSpaceLocked()
	s.mu.Unlock()
}

// Close unblocks all waiting workers.
func (s *Scheduler) Close() {
	s.mu.Lock()
	s.closed = true
	s.broadcastExpressLocked()
	s.broadcastBulkLocked()
	s.broadcastBulkSpaceLocked()
	s.mu.Unlock()
	s.signalAll()
}

// NextExpressBatch waits for and drains ONLY Express-plane frames (ctrlQ + fastQ).
// Smart coalescing:
//   - Immediate (0ms!) whenever fastQ has DATA or ctrlQ has NACK/RST/WIN/PING/FIN!
//   - Tiny openCoalesceDelay (e.g. 2ms) ONLY when ctrlQ holds fresh OPEN without DATA yet,
//     so OPEN + TLS ClientHello bundle into one single 1-RTT PUT!
func (s *Scheduler) NextExpressBatch(ctx context.Context, maxBytes int, openCoalesceDelay time.Duration, secondaryOnly bool) ([]Frame, bool) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, false
		}
		eligible := false
		if s.expressFrames > 0 {
			if !secondaryOnly || (s.expressBusy && s.expressBytes >= 16*1024) {
				eligible = true
			}
		}
		if eligible {
			onlyOpen := len(s.fastQ) == 0 && len(s.ctrlQ) > 0 && allOpenFrames(s.ctrlQ)
			enough := s.expressBytes >= maxBytes
			s.mu.Unlock()
			if enough || !onlyOpen || openCoalesceDelay <= 0 {
				return s.drainExpress(maxBytes)
			}
			break
		}
		ch := s.expressWake
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-ch:
		}
	}

	// Brief 2ms micro-coalesce after OPEN so browser's TLS ClientHello joins the same PUT!
	timer := time.NewTimer(openCoalesceDelay)
	defer timer.Stop()
	for {
		s.mu.Lock()
		if len(s.fastQ) > 0 || s.expressBytes >= maxBytes || s.closed {
			s.mu.Unlock()
			break
		}
		ch := s.expressWake
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-timer.C:
			goto doneExp
		case <-ch:
		}
	}

doneExp:
	return s.drainExpress(maxBytes)
}

func allOpenFrames(q []Frame) bool {
	for i := range q {
		if q[i].Type != FrameOpen {
			return false
		}
	}
	return true
}

func (s *Scheduler) drainExpress(maxBytes int) ([]Frame, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.expressFrames == 0 {
		return nil, !s.closed
	}

	var out []Frame
	used := 0
	take := func(f Frame) {
		c := frameCost(f)
		out = append(out, f)
		used += c
		s.expressBytes -= c
		s.expressFrames--
		s.queuedBytes -= c
		s.queuedFrames--
	}

	// Tier 0: Control frames (OPEN, FIN, RST, WIN, PING, NACK)
	for len(s.ctrlQ) > 0 && (used == 0 || used+frameCost(s.ctrlQ[0]) <= maxBytes) {
		f := s.ctrlQ[0]
		s.ctrlQ[0] = Frame{}
		s.ctrlQ = s.ctrlQ[1:]
		take(f)
	}
	if len(s.ctrlQ) == 0 {
		s.ctrlQ = s.ctrlQ[:0]
	}

	// Tier 1: Fast interactive stream DATA
	for len(s.fastQ) > 0 && (used == 0 || used+frameCost(s.fastQ[0]) <= maxBytes) {
		f := s.fastQ[0]
		s.fastQ[0] = Frame{}
		s.fastQ = s.fastQ[1:]
		take(f)
	}
	if len(s.fastQ) == 0 {
		s.fastQ = s.fastQ[:0]
	}

	if s.expressFrames > 0 {
		s.broadcastExpressLocked()
	}
	return out, len(out) > 0
}

// NextBulkBatch waits for and drains ONLY Bulk-plane frames using Deficit Round-Robin.
// Demand-scaled via minQueuedBytes: worker 0 uses 1 byte, workers 1..5 wake only when
// backlog reaches 128KB/256KB so tiny trickles never fragment into wasteful small PUTs!
func (s *Scheduler) NextBulkBatch(ctx context.Context, maxBytes int, coalesceDelay time.Duration, minQueuedBytes int) ([]Frame, bool) {
	if minQueuedBytes < 1 {
		minQueuedBytes = 1
	}
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, false
		}
		if s.bulkFrames > 0 && s.bulkBytes >= minQueuedBytes {
			enough := s.bulkBytes >= maxBytes
			s.mu.Unlock()
			if enough || coalesceDelay <= 0 {
				return s.drainBulk(maxBytes)
			}
			break
		}
		ch := s.bulkWake
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-ch:
		}
	}

	timer := time.NewTimer(coalesceDelay)
	defer timer.Stop()
	for {
		s.mu.Lock()
		if s.bulkBytes >= maxBytes || s.closed {
			s.mu.Unlock()
			break
		}
		ch := s.bulkWake
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-timer.C:
			goto doneBulk
		case <-ch:
		}
	}

doneBulk:
	return s.drainBulk(maxBytes)
}

func (s *Scheduler) drainBulk(maxBytes int) ([]Frame, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.bulkFrames == 0 {
		return nil, !s.closed
	}

	var out []Frame
	used := 0
	take := func(f Frame) {
		c := frameCost(f)
		out = append(out, f)
		used += c
		s.bulkBytes -= c
		s.bulkFrames--
		s.queuedBytes -= c
		s.queuedFrames--
	}

bulkLoop:
	for len(s.bulkRing) > 0 && (used == 0 || used < maxBytes) {
		if s.bulkCursor >= len(s.bulkRing) {
			s.bulkCursor = 0
		}
		bq := s.bulkRing[s.bulkCursor]
		if len(bq.frames) == 0 {
			s.removeBulkAt(s.bulkCursor)
			continue
		}
		bq.deficit += drrQuantum
		progressed := false
		for len(bq.frames) > 0 {
			c := frameCost(bq.frames[0])
			if used > 0 && used+c > maxBytes {
				break bulkLoop
			}
			if used > 0 && c > bq.deficit {
				break
			}
			f := bq.frames[0]
			bq.frames[0] = Frame{}
			bq.frames = bq.frames[1:]
			bq.deficit -= c
			if bq.deficit < 0 {
				bq.deficit = 0
			}
			take(f)
			progressed = true
		}
		if len(bq.frames) == 0 {
			s.removeBulkAt(s.bulkCursor)
		} else {
			s.bulkCursor = (s.bulkCursor + 1) % len(s.bulkRing)
		}
		if !progressed && used > 0 {
			break
		}
	}

	if s.bulkFrames > 0 {
		s.broadcastBulkLocked()
	}
	if s.bulkBytes < maxQueuedBulkBytes {
		s.broadcastBulkSpaceLocked()
	}
	return out, len(out) > 0
}

// NextBatch is the legacy single-plane batch drainer (used by Git / Packages buses).
func (s *Scheduler) NextBatch(ctx context.Context, maxBytes int, coalesceDelay time.Duration, burstOnly bool, burstThreshold int) ([]Frame, bool) {
	wakeCh := s.primaryWakeCh
	if burstOnly {
		wakeCh = s.burstWakeCh
	}

	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, false
		}
		eligible := false
		if s.queuedFrames > 0 {
			if !burstOnly {
				eligible = true
			} else if s.primaryBusy && (len(s.ctrlQ) > 0 || len(s.fastQ) > 0 || s.queuedBytes >= burstThreshold) {
				eligible = true
			}
		}
		if eligible {
			enough := s.queuedBytes >= maxBytes
			s.mu.Unlock()
			if enough || coalesceDelay <= 0 {
				return s.drain(maxBytes)
			}
			break
		}
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-wakeCh:
		}
	}

	timer := time.NewTimer(coalesceDelay)
	defer timer.Stop()
	for {
		s.mu.Lock()
		if s.queuedBytes >= maxBytes || s.closed {
			s.mu.Unlock()
			break
		}
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false
		case <-timer.C:
			goto doneCoalesce
		case <-wakeCh:
		}
	}

doneCoalesce:
	return s.drain(maxBytes)
}

func (s *Scheduler) drain(maxBytes int) ([]Frame, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.queuedFrames == 0 {
		return nil, !s.closed
	}

	var out []Frame
	used := 0

	takeExp := func(f Frame) {
		c := frameCost(f)
		out = append(out, f)
		used += c
		s.expressBytes -= c
		s.expressFrames--
		s.queuedBytes -= c
		s.queuedFrames--
	}
	takeBulk := func(f Frame) {
		c := frameCost(f)
		out = append(out, f)
		used += c
		s.bulkBytes -= c
		s.bulkFrames--
		s.queuedBytes -= c
		s.queuedFrames--
	}

	for len(s.ctrlQ) > 0 && (used == 0 || used+frameCost(s.ctrlQ[0]) <= maxBytes) {
		f := s.ctrlQ[0]
		s.ctrlQ[0] = Frame{}
		s.ctrlQ = s.ctrlQ[1:]
		takeExp(f)
	}
	if len(s.ctrlQ) == 0 {
		s.ctrlQ = s.ctrlQ[:0]
	}

	for len(s.fastQ) > 0 && (used == 0 || used+frameCost(s.fastQ[0]) <= maxBytes) {
		f := s.fastQ[0]
		s.fastQ[0] = Frame{}
		s.fastQ = s.fastQ[1:]
		takeExp(f)
	}
	if len(s.fastQ) == 0 {
		s.fastQ = s.fastQ[:0]
	}

bulkLoop:
	for len(s.bulkRing) > 0 && (used == 0 || used < maxBytes) {
		if s.bulkCursor >= len(s.bulkRing) {
			s.bulkCursor = 0
		}
		bq := s.bulkRing[s.bulkCursor]
		if len(bq.frames) == 0 {
			s.removeBulkAt(s.bulkCursor)
			continue
		}
		bq.deficit += drrQuantum
		progressed := false
		for len(bq.frames) > 0 {
			c := frameCost(bq.frames[0])
			if used > 0 && used+c > maxBytes {
				break bulkLoop
			}
			if used > 0 && c > bq.deficit {
				break
			}
			f := bq.frames[0]
			bq.frames[0] = Frame{}
			bq.frames = bq.frames[1:]
			bq.deficit -= c
			if bq.deficit < 0 {
				bq.deficit = 0
			}
			takeBulk(f)
			progressed = true
		}
		if len(bq.frames) == 0 {
			s.removeBulkAt(s.bulkCursor)
		} else {
			s.bulkCursor = (s.bulkCursor + 1) % len(s.bulkRing)
		}
		if !progressed && used > 0 {
			break
		}
	}

	if s.queuedFrames > 0 {
		s.signalAll()
	}
	if s.bulkBytes < maxQueuedBulkBytes {
		s.broadcastBulkSpaceLocked()
	}
	return out, len(out) > 0
}

func (s *Scheduler) removeBulkAt(idx int) {
	bq := s.bulkRing[idx]
	delete(s.bulkIndex, bq.id)
	last := len(s.bulkRing) - 1
	s.bulkRing[idx] = s.bulkRing[last]
	s.bulkRing[last] = nil
	s.bulkRing = s.bulkRing[:last]
	if len(s.bulkRing) == 0 {
		s.bulkCursor = 0
	} else if s.bulkCursor >= len(s.bulkRing) {
		s.bulkCursor = 0
	}
}
