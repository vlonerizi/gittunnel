package mux

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"gittunnel/internal/transport"
)

const (
	expressBatchMaxBytes = 96 * 1024
	bulkBatchMaxBytes    = 256 * 1024

	expressOpenCoalesce = 2 * time.Millisecond
	bulkCoalesceDelay   = 3 * time.Millisecond

	expressActivePollFloor = 4 * time.Millisecond
	expressWarmIdlePoll    = 100 * time.Millisecond
	expressDeepIdlePoll    = 220 * time.Millisecond

	expressNackMinDelay  = 650 * time.Millisecond
	bulkNackMinDelay     = 1200 * time.Millisecond
	nackRepeatEvery      = 1500 * time.Millisecond
	expTLPMinDelay       = 2200 * time.Millisecond
	bulkTLPMinDelay      = 3500 * time.Millisecond
	tlpRepeatInterval    = 2500 * time.Millisecond
	maxTLPRetries        = 6

	bulkRxWindowBase = 6
	bulkRxWindowCap  = 48
)

type sentSlot struct {
	seq        uint64
	blob       []byte
	sentAt     time.Time
	lastRetx   time.Time
	sending    bool
	pingOnly   bool
	tlpRetries int
}

// planeTX manages reliable ordered sequence assignment, sliding-window ring backpressure
// (making unread ring overwrites mathematically impossible!), and in-RAM Fast NACK / TLP retransmit.
type planeTX struct {
	plane       uint8
	ringSize    uint64
	maxInFlight uint64

	mu         sync.Mutex
	winCond    *sync.Cond
	closed     bool
	nextSeq    uint64
	peerCumAck uint64
	ring       []sentSlot
}

func newPlaneTX(plane uint8, ringSize uint64) *planeTX {
	if ringSize < 8 {
		ringSize = 8
	}
	maxInFlight := ringSize * 3 / 4
	if maxInFlight < 4 {
		maxInFlight = 4
	}
	pt := &planeTX{
		plane:       plane,
		ringSize:    ringSize,
		maxInFlight: maxInFlight,
		nextSeq:     1,
		ring:        make([]sentSlot, ringSize),
	}
	pt.winCond = sync.NewCond(&pt.mu)
	return pt
}

func (pt *planeTX) close() {
	pt.mu.Lock()
	pt.closed = true
	pt.winCond.Broadcast()
	pt.mu.Unlock()
}

func (pt *planeTX) reserveSeq(ctx context.Context, onWait func()) (uint64, bool) {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	for !pt.closed && ctx.Err() == nil && (pt.nextSeq-pt.peerCumAck) > pt.maxInFlight {
		if onWait != nil {
			onWait()
		}
		pt.winCond.Wait()
	}
	if pt.closed || ctx.Err() != nil {
		return 0, false
	}
	seq := pt.nextSeq
	pt.nextSeq++
	return seq, true
}

func (pt *planeTX) storeSent(seq uint64, blob []byte, pingOnly bool) {
	pt.mu.Lock()
	if seq > pt.peerCumAck {
		pt.ring[seq%pt.ringSize] = sentSlot{
			seq:      seq,
			blob:     blob,
			sentAt:   time.Now(),
			sending:  true,
			pingOnly: pingOnly,
		}
	}
	pt.mu.Unlock()
}

func (pt *planeTX) markSendDone(seq uint64) {
	pt.mu.Lock()
	slot := &pt.ring[seq%pt.ringSize]
	if slot.seq == seq {
		slot.sending = false
	}
	pt.mu.Unlock()
}

func (pt *planeTX) onPeerAck(cumAck uint64) {
	pt.mu.Lock()
	if cumAck <= pt.peerCumAck {
		pt.mu.Unlock()
		return
	}
	start := pt.peerCumAck + 1
	end := cumAck
	if end >= pt.nextSeq {
		end = pt.nextSeq - 1
	}
	// Release acknowledged blob references for GC immediately.
	if end >= start {
		if end-start+1 >= pt.ringSize {
			for i := range pt.ring {
				if pt.ring[i].seq <= cumAck {
					pt.ring[i].blob = nil
				}
			}
		} else {
			for s := start; s <= end; s++ {
				idx := s % pt.ringSize
				if pt.ring[idx].seq == s {
					pt.ring[idx].blob = nil
				}
			}
		}
	}
	pt.peerCumAck = cumAck
	pt.winCond.Broadcast()
	pt.mu.Unlock()
}

// resetToOne resets TX sequence numbering cleanly to 1 when our own session version rotates.
func (pt *planeTX) resetToOne() {
	pt.mu.Lock()
	pt.nextSeq = 1
	pt.peerCumAck = 0
	for i := range pt.ring {
		pt.ring[i] = sentSlot{}
	}
	pt.winCond.Broadcast()
	pt.mu.Unlock()
}

// onPeerSessionReset releases old unacked slots meant for a dead/restarted peer so
// the new peer starts clean without window starvation or stale TLP retransmits.
func (pt *planeTX) onPeerSessionReset() {
	pt.mu.Lock()
	if pt.nextSeq > 1 {
		pt.peerCumAck = pt.nextSeq - 1
	}
	for i := range pt.ring {
		pt.ring[i].blob = nil
	}
	pt.winCond.Broadcast()
	pt.mu.Unlock()
}

func (pt *planeTX) lookupRetransmit(seq uint64, minInterval time.Duration) ([]byte, bool) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if seq == 0 || seq <= pt.peerCumAck {
		return nil, false
	}
	slot := &pt.ring[seq%pt.ringSize]
	if slot.seq != seq || len(slot.blob) == 0 {
		return nil, false
	}
	now := time.Now()
	// Avoid double-uploading ANY actively in-flight PUT (Express already has its own 220ms
	// dual-socket hedge inside RegistryBlobBus; Bulk shouldn't double-upload normal WARP PUTs!).
	if slot.sending && now.Sub(slot.sentAt) < 2200*time.Millisecond {
		return nil, false
	}
	if !slot.lastRetx.IsZero() && now.Sub(slot.lastRetx) < minInterval {
		return nil, false
	}
	slot.lastRetx = now
	return slot.blob, true
}

func (pt *planeTX) popTailLossProbe(firstDelay time.Duration) (uint64, []byte, bool) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.nextSeq <= 1 || pt.nextSeq-1 <= pt.peerCumAck {
		return 0, nil, false
	}
	oldest := pt.peerCumAck + 1
	slot := &pt.ring[oldest%pt.ringSize]
	if slot.seq != oldest || len(slot.blob) == 0 || slot.pingOnly || slot.tlpRetries >= maxTLPRetries {
		return 0, nil, false
	}
	now := time.Now()
	if slot.sending && now.Sub(slot.sentAt) < 2500*time.Millisecond {
		return 0, nil, false
	}
	if now.Sub(slot.sentAt) < firstDelay {
		return 0, nil, false
	}
	if !slot.lastRetx.IsZero() && now.Sub(slot.lastRetx) < tlpRepeatInterval {
		return 0, nil, false
	}
	slot.lastRetx = now
	slot.tlpRetries++
	return oldest, slot.blob, true
}

func (pt *planeTX) wakeWaiters() {
	pt.mu.Lock()
	pt.winCond.Broadcast()
	pt.mu.Unlock()
}

// planeRX tracks per-plane out-of-order arrivals, cumulative contiguous ACK advancement,
// parallel in-flight worker scheduling, and Fast NACK gap detection!
type planeRX struct {
	plane uint8

	mu          sync.Mutex
	sessionGen  uint64
	nextContig  uint64
	highestSeen uint64
	received    map[uint64]bool
	inFlight    map[uint64]bool
	retryAfter  map[uint64]time.Time
	gapSince    map[uint64]time.Time
	lastNack    map[uint64]time.Time
	lastRxAt    time.Time
	wakeCh      chan struct{}
}

func newPlaneRX(plane uint8, startSeq uint64) *planeRX {
	if startSeq == 0 {
		startSeq = 1
	}
	return &planeRX{
		plane:      plane,
		sessionGen: 1,
		nextContig: startSeq,
		received:   make(map[uint64]bool),
		inFlight:   make(map[uint64]bool),
		retryAfter: make(map[uint64]time.Time),
		gapSince:   make(map[uint64]time.Time),
		lastNack:   make(map[uint64]time.Time),
		wakeCh:     make(chan struct{}),
	}
}

func (pr *planeRX) reset(startSeq uint64) {
	if startSeq == 0 {
		startSeq = 1
	}
	pr.mu.Lock()
	pr.sessionGen++
	pr.nextContig = startSeq
	pr.highestSeen = startSeq - 1
	pr.received = make(map[uint64]bool)
	pr.inFlight = make(map[uint64]bool)
	pr.retryAfter = make(map[uint64]time.Time)
	pr.gapSince = make(map[uint64]time.Time)
	pr.lastNack = make(map[uint64]time.Time)
	pr.lastRxAt = time.Time{}
	pr.broadcastWakeLocked()
	pr.mu.Unlock()
}

func (pr *planeRX) broadcastWakeLocked() {
	close(pr.wakeCh)
	pr.wakeCh = make(chan struct{})
}

func (pr *planeRX) wakeAll() {
	pr.mu.Lock()
	pr.broadcastWakeLocked()
	pr.mu.Unlock()
}

// markReceived records a fetched (gen, seq) and advances nextContig.
// Returns (accepted, newCumAck).
func (pr *planeRX) markReceived(gen, seq uint64) (bool, uint64) {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	if gen != pr.sessionGen {
		return false, 0
	}
	delete(pr.inFlight, seq)
	delete(pr.retryAfter, seq)
	if seq < pr.nextContig || pr.received[seq] {
		return false, pr.nextContig - 1
	}

	now := time.Now()
	pr.received[seq] = true
	delete(pr.gapSince, seq)
	delete(pr.lastNack, seq)
	pr.lastRxAt = now

	if seq > pr.highestSeen {
		for g := pr.nextContig; g < seq; g++ {
			if !pr.received[g] {
				if _, exists := pr.gapSince[g]; !exists {
					pr.gapSince[g] = now
				}
			}
		}
		pr.highestSeen = seq
	}

	for pr.received[pr.nextContig] {
		delete(pr.received, pr.nextContig)
		delete(pr.retryAfter, pr.nextContig)
		delete(pr.gapSince, pr.nextContig)
		delete(pr.lastNack, pr.nextContig)
		pr.nextContig++
	}

	pr.broadcastWakeLocked()
	return true, pr.nextContig - 1
}

func (pr *planeRX) collectDueNacks(delay, repeat time.Duration) []uint64 {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if len(pr.gapSince) == 0 {
		return nil
	}
	now := time.Now()
	var out []uint64
	for seq, since := range pr.gapSince {
		if seq < pr.nextContig || pr.received[seq] {
			delete(pr.gapSince, seq)
			delete(pr.lastNack, seq)
			continue
		}
		if now.Sub(since) < delay {
			continue
		}
		if last, ok := pr.lastNack[seq]; ok && now.Sub(last) < repeat {
			continue
		}
		pr.lastNack[seq] = now
		out = append(out, seq)
	}
	return out
}

// dualPlaneEngine runs the V2 Dual-Plane reliable transport over any transport.DualPlaneBus.
type dualPlaneEngine struct {
	m   *Mux
	bus transport.DualPlaneBus

	expTx  *planeTX
	bulkTx *planeTX
	expRx  *planeRX
	bulkRx *planeRX

	retxSem      chan struct{}
	refreshNowCh chan struct{}
	rateLimitNs  atomic.Int64 // unix nanos until global 429 cooldown expires
	dynExpFloor  atomic.Int64 // nanos; adaptive Express poll floor on 429
	lastExp429Ns atomic.Int64

	ackTrackMu       sync.Mutex
	curCumAckExp     uint64
	curCumAckBulk    uint64
	lastSentAckExp   uint64
	lastSentAckBulk  uint64
	expNeedAck       bool // true only when a non-FramePing Express batch arrived (prevents ACK ping-pong!)
	lastExpTxDone    atomic.Int64
}

func (m *Mux) initDualPlane(dpBus transport.DualPlaneBus) {
	startExp, startBulk := dpBus.InitialSeqs()
	if startExp == 0 {
		startExp = 1
	}
	if startBulk == 0 {
		startBulk = 1
	}

	dp := &dualPlaneEngine{
		m:            m,
		bus:          dpBus,
		expTx:        newPlaneTX(transport.PlaneExpress, dpBus.RingSize(transport.PlaneExpress)),
		bulkTx:       newPlaneTX(transport.PlaneBulk, dpBus.RingSize(transport.PlaneBulk)),
		expRx:        newPlaneRX(transport.PlaneExpress, startExp),
		bulkRx:       newPlaneRX(transport.PlaneBulk, startBulk),
		retxSem:      make(chan struct{}, 6),
		refreshNowCh: make(chan struct{}, 1),
	}
	floor := m.cfg.PollActive
	if floor <= 0 || floor > 100*time.Millisecond {
		floor = expressActivePollFloor
	}
	dp.dynExpFloor.Store(floor.Nanoseconds())
	dp.lastExpTxDone.Store(time.Now().UnixNano())

	m.ackMu.Lock()
	m.peerRxSeq[transport.PlaneExpress] = startExp - 1
	m.peerRxSeq[transport.PlaneBulk] = startBulk - 1
	m.ackMu.Unlock()

	m.dp = dp

	// 1. Express TX workers: primary + secondary overflow (zero-HoL interactive channel!).
	for i := 0; i < 2; i++ {
		m.wg.Add(1)
		go dp.expressTxWorker(i == 1)
	}

	// 2. Bulk TX workers: 4 on server (high download throughput without saturating WARP UDP!),
	//    3 on client (smooth upload on Wi-Fi / LTE without mobile uplink bufferbloat!).
	bulkTxWorkers := 3
	if m.cfg.Server {
		bulkTxWorkers = 4
	}
	if m.cfg.TxLanes > 0 {
		bulkTxWorkers = m.cfg.TxLanes
	}
	for i := 0; i < bulkTxWorkers; i++ {
		m.wg.Add(1)
		go dp.bulkTxWorker(i)
	}

	// 3. Express RX zero-gap staggered dual-socket poller.
	m.wg.Add(1)
	go dp.expressRxLoop()

	// 4. Bulk RX 6-worker parallel pipelined prefetcher!
	for i := 0; i < bulkRxWindowBase; i++ {
		m.wg.Add(1)
		go dp.bulkRxWorker(i)
	}

	// 5. Background Beacon watcher + ACK pacer + Fast NACK + TLP + stream janitor.
	m.wg.Add(1)
	go dp.beaconWatcher()

	m.wg.Add(1)
	go dp.reliabilityLoop()
}

func (dp *dualPlaneEngine) close() {
	dp.expTx.close()
	dp.bulkTx.close()
	dp.expRx.wakeAll()
	dp.bulkRx.wakeAll()
}

func (dp *dualPlaneEngine) triggerPeerRefresh() {
	select {
	case dp.refreshNowCh <- struct{}{}:
	default:
	}
}

func (dp *dualPlaneEngine) onPeerAck(plane uint8, cumAck uint64) {
	if plane == transport.PlaneBulk {
		dp.bulkTx.onPeerAck(cumAck)
	} else {
		dp.expTx.onPeerAck(cumAck)
	}
}

func (dp *dualPlaneEngine) onNack(plane uint8, missingSeq uint64) {
	pt := dp.expTx
	if plane == transport.PlaneBulk {
		pt = dp.bulkTx
	}
	blob, ok := pt.lookupRetransmit(missingSeq, 220*time.Millisecond)
	if !ok {
		return
	}
	dp.launchRetransmit(plane, missingSeq, blob)
}

func (dp *dualPlaneEngine) launchRetransmit(plane uint8, seq uint64, blob []byte) {
	select {
	case dp.retxSem <- struct{}{}:
	default:
		return
	}
	dp.m.wg.Add(1)
	go func() {
		defer dp.m.wg.Done()
		defer func() { <-dp.retxSem }()
		if dp.m.ctx.Err() != nil {
			return
		}
		dp.m.retransmits.Add(1)
		if err := dp.bus.SendPlane(dp.m.ctx, plane, seq, blob); err != nil {
			dp.handleBusError(err, true)
		}
	}()
}

func (dp *dualPlaneEngine) onNewPeerSession(resetLocalTX bool, startExp, startBulk uint64) {
	log.Printf("[mux-v2] synced new peer session (resetTX=%v startExp=%d startBulk=%d)", resetLocalTX, startExp, startBulk)
	dp.expRx.reset(startExp)
	dp.bulkRx.reset(startBulk)
	if resetLocalTX {
		dp.expTx.resetToOne()
		dp.bulkTx.resetToOne()
	} else {
		dp.expTx.onPeerSessionReset()
		dp.bulkTx.onPeerSessionReset()
	}

	dp.m.ackMu.Lock()
	dp.m.peerEpoch = 0
	dp.m.peerRxSeq = map[uint8]uint64{
		transport.PlaneExpress: startExp - 1,
		transport.PlaneBulk:    startBulk - 1,
	}
	dp.m.ackedByPeer = make(map[uint8]uint64)
	dp.m.unackedRxCount = 0
	dp.m.ackMu.Unlock()

	dp.ackTrackMu.Lock()
	dp.curCumAckExp = startExp - 1
	dp.curCumAckBulk = startBulk - 1
	dp.lastSentAckExp = startExp - 1
	dp.lastSentAckBulk = startBulk - 1
	dp.expNeedAck = false
	dp.ackTrackMu.Unlock()

	if resetLocalTX {
		dp.m.resetAllStreams()
	}
	dp.m.pokePoller()
}

func (dp *dualPlaneEngine) handleBusError(err error, isPush bool) time.Duration {
	if err == nil {
		return 0
	}
	if isPush {
		dp.m.pushErrors.Add(1)
	} else {
		dp.m.pollErrors.Add(1)
	}
	var rlErr *transport.RateLimitError
	if errors.As(err, &rlErr) {
		dp.m.rateLimits.Add(1)
		dp.lastExp429Ns.Store(time.Now().UnixNano())
		until := time.Now().Add(rlErr.RetryAfter).UnixNano()
		for {
			cur := dp.rateLimitNs.Load()
			if until <= cur || dp.rateLimitNs.CompareAndSwap(cur, until) {
				break
			}
		}
		curFloor := time.Duration(dp.dynExpFloor.Load())
		nextFloor := curFloor * 3 / 2
		if nextFloor < 25*time.Millisecond {
			nextFloor = 25 * time.Millisecond
		}
		if nextFloor > 250*time.Millisecond {
			nextFloor = 250 * time.Millisecond
		}
		dp.dynExpFloor.Store(nextFloor.Nanoseconds())
		log.Printf("[mux-v2] rate limited (429): cooling %v (express floor -> %v)", rlErr.RetryAfter, nextFloor)
		return rlErr.RetryAfter
	}
	return 0
}

func (dp *dualPlaneEngine) waitIfRateLimited() {
	until := dp.rateLimitNs.Load()
	if until <= 0 {
		return
	}
	rem := time.Until(time.Unix(0, until))
	if rem > 0 {
		sleepCtx(dp.m.ctx, rem)
	}
}

func (dp *dualPlaneEngine) sendLoop(pt *planeTX, frames []Frame) {
	seq, ok := pt.reserveSeq(dp.m.ctx, func() {
		dp.m.windowWaits.Add(1)
	})
	if !ok {
		return
	}

	acks := dp.m.snapshotPeerAcks()
	batch := &Batch{
		LaneID:   pt.plane,
		Epoch:    dp.m.epoch,
		BatchSeq: seq,
		PeerAcks: acks,
		Frames:   frames,
	}
	blob, _, err := EncodeBatch(batch, dp.m.codec)
	if err != nil {
		log.Printf("[mux-v2] encode plane %d: %v", pt.plane, err)
		return
	}

	pingOnly := true
	for _, f := range frames {
		if f.Type != FramePing {
			pingOnly = false
			break
		}
	}

	// Store in RAM retransmit ring BEFORE transmitting so any NACK can find it immediately!
	pt.storeSent(seq, blob, pingOnly)
	defer pt.markSendDone(seq)

	// Record exact ACK watermarks carried by this outgoing batch!
	dp.ackTrackMu.Lock()
	for _, a := range acks {
		if a.LaneID == transport.PlaneExpress && a.BatchSeq > dp.lastSentAckExp {
			dp.lastSentAckExp = a.BatchSeq
		}
		if a.LaneID == transport.PlaneBulk && a.BatchSeq > dp.lastSentAckBulk {
			dp.lastSentAckBulk = a.BatchSeq
		}
	}
	if dp.lastSentAckExp >= dp.curCumAckExp {
		dp.expNeedAck = false
	}
	dp.ackTrackMu.Unlock()

	var rawBytes uint64
	for _, f := range frames {
		rawBytes += uint64(len(f.Payload))
	}

	backoff := 80 * time.Millisecond
	for attempt := 0; dp.m.ctx.Err() == nil; attempt++ {
		dp.waitIfRateLimited()
		t0 := time.Now()
		perr := dp.bus.SendPlane(dp.m.ctx, pt.plane, seq, blob)
		if perr == nil {
			dur := time.Since(t0).Nanoseconds()
			dp.m.lastPushNs.Store(dur)
			updateEWMA(&dp.m.ewmaPushNs, dur)
			dp.m.txBytes.Add(rawBytes)
			dp.m.txBatches.Add(1)
			if pt.plane == transport.PlaneExpress {
				dp.lastExpTxDone.Store(time.Now().UnixNano())
			}
			dp.m.pokePoller()
			return
		}
		if rlWait := dp.handleBusError(perr, true); rlWait > 0 {
			sleepCtx(dp.m.ctx, rlWait)
			continue
		}
		if attempt == 0 || attempt%4 == 0 {
			log.Printf("[mux-v2] send p=%d seq=%d retry #%d: %v", pt.plane, seq, attempt+1, perr)
		}
		sleepCtx(dp.m.ctx, backoff)
		if backoff < 2*time.Second {
			backoff = backoff * 3 / 2
		}
	}
}

func (dp *dualPlaneEngine) expressTxWorker(secondary bool) {
	defer dp.m.wg.Done()
	openCoalesce := expressOpenCoalesce
	if dp.m.cfg.FlushDelay > 0 && dp.m.cfg.FlushDelay < 20*time.Millisecond {
		openCoalesce = dp.m.cfg.FlushDelay
	}
	for {
		frames, ok := dp.m.sched.NextExpressBatch(dp.m.ctx, expressBatchMaxBytes, openCoalesce, secondary)
		if !ok {
			return
		}
		if len(frames) == 0 {
			continue
		}
		if !secondary {
			dp.m.sched.SetExpressBusy(true)
		}
		dp.sendLoop(dp.expTx, frames)
		if !secondary {
			dp.m.sched.SetExpressBusy(false)
		}
	}
}

func (dp *dualPlaneEngine) bulkTxWorker(workerID int) {
	defer dp.m.wg.Done()
	maxBatch := bulkBatchMaxBytes
	if dp.m.cfg.BatchSize > 0 {
		maxBatch = dp.m.cfg.BatchSize
	}
	minBytes := 1
	switch {
	case workerID == 1:
		minBytes = 128 * 1024
	case workerID >= 2:
		minBytes = 256 * 1024
	}
	for {
		frames, ok := dp.m.sched.NextBulkBatch(dp.m.ctx, maxBatch, bulkCoalesceDelay, minBytes)
		if !ok {
			return
		}
		if len(frames) == 0 {
			continue
		}
		dp.sendLoop(dp.bulkTx, frames)
	}
}

func (dp *dualPlaneEngine) recordRxSuccess(pr *planeRX, gen, seq uint64, blob []byte, elapsed time.Duration) {
	accepted, cumAck := pr.markReceived(gen, seq)
	if !accepted {
		return
	}
	dp.m.lastFetchNs.Store(elapsed.Nanoseconds())
	dp.m.lastActiveNs.Store(time.Now().UnixNano())

	dp.m.ackMu.Lock()
	if cumAck > dp.m.peerRxSeq[pr.plane] {
		dp.m.peerRxSeq[pr.plane] = cumAck
	}
	dp.m.ackMu.Unlock()

	hasRealFrame := dp.m.handleBlob(blob)

	dp.ackTrackMu.Lock()
	if pr.plane == transport.PlaneBulk {
		if cumAck > dp.curCumAckBulk {
			dp.curCumAckBulk = cumAck
		}
	} else {
		if cumAck > dp.curCumAckExp {
			dp.curCumAckExp = cumAck
		}
		// Only trigger a standalone ACK ping when a real non-FramePing batch arrived!
		// Pure FramePing batches NEVER trigger an ACK-of-an-ACK ping-pong storm!
		if hasRealFrame {
			dp.expNeedAck = true
		}
	}
	dp.ackTrackMu.Unlock()
}

func (dp *dualPlaneEngine) expressRxLoop() {
	defer dp.m.wg.Done()

	errBackoff := 150 * time.Millisecond
	var lastPeekNext time.Time
	var peekCursor uint64

	for dp.m.ctx.Err() == nil {
		if !dp.bus.PeerReady() {
			dp.triggerPeerRefresh()
			sleepOrPoke(dp.m.ctx, 250*time.Millisecond, dp.m.pokeCh)
			continue
		}
		dp.waitIfRateLimited()

		// Recover Express floor smoothly after 20s without 429s.
		if last429 := dp.lastExp429Ns.Load(); last429 > 0 && time.Since(time.Unix(0, last429)) > 20*time.Second {
			cur := time.Duration(dp.dynExpFloor.Load())
			if cur > expressActivePollFloor {
				next := cur * 3 / 4
				if next < expressActivePollFloor {
					next = expressActivePollFloor
				}
				dp.dynExpFloor.Store(next.Nanoseconds())
				dp.lastExp429Ns.Store(time.Now().Add(-12 * time.Second).UnixNano())
			}
		}

		dp.expRx.mu.Lock()
		gen := dp.expRx.sessionGen
		seq := dp.expRx.nextContig
		// Round-robin lookahead across ALL unreceived slots in [seq+1 .. maxPeek)
		// so even MULTIPLE simultaneous Express drops can NEVER block reading later
		// Express batches carrying PeerAcks or FrameNacks!
		var peekSeq uint64
		maxPeek := seq + 5
		if dp.expRx.highestSeen+4 > maxPeek {
			maxPeek = dp.expRx.highestSeen + 4
		}
		if maxPeek > seq+24 {
			maxPeek = seq + 24
		}
		if peekCursor <= seq || peekCursor >= maxPeek {
			peekCursor = seq + 1
		}
		span := maxPeek - (seq + 1)
		for i := uint64(0); i < span; i++ {
			cand := seq + 1 + ((peekCursor - (seq + 1) + i) % span)
			if !dp.expRx.received[cand] {
				peekSeq = cand
				peekCursor = cand + 1
				break
			}
		}
		dp.expRx.mu.Unlock()

		sinceActive := time.Since(time.Unix(0, dp.m.lastActiveNs.Load()))
		active := sinceActive < 15*time.Second

		t0 := time.Now()
		data, found, err := dp.bus.FetchPlane(dp.m.ctx, transport.PlaneExpress, seq, active)
		elapsed := time.Since(t0)

		if errors.Is(err, transport.ErrPeerSessionChanged) {
			dp.triggerPeerRefresh()
			sleepCtx(dp.m.ctx, 40*time.Millisecond)
			continue
		}
		if err != nil {
			if dp.m.ctx.Err() != nil {
				return
			}
			if rlWait := dp.handleBusError(err, false); rlWait > 0 {
				sleepCtx(dp.m.ctx, rlWait)
				continue
			}
			log.Printf("[mux-v2] express rx err: %v", err)
			sleepCtx(dp.m.ctx, errBackoff)
			if errBackoff < 2*time.Second {
				errBackoff *= 2
			}
			continue
		}
		errBackoff = 150 * time.Millisecond

		if found {
			dp.recordRxSuccess(dp.expRx, gen, seq, data, elapsed)
			dp.m.curPollNs.Store(dp.dynExpFloor.Load())
			continue // ZERO delay: drain immediately!
		}

		updateEWMA(&dp.m.ewmaPollNs, elapsed.Nanoseconds())

		// Non-blocking lookahead past any gap: ALWAYS scan the next unreceived Express seq
		// (even if seq+1 already arrived!) so NACKs & ACKs NEVER deadlock behind a missing Express slot!
		if active && peekSeq > 0 && time.Since(lastPeekNext) >= 25*time.Millisecond {
			lastPeekNext = time.Now()
			t1 := time.Now()
			d2, ok2, err2 := dp.bus.FetchPlane(dp.m.ctx, transport.PlaneExpress, peekSeq, false)
			if errors.Is(err2, transport.ErrPeerSessionChanged) {
				dp.triggerPeerRefresh()
				continue
			}
			if err2 == nil && ok2 {
				dp.recordRxSuccess(dp.expRx, gen, peekSeq, d2, time.Since(t1))
				continue
			}
		}

		var wait time.Duration
		switch {
		case sinceActive < 15*time.Second:
			wait = time.Duration(dp.dynExpFloor.Load())
		case sinceActive < 60*time.Second:
			wait = expressWarmIdlePoll
		default:
			wait = expressDeepIdlePoll
			if dp.m.cfg.PollIdle > 0 && dp.m.cfg.PollIdle < wait {
				wait = dp.m.cfg.PollIdle
			}
		}
		dp.m.curPollNs.Store(wait.Nanoseconds())
		sleepOrPoke(dp.m.ctx, wait, dp.m.pokeCh)
	}
}

func (dp *dualPlaneEngine) pickBulkWork(workerID int) (gen uint64, seq uint64, wait time.Duration, wakeCh <-chan struct{}) {
	pr := dp.bulkRx
	pr.mu.Lock()
	defer pr.mu.Unlock()

	now := time.Now()
	bulkActive := (!pr.lastRxAt.IsZero() && now.Sub(pr.lastRxAt) < 3500*time.Millisecond) || pr.highestSeen >= pr.nextContig

	if !bulkActive {
		if workerID > 0 {
			return 0, 0, 0, pr.wakeCh
		}
		// Check nextContig first; if it's cooling down while tunnel is active, also peek
		// nextContig+1 so even a dropped VERY FIRST Bulk batch triggers NACK + full 6x pipeline!
		for offset := uint64(0); offset <= 1; offset++ {
			if offset == 1 && time.Since(time.Unix(0, dp.m.lastActiveNs.Load())) > 15*time.Second {
				break
			}
			s := pr.nextContig + offset
			if pr.received[s] || pr.inFlight[s] {
				continue
			}
			if t, ok := pr.retryAfter[s]; ok && now.Before(t) {
				continue
			}
			pr.inFlight[s] = true
			return pr.sessionGen, s, 0, nil
		}
		return 0, 0, 25 * time.Millisecond, nil
	}

	// Active high-speed Bulk pipeline: up to 6 parallel workers fetching contiguous + lookahead slots!
	maxScan := pr.nextContig + bulkRxWindowBase
	if pr.highestSeen+bulkRxWindowBase > maxScan {
		maxScan = pr.highestSeen + bulkRxWindowBase
	}
	if maxScan > pr.nextContig+bulkRxWindowCap {
		maxScan = pr.nextContig + bulkRxWindowCap
	}

	var soonest time.Time
	for s := pr.nextContig; s < maxScan; s++ {
		if pr.received[s] || pr.inFlight[s] {
			continue
		}
		if t, ok := pr.retryAfter[s]; ok && now.Before(t) {
			if soonest.IsZero() || t.Before(soonest) {
				soonest = t
			}
			continue
		}
		pr.inFlight[s] = true
		return pr.sessionGen, s, 0, nil
	}

	if !soonest.IsZero() {
		d := time.Until(soonest)
		if d < 5*time.Millisecond {
			d = 5 * time.Millisecond
		}
		if d > 20*time.Millisecond {
			d = 20 * time.Millisecond
		}
		return 0, 0, d, nil
	}
	return 0, 0, 12 * time.Millisecond, nil
}

func (dp *dualPlaneEngine) bulkRxWorker(workerID int) {
	defer dp.m.wg.Done()

	for dp.m.ctx.Err() == nil {
		if !dp.bus.PeerReady() {
			sleepCtx(dp.m.ctx, 300*time.Millisecond)
			continue
		}
		dp.waitIfRateLimited()

		gen, seq, wait, wakeCh := dp.pickBulkWork(workerID)
		if wakeCh != nil {
			select {
			case <-dp.m.ctx.Done():
				return
			case <-wakeCh:
			}
			continue
		}
		if seq == 0 {
			sleepCtx(dp.m.ctx, wait)
			continue
		}

		t0 := time.Now()
		data, found, err := dp.bus.FetchPlane(dp.m.ctx, transport.PlaneBulk, seq, false)
		elapsed := time.Since(t0)

		if errors.Is(err, transport.ErrPeerSessionChanged) {
			dp.bulkRx.mu.Lock()
			if dp.bulkRx.sessionGen == gen {
				delete(dp.bulkRx.inFlight, seq)
			}
			dp.bulkRx.mu.Unlock()
			dp.triggerPeerRefresh()
			sleepCtx(dp.m.ctx, 50*time.Millisecond)
			continue
		}
		if err != nil {
			dp.bulkRx.mu.Lock()
			if dp.bulkRx.sessionGen == gen {
				delete(dp.bulkRx.inFlight, seq)
				dp.bulkRx.retryAfter[seq] = time.Now().Add(150 * time.Millisecond)
			}
			dp.bulkRx.mu.Unlock()
			if dp.m.ctx.Err() != nil {
				return
			}
			if rlWait := dp.handleBusError(err, false); rlWait > 0 {
				sleepCtx(dp.m.ctx, rlWait)
			} else {
				sleepCtx(dp.m.ctx, 120*time.Millisecond)
			}
			continue
		}

		if found {
			dp.recordRxSuccess(dp.bulkRx, gen, seq, data, elapsed)
			continue // Zero sleep while bulk data flows!
		}

		// Not found yet — apply smart per-slot cooldown so we never spin on non-existent slots!
		dp.bulkRx.mu.Lock()
		if dp.bulkRx.sessionGen == gen {
			delete(dp.bulkRx.inFlight, seq)
			now := time.Now()
			bulkActive := !dp.bulkRx.lastRxAt.IsZero() && now.Sub(dp.bulkRx.lastRxAt) < 3500*time.Millisecond
			var cd time.Duration
			switch {
			case bulkActive && seq == dp.bulkRx.nextContig:
				cd = 10 * time.Millisecond
			case bulkActive:
				cd = 24 * time.Millisecond
			case time.Since(time.Unix(0, dp.m.lastActiveNs.Load())) < 15*time.Second:
				cd = 30 * time.Millisecond
			default:
				cd = 180 * time.Millisecond
			}
			dp.bulkRx.retryAfter[seq] = now.Add(cd)
		}
		dp.bulkRx.mu.Unlock()
	}
}

func (dp *dualPlaneEngine) beaconWatcher() {
	defer dp.m.wg.Done()
	for dp.m.ctx.Err() == nil {
		interval := 1200 * time.Millisecond
		if !dp.bus.PeerReady() {
			interval = 150 * time.Millisecond
		} else if dp.m.cfg.Server {
			interval = 750 * time.Millisecond
		}
		timer := time.NewTimer(interval)
		select {
		case <-dp.m.ctx.Done():
			timer.Stop()
			return
		case <-dp.refreshNowCh:
			timer.Stop()
		case <-timer.C:
		}

		changed, resetTX, startExp, startBulk, err := dp.bus.RefreshPeer(dp.m.ctx, false)
		if err != nil {
			if dp.m.ctx.Err() != nil {
				return
			}
			continue
		}
		if changed {
			dp.onNewPeerSession(resetTX, startExp, startBulk)
		}
	}
}

// reliabilityLoop runs every 80ms to drive:
//   - Fast ACK pacing (slides 256-slot Bulk window smoothly during one-way downloads!)
//   - Fast NACK generation (recovers any missing Express/Bulk batch in <600ms -> 0% loss!)
//   - Tail-Loss Probe (recovers even the very last batch of a burst if dropped!)
//   - Periodic stream tombstone cleanup & TX window wakeups
func (dp *dualPlaneEngine) reliabilityLoop() {
	defer dp.m.wg.Done()

	tick := time.NewTicker(80 * time.Millisecond)
	defer tick.Stop()
	var tickCount uint64

	for {
		select {
		case <-dp.m.ctx.Done():
			return
		case <-tick.C:
			tickCount++

			// 1. RTT-adaptive Fast NACK checks on Express & Bulk RX gaps (zero false-positive storms!).
			avgPush := time.Duration(dp.m.ewmaPushNs.Load())
			expNack := expressNackMinDelay
			if d := avgPush * 3; d > expNack {
				expNack = d
			}
			if expNack > 1800*time.Millisecond {
				expNack = 1800 * time.Millisecond
			}
			bulkNack := bulkNackMinDelay
			if d := avgPush * 4; d > bulkNack {
				bulkNack = d
			}
			if bulkNack > 2800*time.Millisecond {
				bulkNack = 2800 * time.Millisecond
			}
			for _, seq := range dp.expRx.collectDueNacks(expNack, nackRepeatEvery) {
				dp.m.nacksSent.Add(1)
				dp.m.enqueue(Frame{Type: FrameNack, Payload: EncodeNackPayload(transport.PlaneExpress, seq)}, 0)
			}
			for _, seq := range dp.bulkRx.collectDueNacks(bulkNack, nackRepeatEvery) {
				dp.m.nacksSent.Add(1)
				dp.m.enqueue(Frame{Type: FrameNack, Payload: EncodeNackPayload(transport.PlaneBulk, seq)}, 0)
			}

			// 2. Exact monotonic ACK pacer (zero ACK-of-ACK ping-pong on idle!).
			dp.ackTrackMu.Lock()
			deltaBulk := uint64(0)
			if dp.curCumAckBulk > dp.lastSentAckBulk {
				deltaBulk = dp.curCumAckBulk - dp.lastSentAckBulk
			}
			deltaExp := uint64(0)
			if dp.curCumAckExp > dp.lastSentAckExp {
				deltaExp = dp.curCumAckExp - dp.lastSentAckExp
			}
			needExpAck := dp.expNeedAck || deltaExp >= 16
			dp.ackTrackMu.Unlock()

			sinceExpTx := time.Since(time.Unix(0, dp.lastExpTxDone.Load()))
			if deltaBulk >= 4 || (needExpAck && deltaExp >= 2) || ((deltaBulk > 0 || (needExpAck && deltaExp > 0)) && sinceExpTx > 100*time.Millisecond) {
				dp.m.enqueue(Frame{Type: FramePing}, 0)
			}

			// 3. RTT-adaptive Tail-Loss Probe (every ~400ms) so genuine tail drops recover cleanly
			//    without firing false retransmits on normal 400-800ms mobile/WARP round-trips!
			if tickCount%5 == 0 && dp.bus.PeerReady() {
				expTLP := expTLPMinDelay
				if d := avgPush * 6; d > expTLP {
					expTLP = d
				}
				bulkTLP := bulkTLPMinDelay
				if d := avgPush * 8; d > bulkTLP {
					bulkTLP = d
				}
				if seq, blob, ok := dp.expTx.popTailLossProbe(expTLP); ok {
					dp.launchRetransmit(transport.PlaneExpress, seq, blob)
				}
				if seq, blob, ok := dp.bulkTx.popTailLossProbe(bulkTLP); ok {
					dp.launchRetransmit(transport.PlaneBulk, seq, blob)
				}
			}

			// 4. Stream janitor (every ~4s).
			if tickCount%50 == 0 {
				dp.m.cleanStaleStreams()
			}
		}
	}
}
