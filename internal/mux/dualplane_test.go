package mux

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/transport"
)

type chaosSlot struct {
	ver  string
	seq  uint64
	data []byte
	read bool
}

type chaosHub struct {
	mu           sync.Mutex
	expRingSize  uint64
	bulkRingSize uint64
	// dir ("c2s"/"s2c") -> plane -> ring
	rings       map[string][2][]chaosSlot
	heads       map[string]string
	dropFirstN  map[string]bool // key "dir:plane:seq" -> already dropped once
	dropEvery   uint64          // silently drop first attempt every N batches (0 = no drop)
	rxDelay     time.Duration
	overwrites  atomic.Uint64
	droppedOnce atomic.Uint64
}

func newChaosHub(expSize, bulkSize, dropEvery uint64, rxDelay time.Duration) *chaosHub {
	return &chaosHub{
		expRingSize:  expSize,
		bulkRingSize: bulkSize,
		rings: map[string][2][]chaosSlot{
			"c2s": {make([]chaosSlot, expSize), make([]chaosSlot, bulkSize)},
			"s2c": {make([]chaosSlot, expSize), make([]chaosSlot, bulkSize)},
		},
		heads:      make(map[string]string),
		dropFirstN: make(map[string]bool),
		dropEvery:  dropEvery,
		rxDelay:    rxDelay,
	}
}

type chaosPeerBus struct {
	hub        *chaosHub
	txDir      string
	rxDir      string
	myVer      string
	mu         sync.Mutex
	peerVer    string
	startExp   uint64
	startBulk  uint64
	writeCount atomic.Uint64
}

func newChaosPeerBus(hub *chaosHub, server bool, sessionID int64) *chaosPeerBus {
	txDir, rxDir := "c2s", "s2c"
	if server {
		txDir, rxDir = "s2c", "c2s"
	}
	ver := fmt.Sprintf("%s-%d", txDir, sessionID)
	hub.mu.Lock()
	hub.heads[txDir] = ver
	peerVer := hub.heads[rxDir]
	hub.mu.Unlock()
	return &chaosPeerBus{
		hub:       hub,
		txDir:     txDir,
		rxDir:     rxDir,
		myVer:     ver,
		peerVer:   peerVer,
		startExp:  1,
		startBulk: 1,
	}
}

func (b *chaosPeerBus) Name() string               { return "chaos-dual-" + b.myVer }
func (b *chaosPeerBus) IsGit() bool                { return false }
func (b *chaosPeerBus) Close() error               { return nil }
func (b *chaosPeerBus) InitialSeqs() (uint64, uint64) { return b.startExp, b.startBulk }

func (b *chaosPeerBus) RingSize(plane uint8) uint64 {
	if plane == transport.PlaneBulk {
		return b.hub.bulkRingSize
	}
	return b.hub.expRingSize
}

func (b *chaosPeerBus) PeerReady() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.peerVer != ""
}

func (b *chaosPeerBus) Send(ctx context.Context, laneID uint8, batchSeq uint64, blob []byte, alreadyPacked bool, orphanHint bool) (bool, error) {
	return false, b.SendPlane(ctx, transport.PlaneExpress, batchSeq, blob)
}

func (b *chaosPeerBus) Poll(ctx context.Context) ([][]byte, error) { return nil, nil }

func (b *chaosPeerBus) SendPlane(ctx context.Context, plane uint8, seq uint64, blob []byte) error {
	b.hub.mu.Lock()
	defer b.hub.mu.Unlock()

	// Simulate silent packet loss on first transmission every dropEvery writes!
	// Because the caller gets nil error, ONLY Fast NACK or TLP can detect and recover it!
	key := fmt.Sprintf("%s:%d:%d", b.txDir, plane, seq)
	if b.hub.dropEvery > 0 && !b.hub.dropFirstN[key] && (b.writeCount.Add(1)%b.hub.dropEvery == 0) {
		b.hub.dropFirstN[key] = true
		b.hub.droppedOnce.Add(1)
		return nil // Silent drop!
	}

	ring := b.hub.rings[b.txDir][plane]
	idx := seq % uint64(len(ring))
	prev := ring[idx]
	if prev.ver == b.myVer && prev.seq != 0 && prev.seq != seq && !prev.read {
		b.hub.overwrites.Add(1)
	}
	cp := make([]byte, len(blob))
	copy(cp, blob)
	ring[idx] = chaosSlot{ver: b.myVer, seq: seq, data: cp, read: false}
	return nil
}

func (b *chaosPeerBus) FetchPlane(ctx context.Context, plane uint8, seq uint64, hedged bool) ([]byte, bool, error) {
	if b.hub.rxDelay > 0 && plane == transport.PlaneBulk {
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(b.hub.rxDelay):
		}
	}
	b.mu.Lock()
	peerVer := b.peerVer
	b.mu.Unlock()
	if peerVer == "" {
		return nil, false, nil
	}

	b.hub.mu.Lock()
	defer b.hub.mu.Unlock()
	ring := b.hub.rings[b.rxDir][plane]
	idx := seq % uint64(len(ring))
	slot := &ring[idx]
	if slot.ver == "" {
		return nil, false, nil
	}
	if slot.ver != peerVer {
		if b.hub.heads[b.rxDir] != peerVer {
			return nil, false, transport.ErrPeerSessionChanged
		}
		return nil, false, nil
	}
	if slot.seq != seq {
		return nil, false, nil
	}
	slot.read = true
	cp := make([]byte, len(slot.data))
	copy(cp, slot.data)
	return cp, true, nil
}

func (b *chaosPeerBus) RefreshPeer(ctx context.Context, initial bool) (bool, bool, uint64, uint64, error) {
	b.hub.mu.Lock()
	head := b.hub.heads[b.rxDir]
	b.hub.mu.Unlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	if head == "" || head == b.peerVer {
		return false, false, 0, 0, nil
	}
	b.peerVer = head
	return true, false, 1, 1, nil
}

func startEchoUpstream(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo listen: %v", err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()
	return ln.Addr().String(), func() { _ = ln.Close() }
}

func TestDualPlaneChaosPacketLossAndNackRecovery(t *testing.T) {
	echoAddr, stopEcho := startEchoUpstream(t)
	defer stopEcho()

	// Drop 1 out of every 5 first-attempt writes SILENTLY (20% silent packet loss!)
	hub := newChaosHub(64, 128, 5, 0)
	srvBus := newChaosPeerBus(hub, true, 1000)
	cliBus := newChaosPeerBus(hub, false, 2000)

	enc, err := codec.New("chaos-v2-secret")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	srvMux, err := NewWithBus(ctx, srvBus, enc, Config{Server: true, BatchSize: 64 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := NewWithBus(ctx, cliBus, enc, Config{Server: false, BatchSize: 64 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer cliMux.Close()

	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("CHAOS DIAG srv expTx(next=%d ack=%d) bulkTx(next=%d ack=%d) expRx(next=%d high=%d) bulkRx(next=%d high=%d) | cli expTx(next=%d ack=%d) bulkTx(next=%d ack=%d) expRx(next=%d high=%d) bulkRx(next=%d high=%d) | nack=%d/%d retx=%d/%d dropped=%d",
				srvMux.dp.expTx.nextSeq, srvMux.dp.expTx.peerCumAck, srvMux.dp.bulkTx.nextSeq, srvMux.dp.bulkTx.peerCumAck,
				srvMux.dp.expRx.nextContig, srvMux.dp.expRx.highestSeen, srvMux.dp.bulkRx.nextContig, srvMux.dp.bulkRx.highestSeen,
				cliMux.dp.expTx.nextSeq, cliMux.dp.expTx.peerCumAck, cliMux.dp.bulkTx.nextSeq, cliMux.dp.bulkTx.peerCumAck,
				cliMux.dp.expRx.nextContig, cliMux.dp.expRx.highestSeen, cliMux.dp.bulkRx.nextContig, cliMux.dp.bulkRx.highestSeen,
				srvMux.Stats().NacksSent, cliMux.Stats().NacksSent, srvMux.Stats().Retransmits, cliMux.Stats().Retransmits, hub.droppedOnce.Load())
		}
	})

	// Run 8 concurrent bulk streams (512 KB each = 4 MB round-trip) + 12 interactive pings!
	var wg sync.WaitGroup
	errCh := make(chan error, 32)

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := make([]byte, 512*1024)
			_, _ = rand.Read(payload)
			wantSum := sha256.Sum256(payload)

			s := cliMux.Open(echoAddr)
			defer func() { s.SendDone(); s.RecvDone() }()

			go func() {
				_, _ = s.Write(payload)
				_ = s.CloseWrite()
			}()

			got, rerr := io.ReadAll(s)
			if rerr != nil {
				errCh <- fmt.Errorf("bulk stream %d read: %w", id, rerr)
				return
			}
			gotSum := sha256.Sum256(got)
			if gotSum != wantSum {
				errCh <- fmt.Errorf("bulk stream %d checksum mismatch (got %d bytes want %d)", id, len(got), len(payload))
			}
		}(i)
	}

	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			msg := []byte(fmt.Sprintf("interactive-ping-%02d", id))
			s := cliMux.Open(echoAddr)
			defer func() { s.SendDone(); s.RecvDone() }()
			if _, werr := s.Write(msg); werr != nil {
				errCh <- fmt.Errorf("ping %d write: %w", id, werr)
				return
			}
			_ = s.CloseWrite()
			got, rerr := io.ReadAll(s)
			if rerr != nil || !bytes.Equal(got, msg) {
				errCh <- fmt.Errorf("ping %d mismatch: got=%q err=%v", id, string(got), rerr)
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	cs := cliMux.Stats()
	ss := srvMux.Stats()
	t.Logf("CHAOS 20%% SILENT LOSS PASSED: dropped=%d | overwrites=%d | cli(nack=%d retx=%d) | srv(nack=%d retx=%d)",
		hub.droppedOnce.Load(), hub.overwrites.Load(), cs.NacksSent, cs.Retransmits, ss.NacksSent, ss.Retransmits)

	if hub.droppedOnce.Load() == 0 {
		t.Fatal("expected chaos hub to inject silent packet drops")
	}
	if cs.Retransmits+ss.Retransmits == 0 {
		t.Fatal("expected Fast NACK / TLP retransmissions to recover dropped packets")
	}
	if hub.overwrites.Load() != 0 {
		t.Fatalf("expected ZERO unread ring overwrites, got %d", hub.overwrites.Load())
	}
}

func TestDualPlaneRingWraparoundBackpressure(t *testing.T) {
	echoAddr, stopEcho := startEchoUpstream(t)
	defer stopEcho()

	// Tiny 16-slot Bulk ring (maxInFlight=12) + 8ms slow RX delay -> forces 5+ full ring wraps!
	hub := newChaosHub(32, 16, 0, 8*time.Millisecond)
	srvBus := newChaosPeerBus(hub, true, 3000)
	cliBus := newChaosPeerBus(hub, false, 4000)

	enc, _ := codec.New("wrap-secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	srvMux, err := NewWithBus(ctx, srvBus, enc, Config{Server: true, BatchSize: 32 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := NewWithBus(ctx, cliBus, enc, Config{Server: false, BatchSize: 32 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer cliMux.Close()

	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("DIAG srv expTx(next=%d ack=%d) bulkTx(next=%d ack=%d) expRx(next=%d high=%d) bulkRx(next=%d high=%d) | cli expTx(next=%d ack=%d) bulkTx(next=%d ack=%d) expRx(next=%d high=%d) bulkRx(next=%d high=%d)",
				srvMux.dp.expTx.nextSeq, srvMux.dp.expTx.peerCumAck, srvMux.dp.bulkTx.nextSeq, srvMux.dp.bulkTx.peerCumAck,
				srvMux.dp.expRx.nextContig, srvMux.dp.expRx.highestSeen, srvMux.dp.bulkRx.nextContig, srvMux.dp.bulkRx.highestSeen,
				cliMux.dp.expTx.nextSeq, cliMux.dp.expTx.peerCumAck, cliMux.dp.bulkTx.nextSeq, cliMux.dp.bulkTx.peerCumAck,
				cliMux.dp.expRx.nextContig, cliMux.dp.expRx.highestSeen, cliMux.dp.bulkRx.nextContig, cliMux.dp.bulkRx.highestSeen)
		}
	})

	// 2.5 MiB with 32KB batches = ~80 bulk batches across a 16-slot ring (5 full wraps!)
	payload := make([]byte, 2560*1024)
	_, _ = rand.Read(payload)
	want := sha256.Sum256(payload)

	s := cliMux.Open(echoAddr)
	defer func() { s.SendDone(); s.RecvDone() }()
	go func() {
		_, _ = s.Write(payload)
		_ = s.CloseWrite()
	}()

	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if sha256.Sum256(got) != want {
		t.Fatalf("checksum mismatch after ring wraparound (got %d want %d)", len(got), len(payload))
	}

	t.Logf("RING WRAPAROUND PASSED: overwrites=%d | cli.winWaits=%d | srv.winWaits=%d | batches=%d/%d",
		hub.overwrites.Load(), cliMux.Stats().WindowWaits, srvMux.Stats().WindowWaits,
		cliMux.Stats().TxBatches, cliMux.Stats().RxBatches)
	if hub.overwrites.Load() != 0 {
		t.Fatalf("RING OVERWRITE DETECTED: %d unread slots overwritten!", hub.overwrites.Load())
	}
}

func TestDualPlaneSpeedtestMultiStreamAndAbort(t *testing.T) {
	echoAddr, stopEcho := startEchoUpstream(t)
	defer stopEcho()

	hub := newChaosHub(64, 256, 0, 2*time.Millisecond)
	srvBus := newChaosPeerBus(hub, true, 5000)
	cliBus := newChaosPeerBus(hub, false, 6000)

	enc, _ := codec.New("speedtest-secret")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	srvMux, err := NewWithBus(ctx, srvBus, enc, Config{Server: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := NewWithBus(ctx, cliBus, enc, Config{Server: false})
	if err != nil {
		t.Fatal(err)
	}
	defer cliMux.Close()

	// Simulate 24 parallel Speedtest streams where 12 are aborted mid-flight and 12 must finish 100% intact!
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := make([]byte, 512*1024)
			_, _ = rand.Read(payload)
			want := sha256.Sum256(payload)

			s := cliMux.Open(echoAddr)
			defer func() { s.SendDone(); s.RecvDone() }()

			if id%2 == 0 {
				// Abort half the streams mid-transfer (simulates Speedtest phase switch / YouTube seek)
				go func() {
					_, _ = s.Write(payload)
				}()
				time.Sleep(120 * time.Millisecond)
				s.Reset()
				return
			}

			go func() {
				_, _ = s.Write(payload)
				_ = s.CloseWrite()
			}()
			got, rerr := io.ReadAll(s)
			if rerr != nil {
				errCh <- fmt.Errorf("stream %d read: %w", id, rerr)
				return
			}
			if sha256.Sum256(got) != want {
				errCh <- fmt.Errorf("stream %d checksum mismatch (%d vs %d)", id, len(got), len(payload))
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	if hub.overwrites.Load() != 0 {
		t.Fatalf("expected 0 ring overwrites, got %d", hub.overwrites.Load())
	}
	t.Logf("24-STREAM SPEEDTEST+ABORT PASSED: overwrites=0 | srv(retx=%d winWait=%d) | cli(retx=%d winWait=%d)",
		srvMux.Stats().Retransmits, srvMux.Stats().WindowWaits, cliMux.Stats().Retransmits, cliMux.Stats().WindowWaits)
}
