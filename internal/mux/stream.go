package mux

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrStreamReset  = errors.New("stream reset by peer")
	ErrStreamClosed = errors.New("stream closed")
)

type rxEntry struct {
	typ     uint8
	payload []byte
}

// Stream represents a single multiplexed bidirectional TCP stream with:
//   - Lock-free / non-blocking peer delivery (eliminates cross-stream head-of-line blocking)
//   - Per-stream sequence reassembly (enables multi-lane parallel transfer even for 1 stream!)
//   - Credit-based flow control (eliminates bufferbloat on fast 4K YouTube streams)
type Stream struct {
	id         uint64
	m          *Mux
	createdAt  time.Time
	maxPayload int
	initWin    int64
	winThresh  uint32

	// Receive state (peer -> local app)
	rxMu             sync.Mutex
	rxCond           *sync.Cond
	nextRxSeq        uint32
	pending          map[uint32]rxEntry
	ready            [][]byte
	readyOff         int
	rxPeerFin        bool
	rxReset          bool
	rxClosed         bool
	consumedSinceWin uint32
	dialStarted      bool // used on server side if DATA arrives before OPEN across lanes

	// Send state (local app -> peer)
	txMu         sync.Mutex
	txCond       *sync.Cond
	txWindow     int64
	txSeq        uint32
	txBytesTotal uint64
	txFinSent    bool
	txReset      bool
	txClosed     bool

	sendDoneOnce sync.Once
	recvDoneOnce sync.Once
	stopTxOnce   sync.Once
	stopTxCh     chan struct{}
	refs         atomic.Int32
}

func newStream(m *Mux, id uint64, initWin int64, maxPayload int) *Stream {
	s := &Stream{
		id:         id,
		m:          m,
		createdAt:  time.Now(),
		maxPayload: maxPayload,
		initWin:    initWin,
		winThresh:  uint32(initWin / 4),
		pending:    make(map[uint32]rxEntry),
		txWindow:   initWin,
		stopTxCh:   make(chan struct{}),
	}
	if s.winThresh < 64*1024 {
		s.winThresh = 64 * 1024
	}
	s.rxCond = sync.NewCond(&s.rxMu)
	s.txCond = sync.NewCond(&s.txMu)
	s.refs.Store(2)
	return s
}

// ID returns the 64-bit stream identifier.
func (s *Stream) ID() uint64 { return s.id }

// deliverOrdered inserts an ordered frame (OPEN/DATA/FIN) into the per-stream reorder
// buffer and drains all contiguous frames starting at nextRxSeq.
// NEVER blocks the mux reader goroutine!
// Returns (openTarget, shouldDial) if an OPEN frame became ready in order.
func (s *Stream) deliverOrdered(typ uint8, seq uint32, payload []byte) (string, bool) {
	s.rxMu.Lock()
	defer s.rxMu.Unlock()

	if s.rxReset || s.rxClosed {
		return "", false
	}
	if seq < s.nextRxSeq {
		// Duplicate frame; ignore safely.
		return "", false
	}
	if seq > s.nextRxSeq {
		// Arrived early via another parallel lane — stash in reorder map.
		if _, exists := s.pending[seq]; !exists {
			s.pending[seq] = rxEntry{typ: typ, payload: payload}
		}
		return "", false
	}

	// Exact next sequence number — apply it and drain any consecutive buffered entries!
	var openTarget string
	var shouldDial bool

	apply := func(t uint8, p []byte) {
		switch t {
		case FrameOpen:
			if !s.dialStarted {
				s.dialStarted = true
				openTarget = string(p)
				shouldDial = true
			}
		case FrameData:
			if len(p) > 0 {
				s.ready = append(s.ready, p)
			}
		case FrameFin:
			s.rxPeerFin = true
		}
	}

	apply(typ, payload)
	s.nextRxSeq++

	for {
		entry, ok := s.pending[s.nextRxSeq]
		if !ok {
			break
		}
		delete(s.pending, s.nextRxSeq)
		apply(entry.typ, entry.payload)
		s.nextRxSeq++
	}

	s.rxCond.Broadcast()
	return openTarget, shouldDial
}

func (s *Stream) signalStopTx() {
	s.stopTxOnce.Do(func() {
		close(s.stopTxCh)
	})
}

// deliverReset immediately aborts both read and write directions and purges queued frames.
func (s *Stream) deliverReset() {
	s.rxMu.Lock()
	s.rxReset = true
	s.ready = nil
	s.pending = nil
	s.rxCond.Broadcast()
	s.rxMu.Unlock()

	s.txMu.Lock()
	s.txReset = true
	s.txCond.Broadcast()
	s.txMu.Unlock()

	s.signalStopTx()
	s.m.sched.PurgeStream(s.id)
}

// deliverWindow adds credit granted by the peer, waking blocked writers immediately.
func (s *Stream) deliverWindow(credit uint32) {
	if credit == 0 {
		return
	}
	s.txMu.Lock()
	s.txWindow += int64(credit)
	s.txCond.Broadcast()
	s.txMu.Unlock()
}

// Read implements io.Reader, delivering reassembled in-order bytes and sending
// periodic WIN credit updates to prevent peer starvation.
func (s *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	s.rxMu.Lock()
	for len(s.ready) == 0 {
		if s.rxReset {
			s.rxMu.Unlock()
			return 0, ErrStreamReset
		}
		if s.rxPeerFin {
			s.rxMu.Unlock()
			return 0, io.EOF
		}
		if s.rxClosed {
			s.rxMu.Unlock()
			return 0, io.EOF
		}
		s.rxCond.Wait()
	}

	head := s.ready[0]
	n := copy(p, head[s.readyOff:])
	s.readyOff += n
	if s.readyOff >= len(head) {
		s.ready[0] = nil // release GC reference
		s.ready = s.ready[1:]
		s.readyOff = 0
		if len(s.ready) == 0 {
			s.ready = s.ready[:0]
		}
	}

	var sendWin uint32
	if !s.rxPeerFin && !s.rxReset && !s.rxClosed {
		s.consumedSinceWin += uint32(n)
		if s.consumedSinceWin >= s.winThresh {
			sendWin = s.consumedSinceWin
			s.consumedSinceWin = 0
		}
	}
	s.rxMu.Unlock()

	if sendWin > 0 {
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], sendWin)
		s.m.enqueue(Frame{
			Type:     FrameWin,
			StreamID: s.id,
			Payload:  buf[:],
		}, 0)
	}

	return n, nil
}

// Write implements io.Writer with per-stream flow control windowing and priority tagging.
func (s *Stream) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		s.txMu.Lock()
		for s.txWindow <= 0 && !s.txReset && !s.txClosed {
			s.txCond.Wait()
		}
		if s.txReset {
			s.txMu.Unlock()
			return written, ErrStreamReset
		}
		if s.txClosed {
			s.txMu.Unlock()
			return written, ErrStreamClosed
		}

		isBulk := s.txBytesTotal >= interactiveByteLimit && len(p) > interactiveWriteLimit
		if isBulk {
			s.txMu.Unlock()
			if !s.m.sched.WaitBulkSpace(s.stopTxCh) {
				s.txMu.Lock()
				reset := s.txReset
				s.txMu.Unlock()
				if reset {
					return written, ErrStreamReset
				}
				return written, ErrStreamClosed
			}
			s.txMu.Lock()
			if s.txReset {
				s.txMu.Unlock()
				return written, ErrStreamReset
			}
			if s.txClosed {
				s.txMu.Unlock()
				return written, ErrStreamClosed
			}
		}

		chunk := len(p)
		if chunk > s.maxPayload {
			chunk = s.maxPayload
		}
		if int64(chunk) > s.txWindow {
			chunk = int(s.txWindow)
		}
		s.txWindow -= int64(chunk)
		seq := s.txSeq
		s.txSeq++
		totalBefore := s.txBytesTotal
		s.txBytesTotal += uint64(chunk)
		s.txMu.Unlock()

		data := make([]byte, chunk)
		copy(data, p[:chunk])
		s.m.enqueue(Frame{
			Type:      FrameData,
			StreamID:  s.id,
			StreamSeq: seq,
			Payload:   data,
		}, totalBefore)

		p = p[chunk:]
		written += chunk
	}
	return written, nil
}

// sendOpen emits the stream's seq=0 OPEN frame (client side).
func (s *Stream) sendOpen(target string) {
	s.txMu.Lock()
	seq := s.txSeq
	s.txSeq++
	s.txMu.Unlock()

	s.m.enqueue(Frame{
		Type:      FrameOpen,
		StreamID:  s.id,
		StreamSeq: seq,
		Payload:   []byte(target),
	}, 0)
}

// CloseWrite sends an ordered FIN frame to signal half-close (io.EOF on peer).
func (s *Stream) CloseWrite() error {
	s.txMu.Lock()
	if s.txFinSent || s.txReset || s.txClosed {
		s.txMu.Unlock()
		return nil
	}
	s.txFinSent = true
	s.txClosed = true
	seq := s.txSeq
	s.txSeq++
	s.txCond.Broadcast()
	s.txMu.Unlock()
	s.signalStopTx()

	s.m.enqueue(Frame{
		Type:      FrameFin,
		StreamID:  s.id,
		StreamSeq: seq,
	}, 0)
	return nil
}

// Reset sends an immediate unordered RST to the peer and unblocks local I/O.
func (s *Stream) Reset() {
	s.deliverReset()
	s.m.enqueue(Frame{
		Type:     FrameRst,
		StreamID: s.id,
	}, 0)
}

// SendDone marks our local send goroutine finished.
func (s *Stream) SendDone() {
	s.sendDoneOnce.Do(func() {
		_ = s.CloseWrite()
		s.release()
	})
}

// RecvDone marks our local receive goroutine finished.
func (s *Stream) RecvDone() {
	s.recvDoneOnce.Do(func() {
		s.rxMu.Lock()
		s.rxClosed = true
		s.ready = nil
		s.pending = nil
		s.rxCond.Broadcast()
		s.rxMu.Unlock()
		s.release()
	})
}

func (s *Stream) release() {
	if s.refs.Add(-1) == 0 {
		s.m.removeStream(s.id)
	}
}
