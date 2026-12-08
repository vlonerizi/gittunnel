package mux

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/transport"
)

func initTestBareRepo(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not installed")
	}
	bare := filepath.Join(t.TempDir(), "repo.git")
	if out, err := exec.Command("git", "init", "--bare", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v (%s)", err, out)
	}
	return bare
}

func TestStreamOutOfOrderOpenDataFin(t *testing.T) {
	m := &Mux{
		sched:         newScheduler(),
		streams:       make(map[uint64]*Stream),
		closedStreams: make(map[uint64]time.Time),
	}
	s := newStream(m, 99, 1024*1024, 64*1024)

	// Simulate multi-lane out-of-order arrival: FIN(2), DATA(1), then OPEN(0)!
	if _, dial := s.deliverOrdered(FrameFin, 2, nil); dial {
		t.Fatal("should not dial on FIN")
	}
	if _, dial := s.deliverOrdered(FrameData, 1, []byte("hello-world")); dial {
		t.Fatal("should not dial on DATA")
	}
	target, dial := s.deliverOrdered(FrameOpen, 0, []byte("youtube.com:443"))
	if !dial || target != "youtube.com:443" {
		t.Fatalf("expected dial youtube.com:443, got dial=%v target=%q", dial, target)
	}

	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "hello-world" {
		t.Fatalf("got %q want %q", got, "hello-world")
	}
}

func TestMuxEndToEndEncryptedMultiLaneBulkAndInteractive(t *testing.T) {
	bare := initTestBareRepo(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start a local TCP server acting as our "YouTube video + API" upstream!
	// If request starts with "BULK", stream 8 MiB of deterministic high-entropy bytes.
	// Otherwise echo whatever the client sent.
	const bulkSize = 8 * 1024 * 1024
	bulkData := make([]byte, bulkSize)
	_, _ = rand.Read(bulkData)
	wantHash := sha256.Sum256(bulkData)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var hdr [4]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil {
					return
				}
				if string(hdr[:]) == "BULK" {
					_, _ = conn.Write(bulkData)
					return
				}
				// Echo mode: write back the 4 header bytes + rest of stream
				_, _ = conn.Write(hdr[:])
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	enc, err := codec.New("super-secret-mos-hub-psk")
	if err != nil {
		t.Fatal(err)
	}

	srvTr := transport.NewLocalTransport(bare)
	cliTr := transport.NewLocalTransport(bare)
	defer srvTr.Close()
	defer cliTr.Close()

	srvMux, err := New(ctx, srvTr, enc, Config{
		Server:           true,
		BranchPrefix:     "yt",
		TxLanes:          4,
		BatchSize:        512 * 1024, // 512 KiB batches so we trigger many multi-lane pushes + orphan GC!
		MaxPayload:       128 * 1024,
		StreamWindow:     2 * 1024 * 1024, // 2 MiB window -> exercises WIN credit updates!
		FlushDelay:       8 * time.Millisecond,
		PollActive:       15 * time.Millisecond,
		PollIdle:         100 * time.Millisecond,
		OrphanResetEvery: 4, // aggressively exercise ACK-gated orphan reset!
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := New(ctx, cliTr, enc, Config{
		Server:           false,
		BranchPrefix:     "yt",
		TxLanes:          2,
		BatchSize:        512 * 1024,
		MaxPayload:       128 * 1024,
		StreamWindow:     2 * 1024 * 1024,
		FlushDelay:       8 * time.Millisecond,
		PollActive:       15 * time.Millisecond,
		PollIdle:         100 * time.Millisecond,
		OrphanResetEvery: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cliMux.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// Launch 1 large 8 MiB bulk stream (simulating encrypted YouTube video).
	t0 := time.Now()
	wg.Add(1)
	go func() {
		defer wg.Done()
		s := cliMux.Open(ln.Addr().String())
		defer func() {
			s.SendDone()
			s.RecvDone()
		}()
		if _, err := s.Write([]byte("BULK")); err != nil {
			errCh <- fmt.Errorf("bulk write: %w", err)
			return
		}
		_ = s.CloseWrite()
		got, err := io.ReadAll(s)
		if err != nil {
			errCh <- fmt.Errorf("bulk read: %w", err)
			return
		}
		if len(got) != bulkSize {
			errCh <- fmt.Errorf("bulk size mismatch: got %d want %d", len(got), bulkSize)
			return
		}
		if sha256.Sum256(got) != wantHash {
			errCh <- fmt.Errorf("bulk sha256 mismatch")
			return
		}
	}()

	// Concurrently run 8 interactive echo streams while the 8 MiB bulk download is saturating!
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			time.Sleep(time.Duration(idx*20) * time.Millisecond)
			s := cliMux.Open(ln.Addr().String())
			defer func() {
				s.SendDone()
				s.RecvDone()
			}()
			msg := []byte(fmt.Sprintf("PING-interactive-stream-%02d-payload", idx))
			if _, err := s.Write(msg); err != nil {
				errCh <- fmt.Errorf("echo %d write: %w", idx, err)
				return
			}
			_ = s.CloseWrite()
			got, err := io.ReadAll(s)
			if err != nil {
				errCh <- fmt.Errorf("echo %d read: %w", idx, err)
				return
			}
			if !bytes.Equal(got, msg) {
				errCh <- fmt.Errorf("echo %d mismatch: got %q want %q", idx, got, msg)
				return
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	elapsed := time.Since(t0)
	srvStats := srvMux.Stats()
	cliStats := cliMux.Stats()
	mbps := (float64(bulkSize) / (1024 * 1024)) / elapsed.Seconds()
	t.Logf("8 MiB encrypted 4-lane + 8 interactive streams completed in %v (%.2f MiB/s) | srvTxBatches=%d orphanResets=%d cliRxBatches=%d",
		elapsed.Round(time.Millisecond), mbps, srvStats.TxBatches, srvStats.OrphanResets, cliStats.RxBatches)

	// Verify git fsck on bare repo after multi-lane concurrent pushes + orphan resets!
	if out, err := exec.Command("git", "--git-dir="+bare, "fsck", "--full").CombinedOutput(); err != nil {
		t.Fatalf("git fsck after multi-lane stress failed: %v (%s)", err, out)
	}
}
