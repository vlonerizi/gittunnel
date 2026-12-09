package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"gittunnel/internal/clientengine"
	codec "gittunnel/internal/crypto"
	"gittunnel/internal/deployer"
	"gittunnel/internal/mux"
	"gittunnel/internal/proxy"
	"gittunnel/internal/transport"
	"gittunnel/internal/tun"
)

func main() {
	// Original gittunnel flags (100% backwards-compatible)
	mode := flag.String("mode", "client", "client | server")
	listen := flag.String("listen", "127.0.0.1:1080", "Local SOCKS5 + HTTP/HTTPS CONNECT bind address (client mode)")
	_ = flag.String("relay", "127.0.0.1:9000", "unused, kept for compatibility")
	keyfile := flag.String("keyfile", "~/.ssh/id_ed25519", "SSH private key file (ssh transport)")
	gitserver := flag.String("gitserver", "hub.mos.ru", "Git host (e.g. hub.mos.ru or hub.mos.ru:22)")
	userandrepo := flag.String("userandrepo", "username/repository.git", "Repository path (e.g. user/repo.git)")
	repopath := flag.String("repopath", "", "Local bare repo path (used only with -transport local)")
	branch := flag.String("branch", "gt2", "Tag/branch prefix for V2 tunnel channels (gt2 does not collide with V1 gt)")
	poll := flag.Duration("poll", 0, "Active poll interval (0 = auto: 4ms staggered Express for registry, 20ms packages, 100ms git)")

	// V2 Dual-Plane transport & performance flags
	trMode := flag.String("transport", "auto", "auto | registry | packages | https | ssh | local (registry = V2 Dual-Plane OCI Registry!)")
	registryHost := flag.String("registry-host", "", "Optional OCI Container Registry host override (auto-discovered for hub.mos.ru -> registry-hub.mos.ru)")
	token := flag.String("token", "", "Mos.Hub/GitLab Personal Access Token (or env GITTUNNEL_TOKEN)")
	httpUser := flag.String("http-user", "oauth2", "HTTP username for Smart HTTPS auth (oauth2 or Mos.Hub username)")
	sshUser := flag.String("ssh-user", "git", "SSH username for Git SSH transport")
	sshConns := flag.Int("ssh-conns", 3, "Number of persistent multiplexed SSH connections")
	keypass := flag.String("keypass", "", "Optional passphrase for encrypted SSH private key")
	insecureTLS := flag.Bool("insecure-tls", false, "Skip TLS certificate verification (https/packages transport)")
	insecureHostKey := flag.Bool("insecure-host-key", false, "Skip ~/.ssh/known_hosts check (still pins TOFU in memory)")

	psk := flag.String("psk", "", "Optional pre-shared key for ChaCha20-Poly1305 AEAD encryption (or env GITTUNNEL_PSK)")
	lanes := flag.Int("lanes", 0, "Parallel TX lanes (0 = auto: Express + Demand-Scaled Burst)")
	batchSizeStr := flag.String("batch-size", "", "Max batch payload (empty = auto: 1MB server, 512KB client)")
	windowStr := flag.String("window", "2MB", "Per-stream flow control window (e.g. 2MB, 4MB, 8MB)")
	flushDelay := flag.Duration("flush-delay", 0, "Micro-coalescing delay (0 = auto: 8ms for packages, 18ms for https/ssh)")
	pollIdle := flag.Duration("poll-idle", 0, "Idle poll backoff ceiling (0 = auto: 250ms for packages, 1200ms for https/ssh)")
	orphanEvery := flag.Int("orphan-every", 64, "Commits per lane before ACK-gated orphan reset (0 disables force-push)")
	author := flag.String("author", "gittunnel <gittunnel@example.com>", "Git commit author string")
	ipv4Only := flag.Bool("ipv4", false, "Force IPv4 on server upstream dials (fixes broken VPS IPv6)")
	statsInterval := flag.Duration("stats", 10*time.Second, "Periodic stats log interval (0 disables)")
	tunSock := flag.String("tun-sock", "", "Android VpnService abstract unix socket name for TUN fd handoff")
	controlAddr := flag.String("control-addr", "", "Optional localhost HTTP API bind address for Android UI telemetry (e.g. 127.0.0.1:18080)")
	deployCLI := flag.Bool("deploy-cli", false, "Read JSON deployer.Request from stdin and stream NDJSON deployer.Event to stdout")
	flag.Parse()

	if *deployCLI {
		os.Exit(runDeployCLI())
	}

	isServer := strings.EqualFold(*mode, "server")
	if !isServer && !strings.EqualFold(*mode, "client") {
		log.Fatalf("invalid -mode %q (expected client or server)", *mode)
	}

	tok := *token
	if tok == "" {
		tok = os.Getenv("GITTUNNEL_TOKEN")
	}
	secret := *psk
	if secret == "" {
		secret = os.Getenv("GITTUNNEL_PSK")
	}

	var batchSize int64
	if strings.TrimSpace(*batchSizeStr) != "" {
		var err error
		batchSize, err = parseByteSize(*batchSizeStr)
		if err != nil || batchSize < 4096 {
			log.Fatalf("invalid -batch-size %q: %v", *batchSizeStr, err)
		}
	}
	streamWindow, err := parseByteSize(*windowStr)
	if err != nil || streamWindow < 64*1024 {
		log.Fatalf("invalid -window %q: %v", *windowStr, err)
	}

	enc, err := codec.New(secret)
	if err != nil {
		log.Fatalf("crypto init: %v", err)
	}

	selectedTransport := strings.ToLower(*trMode)
	if selectedTransport == "auto" {
		if tok != "" {
			selectedTransport = "registry"
		} else {
			selectedTransport = "ssh"
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	muxCfg := mux.Config{
		Server:           isServer,
		BranchPrefix:     *branch,
		TxLanes:          *lanes,
		BatchSize:        int(batchSize),
		StreamWindow:     streamWindow,
		FlushDelay:       *flushDelay,
		PollActive:       *poll,
		PollIdle:         *pollIdle,
		OrphanResetEvery: *orphanEvery,
		Author:           *author,
		IPv4Only:         *ipv4Only,
	}

	var bus transport.BlobBus
	switch selectedTransport {
	case "registry", "reg":
		bus, err = transport.NewRegistryBlobBus(ctx, transport.RegistryConfig{
			GitHost:      *gitserver,
			RegistryHost: *registryHost,
			Repo:         *userandrepo,
			Username:     *httpUser,
			Token:        tok,
			TagPrefix:    *branch,
			Server:       isServer,
			InsecureTLS:  *insecureTLS,
		})
	case "packages", "pkg":
		bus, err = transport.NewPackagesBlobBus(ctx, transport.PackagesConfig{
			BaseHost:    *gitserver,
			Repo:        *userandrepo,
			Token:       tok,
			PackageName: "gittunnel-" + *branch,
			Server:      isServer,
			InsecureTLS: *insecureTLS,
		})
	case "ssh":
		repoNorm := normalizeGitRepo(*userandrepo)
		var tr transport.Transport
		tr, err = transport.NewSSHTransport(transport.SSHConfig{
			Host:            *gitserver,
			User:            *sshUser,
			Repo:            repoNorm,
			KeyFile:         *keyfile,
			KeyPass:         *keypass,
			PoolSize:        *sshConns,
			InsecureHostKey: *insecureHostKey,
		})
		if err == nil {
			effLanes := *lanes
			if effLanes <= 0 {
				effLanes = 2
			}
			bus, err = transport.NewGitBlobBus(ctx, tr, *branch, isServer, effLanes, *orphanEvery > 0, *author)
			if err != nil {
				_ = tr.Close()
			}
		}
	case "https", "http":
		repoNorm := normalizeGitRepo(*userandrepo)
		scheme := "https"
		if selectedTransport == "http" {
			scheme = "http"
		}
		baseURL := fmt.Sprintf("%s://%s/%s", scheme, strings.TrimRight(*gitserver, "/"), repoNorm)
		if strings.HasPrefix(*gitserver, "http://") || strings.HasPrefix(*gitserver, "https://") {
			baseURL = fmt.Sprintf("%s/%s", strings.TrimRight(*gitserver, "/"), repoNorm)
		}
		var tr transport.Transport
		tr, err = transport.NewHTTPSTransport(transport.HTTPSConfig{
			BaseURL:     baseURL,
			Username:    *httpUser,
			Token:       tok,
			InsecureTLS: *insecureTLS,
		})
		if err == nil {
			effLanes := *lanes
			if effLanes <= 0 {
				effLanes = 2
			}
			bus, err = transport.NewGitBlobBus(ctx, tr, *branch, isServer, effLanes, *orphanEvery > 0, *author)
			if err != nil {
				_ = tr.Close()
			}
		}
	case "local":
		if *repopath == "" {
			log.Fatal("-repopath is required with -transport local")
		}
		tr := transport.NewLocalTransport(*repopath)
		effLanes := *lanes
		if effLanes <= 0 {
			effLanes = 2
		}
		bus, err = transport.NewGitBlobBus(ctx, tr, *branch, isServer, effLanes, *orphanEvery > 0, *author)
	default:
		log.Fatalf("unknown -transport %q (expected auto, packages, https, ssh, local)", *trMode)
	}
	if err != nil {
		log.Fatalf("transport init (%s): %v", selectedTransport, err)
	}
	defer bus.Close()

	m, err := mux.NewWithBus(ctx, bus, enc, muxCfg)
	if err != nil {
		log.Fatalf("mux init: %v", err)
	}
	defer m.Close()

	encLabel := "plain"
	if enc.Encrypted() {
		encLabel = "chacha20-poly1305"
	}
	log.Printf("[%s] ready | transport=%s | crypto=%s | ipv4Only=%v", *mode, bus.Name(), encLabel, *ipv4Only)

	if *statsInterval > 0 {
		go statsPrinter(ctx, m, *mode, *statsInterval)
	}

	if isServer {
		log.Printf("[server] listening for tunnel streams...")
		<-ctx.Done()
		log.Printf("[server] shutting down...")
		return
	}

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listen %s: %v", *listen, err)
	}
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	if *tunSock != "" {
		closeTun, terr := tun.StartFromUnixSocket(ctx, *tunSock, m)
		if terr != nil {
			log.Fatalf("tun start (%s): %v", *tunSock, terr)
		}
		defer closeTun()
	}

	if *controlAddr != "" {
		startControlAPI(ctx, *controlAddr, m, bus.Name(), *listen, *tunSock != "")
	}

	log.Printf("[client] SOCKS5 + HTTP/HTTPS CONNECT listening on %s", *listen)
	px := proxy.NewServer(m)
	if err := px.Serve(ln); err != nil && ctx.Err() == nil {
		log.Fatalf("proxy serve: %v", err)
	}
	log.Printf("[client] shutting down...")
}

func runDeployCLI() int {
	var encMu sync.Mutex
	enc := json.NewEncoder(os.Stdout)
	emit := func(ev deployer.Event) {
		encMu.Lock()
		_ = enc.Encode(ev)
		encMu.Unlock()
	}

	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
	if err != nil {
		emit(deployer.Event{
			Type:   "status",
			Status: deployer.Status{State: "error", Error: fmt.Sprintf("read stdin: %v", err)},
		})
		return 1
	}

	var req deployer.Request
	if err := json.Unmarshal(raw, &req); err != nil {
		emit(deployer.Event{
			Type:   "status",
			Status: deployer.Status{State: "error", Error: fmt.Sprintf("invalid deploy JSON: %v", err)},
		})
		return 1
	}
	if req.LocalBinDir == "" {
		if exe, err := os.Executable(); err == nil {
			req.LocalBinDir = filepath.Dir(exe)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := deployer.Run(ctx, req, emit); err != nil {
		return 1
	}
	return 0
}

func startControlAPI(ctx context.Context, addr string, m *mux.Mux, trName, listenAddr string, tunActive bool) {
	startedAt := time.Now()
	var rateMu sync.Mutex
	var prevTx, prevRx uint64
	prevTime := startedAt
	var txMbps, rxMbps float64

	hmux := http.NewServeMux()
	hmux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		cur := m.Stats()
		rateMu.Lock()
		now := time.Now()
		dt := now.Sub(prevTime).Seconds()
		if dt >= 0.4 {
			if cur.TxBytes >= prevTx {
				txMbps = float64(cur.TxBytes-prevTx) * 8 / (dt * 1_000_000)
			}
			if cur.RxBytes >= prevRx {
				rxMbps = float64(cur.RxBytes-prevRx) * 8 / (dt * 1_000_000)
			}
			prevTx, prevRx, prevTime = cur.TxBytes, cur.RxBytes, now
		}
		snap := clientengine.Snapshot{
			State:         clientengine.StateConnected,
			TransportName: trName,
			Listen:        listenAddr,
			UptimeSec:     int64(time.Since(startedAt).Seconds()),
			TxMbps:        txMbps,
			RxMbps:        rxMbps,
			Stats:         cur,
			TunActive:     tunActive,
		}
		rateMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	})

	srv := &http.Server{Addr: addr, Handler: hmux}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && ctx.Err() == nil {
			log.Printf("[control] %v", err)
		}
	}()
}

func normalizeGitRepo(s string) string {
	r := strings.TrimPrefix(strings.TrimSpace(s), "/")
	if !strings.HasSuffix(r, ".git") {
		r += ".git"
	}
	return r
}

func statsPrinter(ctx context.Context, m *mux.Mux, mode string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var prev mux.Stats
	prevTime := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			cur := m.Stats()
			dt := now.Sub(prevTime).Seconds()
			if dt <= 0 {
				dt = 1
			}
			txMbps := float64(cur.TxBytes-prev.TxBytes) * 8 / (dt * 1_000_000)
			rxMbps := float64(cur.RxBytes-prev.RxBytes) * 8 / (dt * 1_000_000)
			if cur.TxBatches != prev.TxBatches || cur.RxBatches != prev.RxBatches || cur.ActiveStreams > 0 || cur.RateLimits != prev.RateLimits || cur.Retransmits != prev.Retransmits {
				log.Printf("[%s stats] streams=%d | TX %.2f Mbps (push avg %dms, last %dms, %d batches) | RX %.2f Mbps (poll avg %dms, fetch %dms, pace %dms, %d batches) | nack=%d retx=%d winWait=%d | 429=%d errs=%d/%d",
					mode, cur.ActiveStreams,
					txMbps, cur.AvgPushMs, cur.LastPushMs, cur.TxBatches,
					rxMbps, cur.AvgPollMs, cur.LastFetchMs, cur.CurPollMs, cur.RxBatches,
					cur.NacksSent, cur.Retransmits, cur.WindowWaits,
					cur.RateLimits, cur.PushErrors, cur.PollErrors)
			}
			prev = cur
			prevTime = now
		}
	}
}

func parseByteSize(s string) (int64, error) {
	u := strings.ToUpper(strings.TrimSpace(s))
	mult := int64(1)
	switch {
	case strings.HasSuffix(u, "GIB"):
		mult = 1024 * 1024 * 1024
		u = strings.TrimSuffix(u, "GIB")
	case strings.HasSuffix(u, "GB"):
		mult = 1024 * 1024 * 1024
		u = strings.TrimSuffix(u, "GB")
	case strings.HasSuffix(u, "MIB"):
		mult = 1024 * 1024
		u = strings.TrimSuffix(u, "MIB")
	case strings.HasSuffix(u, "MB"):
		mult = 1024 * 1024
		u = strings.TrimSuffix(u, "MB")
	case strings.HasSuffix(u, "KIB"):
		mult = 1024
		u = strings.TrimSuffix(u, "KIB")
	case strings.HasSuffix(u, "KB"):
		mult = 1024
		u = strings.TrimSuffix(u, "KB")
	case strings.HasSuffix(u, "B"):
		u = strings.TrimSuffix(u, "B")
	}
	v, err := strconv.ParseInt(strings.TrimSpace(u), 10, 64)
	if err != nil {
		return 0, err
	}
	return v * mult, nil
}
