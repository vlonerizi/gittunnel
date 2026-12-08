package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PackagesConfig configures the ultra-low-ping 1-RTT GitLab Generic Packages transport.
// Works over port 443 on hub.mos.ru / GitLab, bypassing Git, Gitaly, and push hooks completely!
type PackagesConfig struct {
	BaseHost    string // e.g. "hub.mos.ru" or "https://hub.mos.ru"
	Repo        string // e.g. "user/repo.git" or "user/repo"
	Token       string // GitLab Personal Access Token with `api` scope
	PackageName string // sanitized package name (default "gittunnel-gt")
	Server      bool
	InsecureTLS bool
	KeepFiles   int // max uploaded files kept before background deletion (default 24)
}

type glPackage struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	Version string `json:"version"`
}

type glPackageFile struct {
	ID        int64  `json:"id"`
	PackageID int64  `json:"package_id"`
	FileName  string `json:"file_name"`
}

// PackagesBlobBus tunnels batches via GitLab Generic Package Registry:
//   - Upload:   1 single HTTP/2 PUT  (Workhorse direct upload, ZERO Gitaly, ZERO Git hooks!)
//   - Download: 1 single HTTP/2 GET  (speculative direct GET of next sequence number, ZERO info/refs!)
//   - Separate RX and TX TLS sockets (uploads never HoL-block downloads!)
//   - Automatic background cleanup of consumed package files + full package deletion on Close()
type PackagesBlobBus struct {
	cfg        PackagesConfig
	apiBase    string // https://hub.mos.ru/api/v4/projects/user%2Frepo
	pkgName    string
	myVersion  string
	peerPrefix string

	rxClient *http.Client
	rxTr     *http.Transport
	txClient *http.Client
	txTr     *http.Transport

	rxMu          sync.Mutex
	peerVersion   string
	peerVersionTS int64
	nextRxSeq     uint64
	missing       map[uint64]time.Time // earlier seqs still mid-PUT when a burst seq+1 finished first
	lastRxAt      time.Time
	lastDiscover  time.Time

	gcMu       sync.Mutex
	myPkgID    int64
	uploaded   []glPackageFile
	gcStopCh   chan struct{}
	gcDoneCh   chan struct{}
	closedOnce sync.Once
}

func sanitizePkgName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	res := strings.Trim(b.String(), ".-_")
	if res == "" {
		return "gittunnel"
	}
	return res
}

// NewPackagesBlobBus verifies Package Registry access, registers our session version,
// and discovers any live peer session cleanly.
func NewPackagesBlobBus(ctx context.Context, cfg PackagesConfig) (*PackagesBlobBus, error) {
	if cfg.BaseHost == "" {
		return nil, errors.New("packages: BaseHost is required")
	}
	if cfg.Token == "" {
		return nil, errors.New("packages: -token (with 'api' scope) is required")
	}
	if cfg.KeepFiles <= 0 {
		cfg.KeepFiles = 24
	}

	host := strings.TrimRight(cfg.BaseHost, "/")
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	repoPath := strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(cfg.Repo), ".git"), "/")
	if repoPath == "" {
		return nil, errors.New("packages: -userandrepo is required")
	}

	pkgName := sanitizePkgName(cfg.PackageName)
	txDir, rxDir := "c2s", "s2c"
	if cfg.Server {
		txDir, rxDir = "s2c", "c2s"
	}

	rxTr := newDedicatedHTTP2Transport(cfg.InsecureTLS, 8, 8*time.Second)
	txTr := newDedicatedHTTP2Transport(cfg.InsecureTLS, 8, 15*time.Second)

	p := &PackagesBlobBus{
		cfg:        cfg,
		apiBase:    fmt.Sprintf("%s/api/v4/projects/%s", host, url.PathEscape(repoPath)),
		pkgName:    pkgName,
		myVersion:  fmt.Sprintf("%s-%d", txDir, time.Now().UnixMilli()),
		peerPrefix: rxDir + "-",
		rxTr:       rxTr,
		rxClient:   &http.Client{Transport: rxTr, Timeout: 12 * time.Second},
		txTr:       txTr,
		txClient:   &http.Client{Transport: txTr, Timeout: 20 * time.Second},
		nextRxSeq:  1,
		missing:    make(map[uint64]time.Time),
		gcStopCh:   make(chan struct{}),
		gcDoneCh:   make(chan struct{}),
	}

	// 1. Probe and register our fresh session version with a tiny 0.hello marker.
	// This immediately verifies both `api` scope and Package Registry availability.
	if err := p.uploadMarker(ctx); err != nil {
		p.rxTr.CloseIdleConnections()
		p.txTr.CloseIdleConnections()
		return nil, err
	}

	// 2. Discover if the peer is already running (skipping any pre-existing files so we don't replay old sessions).
	_ = p.discoverPeer(ctx, true)

	// 3. Background cleanup deletes old consumed package files so storage stays tiny.
	go p.gcLoop()

	return p, nil
}

func (p *PackagesBlobBus) Name() string {
	return fmt.Sprintf("gitlab-packages-h2(%s/%s)", p.pkgName, p.myVersion)
}

func (p *PackagesBlobBus) IsGit() bool { return false }

func (p *PackagesBlobBus) applyHeaders(req *http.Request) {
	req.Header.Set("PRIVATE-TOKEN", p.cfg.Token)
	req.Header.Set("User-Agent", "gittunnel/2.1")
}

func (p *PackagesBlobBus) genericURL(version, fileName string) string {
	return fmt.Sprintf("%s/packages/generic/%s/%s/%s", p.apiBase, url.PathEscape(p.pkgName), url.PathEscape(version), url.PathEscape(fileName))
}

func (p *PackagesBlobBus) uploadMarker(ctx context.Context) error {
	u := p.genericURL(p.myVersion, "0.hello") + "?select=package_file"
	resp, err := doWithReconnectRetry(ctx, p.txClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader([]byte("GT02")))
		if err != nil {
			return nil, err
		}
		p.applyHeaders(req)
		req.Header.Set("Content-Type", "application/octet-stream")
		return req, nil
	})
	if err != nil {
		return fmt.Errorf("packages probe failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("packages auth failed (HTTP %d — token needs 'api' scope, or use -transport https): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode == http.StatusNotFound {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("packages endpoint not found (HTTP 404 — enable Package Registry on repo or use -transport https): %s", strings.TrimSpace(string(body)))
	}
	if err := checkHTTPStatus(resp); err != nil {
		return fmt.Errorf("packages probe: %w", err)
	}
	var pf glPackageFile
	if err := json.NewDecoder(resp.Body).Decode(&pf); err == nil && pf.PackageID > 0 {
		p.gcMu.Lock()
		p.myPkgID = pf.PackageID
		p.gcMu.Unlock()
	}
	return nil
}

// Send uploads a batch blob in 1 single HTTP/2 PUT (ZERO Git/Gitaly/hooks!).
// Uses the caller-supplied monotonic batchSeq so retries always target the exact same filename.
func (p *PackagesBlobBus) Send(ctx context.Context, laneID uint8, batchSeq uint64, blob []byte, alreadyPacked bool, orphanHint bool) (bool, error) {
	u := p.genericURL(p.myVersion, fmt.Sprintf("%d.bin", batchSeq)) + "?select=package_file"

	resp, err := doWithReconnectRetry(ctx, p.txClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(blob))
		if err != nil {
			return nil, err
		}
		p.applyHeaders(req)
		req.Header.Set("Content-Type", "application/octet-stream")
		req.ContentLength = int64(len(blob))
		return req, nil
	})
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	// If a retry after transient timeout hit duplicate-disallowed, our first PUT already succeeded!
	if resp.StatusCode == http.StatusBadRequest {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		if strings.Contains(strings.ToLower(string(body)), "duplicate") {
			return false, nil
		}
		return false, fmt.Errorf("packages put HTTP 400: %s", strings.TrimSpace(string(body)))
	}
	if err := checkHTTPStatus(resp); err != nil {
		return false, err
	}

	var pf glPackageFile
	if err := json.NewDecoder(resp.Body).Decode(&pf); err == nil && pf.ID > 0 {
		p.gcMu.Lock()
		if pf.PackageID > 0 {
			p.myPkgID = pf.PackageID
		}
		p.uploaded = append(p.uploaded, pf)
		p.gcMu.Unlock()
	}
	return false, nil
}

func (p *PackagesBlobBus) fetchSeq(ctx context.Context, peerVer string, seq uint64) ([]byte, bool, error) {
	u := p.genericURL(peerVer, fmt.Sprintf("%d.bin", seq))
	resp, err := doWithReconnectRetry(ctx, p.rxClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		p.applyHeaders(req)
		return req, nil
	})
	if err != nil {
		return nil, false, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return nil, false, nil
	}
	if err := checkHTTPStatus(resp); err != nil {
		_ = resp.Body.Close()
		return nil, false, err
	}
	data, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, false, readErr
	}
	return data, true, nil
}

// fetchSeqHedged overlaps a staggered 2nd GET 85ms after the 1st when active,
// slashing the "just-missed-the-poll" penalty by up to 50% on high-RTT servers!
func (p *PackagesBlobBus) fetchSeqHedged(ctx context.Context, peerVer string, seq uint64, hedged bool) ([]byte, bool, error) {
	if !hedged {
		return p.fetchSeq(ctx, peerVer, seq)
	}

	type res struct {
		data  []byte
		found bool
		err   error
	}
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch1 := make(chan res, 1)
	go func() {
		d, ok, err := p.fetchSeq(hctx, peerVer, seq)
		ch1 <- res{d, ok, err}
	}()

	timer := time.NewTimer(85 * time.Millisecond)
	defer timer.Stop()

	select {
	case r1 := <-ch1:
		return r1.data, r1.found, r1.err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-timer.C:
		// 1st GET still in flight (>85ms) — fire staggered 2nd GET so any batch
		// uploaded in the last 85ms is caught without waiting another full RTT!
		ch2 := make(chan res, 1)
		go func() {
			d, ok, err := p.fetchSeq(hctx, peerVer, seq)
			ch2 <- res{d, ok, err}
		}()

		var got1, got2 bool
		var lastErr error
		for !(got1 && got2) {
			select {
			case r1 := <-ch1:
				got1 = true
				if r1.found {
					cancel()
					return r1.data, true, nil
				}
				if r1.err != nil {
					lastErr = r1.err
				}
			case r2 := <-ch2:
				got2 = true
				if r2.found {
					cancel()
					return r2.data, true, nil
				}
				if r2.err != nil {
					lastErr = r2.err
				}
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		return nil, false, lastErr
	}
}

// Poll performs a 1-RTT speculative GET of pending/next peer sequence files (`<seq>.bin`).
// If an earlier large batch is still uploading while a small interactive batch (seq+1) finished,
// lookahead grabs seq+1 immediately so Telegram/web clicks never wait behind a video chunk!
func (p *PackagesBlobBus) Poll(ctx context.Context) ([][]byte, error) {
	p.rxMu.Lock()
	peerVer := p.peerVersion
	nextSeq := p.nextRxSeq
	needDiscover := peerVer == "" || time.Since(p.lastDiscover) > 3*time.Second
	recentlyActive := !p.lastRxAt.IsZero() && time.Since(p.lastRxAt) < 4*time.Second
	var pendingMissing []uint64
	now := time.Now()
	for seq, since := range p.missing {
		if now.Sub(since) > 25*time.Second {
			delete(p.missing, seq)
			continue
		}
		pendingMissing = append(pendingMissing, seq)
	}
	p.rxMu.Unlock()

	if peerVer == "" {
		// Throttle peer discovery to once per 1.5s so we never hammer GitLab /packages while waiting for peer!
		p.rxMu.Lock()
		waitDisc := !p.lastDiscover.IsZero() && time.Since(p.lastDiscover) < 1500*time.Millisecond
		p.rxMu.Unlock()
		if waitDisc {
			return nil, nil
		}
		if err := p.discoverPeer(ctx, false); err != nil {
			return nil, err
		}
		p.rxMu.Lock()
		peerVer = p.peerVersion
		nextSeq = p.nextRxSeq
		p.rxMu.Unlock()
		if peerVer == "" {
			return nil, nil
		}
	}

	var out [][]byte

	// 1. Check any earlier sequences that were mid-PUT when a burst batch jumped ahead.
	for _, mseq := range pendingMissing {
		data, found, err := p.fetchSeq(ctx, peerVer, mseq)
		if err != nil {
			return out, err
		}
		if found {
			p.rxMu.Lock()
			if p.peerVersion == peerVer {
				delete(p.missing, mseq)
				p.lastRxAt = time.Now()
			}
			p.rxMu.Unlock()
			out = append(out, data)
		}
	}

	// 2. Fast path: staggered dual-request speculative GET of `<nextSeq>.bin`!
	// If the 1st GET missed a just-uploaded file by 20ms, a hedged 2nd GET launched 85ms later
	// catches it immediately instead of waiting for the full 1st 404 + next RTT (~200-350ms saved per hop!).
	data, found, err := p.fetchSeqHedged(ctx, peerVer, nextSeq, recentlyActive)
	if err != nil {
		return out, err
	}
	if found {
		p.rxMu.Lock()
		if p.peerVersion == peerVer && p.nextRxSeq == nextSeq {
			p.nextRxSeq++
			p.lastRxAt = time.Now()
		}
		p.rxMu.Unlock()
		out = append(out, data)
		return out, nil
	}

	// 3. Lookahead when recently active: if nextSeq is a big upload still in-flight,
	// check nextSeq+1 so an interactive batch on a burst lane delivers immediately!
	if recentlyActive && len(pendingMissing) < 3 {
		data2, found2, err2 := p.fetchSeq(ctx, peerVer, nextSeq+1)
		if err2 != nil {
			return out, err2
		}
		if found2 {
			p.rxMu.Lock()
			if p.peerVersion == peerVer && p.nextRxSeq == nextSeq {
				p.missing[nextSeq] = time.Now()
				p.nextRxSeq = nextSeq + 2
				p.lastRxAt = time.Now()
			}
			p.rxMu.Unlock()
			out = append(out, data2)
			return out, nil
		}
	}

	if len(out) > 0 {
		return out, nil
	}

	// Periodically check if peer restarted with a newer session version.
	if needDiscover {
		_ = p.discoverPeer(ctx, false)
	}
	return nil, nil
}

func (p *PackagesBlobBus) discoverPeer(ctx context.Context, initial bool) error {
	u := fmt.Sprintf("%s/packages?package_name=%s&order_by=created_at&sort=desc&per_page=15", p.apiBase, url.QueryEscape(p.pkgName))
	resp, err := doWithReconnectRetry(ctx, p.rxClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		p.applyHeaders(req)
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := checkHTTPStatus(resp); err != nil {
		return err
	}

	var pkgs []glPackage
	if err := json.NewDecoder(resp.Body).Decode(&pkgs); err != nil {
		return err
	}

	var bestPkg *glPackage
	var bestTS int64
	for i := range pkgs {
		pkg := &pkgs[i]
		if pkg.Name != p.pkgName || !strings.HasPrefix(pkg.Version, p.peerPrefix) {
			continue
		}
		ts, err := strconv.ParseInt(strings.TrimPrefix(pkg.Version, p.peerPrefix), 10, 64)
		if err != nil {
			continue
		}
		if bestPkg == nil || ts > bestTS {
			bestPkg = pkg
			bestTS = ts
		}
	}

	p.rxMu.Lock()
	p.lastDiscover = time.Now()
	if bestPkg == nil || bestPkg.Version == p.peerVersion || bestTS < p.peerVersionTS {
		p.rxMu.Unlock()
		return nil
	}
	p.rxMu.Unlock()

	// New peer version discovered! On initial startup, skip any already-uploaded files
	// so we never replay stale batches from before we launched.
	startSeq := uint64(1)
	if initial && bestPkg.ID > 0 {
		if maxSeq, err := p.findMaxFileSeq(ctx, bestPkg.ID); err == nil && maxSeq > 0 {
			startSeq = maxSeq + 1
		}
	}

	p.rxMu.Lock()
	if bestTS > p.peerVersionTS {
		p.peerVersion = bestPkg.Version
		p.peerVersionTS = bestTS
		p.nextRxSeq = startSeq
		p.missing = make(map[uint64]time.Time)
	}
	p.rxMu.Unlock()
	return nil
}

func (p *PackagesBlobBus) findMaxFileSeq(ctx context.Context, pkgID int64) (uint64, error) {
	u := fmt.Sprintf("%s/packages/%d/package_files?order_by=id&sort=desc&per_page=50", p.apiBase, pkgID)
	resp, err := doWithReconnectRetry(ctx, p.rxClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		p.applyHeaders(req)
		return req, nil
	})
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if err := checkHTTPStatus(resp); err != nil {
		return 0, err
	}
	var files []glPackageFile
	if err := json.NewDecoder(resp.Body).Decode(&files); err != nil {
		return 0, err
	}
	var maxSeq uint64
	for _, f := range files {
		if !strings.HasSuffix(f.FileName, ".bin") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(f.FileName, ".bin"), 10, 64)
		if err == nil && n > maxSeq {
			maxSeq = n
		}
	}
	return maxSeq, nil
}

func (p *PackagesBlobBus) gcLoop() {
	defer close(p.gcDoneCh)
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-p.gcStopCh:
			return
		case <-ticker.C:
			var toDelete []glPackageFile
			p.gcMu.Lock()
			if len(p.uploaded) > p.cfg.KeepFiles {
				excess := len(p.uploaded) - p.cfg.KeepFiles
				if excess > 8 {
					excess = 8 // gentle cleanup per tick
				}
				toDelete = append(toDelete, p.uploaded[:excess]...)
				p.uploaded = p.uploaded[excess:]
			}
			p.gcMu.Unlock()

			for _, f := range toDelete {
				if f.PackageID == 0 || f.ID == 0 {
					continue
				}
				delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				u := fmt.Sprintf("%s/packages/%d/package_files/%d", p.apiBase, f.PackageID, f.ID)
				if req, err := http.NewRequestWithContext(delCtx, http.MethodDelete, u, nil); err == nil {
					p.applyHeaders(req)
					if resp, err := p.txClient.Do(req); err == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
					}
				}
				cancel()
			}
		}
	}
}

func (p *PackagesBlobBus) Close() error {
	p.closedOnce.Do(func() {
		close(p.gcStopCh)
		<-p.gcDoneCh

		// Best-effort delete our session package so the repository stays clean.
		p.gcMu.Lock()
		pkgID := p.myPkgID
		p.gcMu.Unlock()
		if pkgID > 0 {
			delCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			u := fmt.Sprintf("%s/packages/%d", p.apiBase, pkgID)
			if req, err := http.NewRequestWithContext(delCtx, http.MethodDelete, u, nil); err == nil {
				p.applyHeaders(req)
				if resp, err := p.txClient.Do(req); err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}
			cancel()
		}

		p.rxTr.CloseIdleConnections()
		p.txTr.CloseIdleConnections()
	})
	return nil
}
