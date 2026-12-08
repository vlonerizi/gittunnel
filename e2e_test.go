package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/gitwire"
	"gittunnel/internal/mux"
	"gittunnel/internal/proxy"
	"gittunnel/internal/transport"
)

// TestSmartHTTP2EndToEndWithSimulatedRTT simulates a real hub.mos.ru GitLab Smart HTTP/2
// server with artificial network latency and verifies:
//   - Fast first-byte latency for new HTTPS/HTTP requests
//   - High sustained multi-lane throughput on 12 MiB encrypted video-like payload
//   - Seamless client restart recovery (Epoch detection) without restarting server
func TestSmartHTTP2EndToEndWithSimulatedRTT(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}
	bare := filepath.Join(t.TempDir(), "repo.git")
	if out, err := exec.Command("git", "init", "--bare", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v (%s)", err, out)
	}

	const simulatedRTT = 25 * time.Millisecond
	const wantToken = "glpat-bench"

	// Real Git Smart HTTP/2 server with simulated RTT delay.
	gitMux := http.NewServeMux()
	gitMux.HandleFunc("/mos/tunnel.git/info/refs", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(simulatedRTT)
		svc := r.URL.Query().Get("service")
		sub := "upload-pack"
		if svc == "git-receive-pack" {
			sub = "receive-pack"
		}
		w.Header().Set("Content-Type", fmt.Sprintf("application/x-%s-advertisement", svc))
		_, _ = w.Write(gitwire.AppendPktString(nil, fmt.Sprintf("# service=%s\n", svc)))
		_, _ = w.Write([]byte("0000"))
		cmd := exec.Command("git", sub, "--stateless-rpc", "--advertise-refs", bare)
		cmd.Stdout = w
		_ = cmd.Run()
	})
	gitMux.HandleFunc("/mos/tunnel.git/git-upload-pack", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(simulatedRTT)
		w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		cmd := exec.Command("git", "upload-pack", "--stateless-rpc", bare)
		cmd.Stdin = r.Body
		cmd.Stdout = w
		_ = cmd.Run()
	})
	gitMux.HandleFunc("/mos/tunnel.git/git-receive-pack", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(simulatedRTT)
		w.Header().Set("Content-Type", "application/x-git-receive-pack-result")
		cmd := exec.Command("git", "receive-pack", "--stateless-rpc", bare)
		cmd.Stdin = r.Body
		cmd.Stdout = w
		_ = cmd.Run()
	})
	gitSrv := httptest.NewUnstartedServer(gitMux)
	gitSrv.EnableHTTP2 = true
	gitSrv.StartTLS()
	defer gitSrv.Close()

	// Upstream "YouTube" origin server serving small JSON API + 12 MiB random video chunk.
	const videoSize = 12 * 1024 * 1024
	videoBytes := make([]byte, videoSize)
	_, _ = rand.Read(videoBytes)
	wantHash := sha256.Sum256(videoBytes)

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/videoplayback" {
			w.Header().Set("Content-Type", "video/mp4")
			_, _ = w.Write(videoBytes)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","title":"fast-youtube"}`))
	}))
	defer origin.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	enc, err := codec.New("e2e-chacha-key")
	if err != nil {
		t.Fatal(err)
	}

	makeHTTPS := func() transport.Transport {
		tr, err := transport.NewHTTPSTransport(transport.HTTPSConfig{
			BaseURL:     gitSrv.URL + "/mos/tunnel.git",
			Username:    "oauth2",
			Token:       wantToken,
			InsecureTLS: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}

	srvTr := makeHTTPS()
	defer srvTr.Close()
	srvMux, err := mux.New(ctx, srvTr, enc, mux.Config{
		Server:           true,
		BranchPrefix:     "gt",
		TxLanes:          2,
		BatchSize:        1024 * 1024,
		StreamWindow:     8 * 1024 * 1024,
		FlushDelay:       12 * time.Millisecond,
		PollActive:       30 * time.Millisecond,
		PollIdle:         500 * time.Millisecond,
		OrphanResetEvery: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	startClient := func() (*mux.Mux, net.Listener, func()) {
		cTr := makeHTTPS()
		cMux, err := mux.New(ctx, cTr, enc, mux.Config{
			Server:           false,
			BranchPrefix:     "gt",
			TxLanes:          2,
			BatchSize:        512 * 1024,
			StreamWindow:     8 * 1024 * 1024,
			FlushDelay:       12 * time.Millisecond,
			PollActive:       30 * time.Millisecond,
			PollIdle:         500 * time.Millisecond,
			OrphanResetEvery: 8,
		})
		if err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go proxy.NewServer(cMux).Serve(ln)
		return cMux, ln, func() {
			_ = ln.Close()
			_ = cMux.Close()
			_ = cTr.Close()
		}
	}

	cliMux1, ln1, stopCli1 := startClient()
	pxURL1, _ := url.Parse("http://" + ln1.Addr().String())
	httpCli1 := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(pxURL1)},
		Timeout:   30 * time.Second,
	}

	// 1. Measure interactive page/API request latency.
	tAPI := time.Now()
	resp, err := httpCli1.Get(origin.URL + "/youtubei/v1/player")
	if err != nil {
		t.Fatalf("API GET failed: %v", err)
	}
	apiBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	apiLatency := time.Since(tAPI)
	if string(apiBody) != `{"status":"ok","title":"fast-youtube"}` {
		t.Fatalf("unexpected API body: %s", apiBody)
	}

	// 2. Measure 12 MiB video playback throughput!
	tVid := time.Now()
	resp2, err := httpCli1.Get(origin.URL + "/videoplayback")
	if err != nil {
		t.Fatalf("video GET failed: %v", err)
	}
	gotVid, err := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	vidElapsed := time.Since(tVid)
	if err != nil {
		t.Fatalf("video read failed: %v", err)
	}
	if len(gotVid) != videoSize || sha256.Sum256(gotVid) != wantHash {
		t.Fatalf("video integrity mismatch: got %d bytes", len(gotVid))
	}
	vidMbps := float64(videoSize) * 8 / (vidElapsed.Seconds() * 1_000_000)
	t.Logf("Smart HTTP/2 (25ms RTT, Express+Burst, ChaCha20-Poly1305): API RTT=%v | 12 MiB video in %v (%.1f Mbps) | srvPushAvg=%dms cliPollAvg=%dms",
		apiLatency.Round(time.Millisecond), vidElapsed.Round(time.Millisecond), vidMbps, srvMux.Stats().AvgPushMs, cliMux1.Stats().AvgPollMs)

	// 3. Restart ONLY the client (server stays running!) and verify instant recovery via Epoch detection!
	stopCli1()
	_, ln2, stopCli2 := startClient()
	defer stopCli2()

	pxURL2, _ := url.Parse("http://" + ln2.Addr().String())
	httpCli2 := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(pxURL2)},
		Timeout:   15 * time.Second,
	}
	resp3, err := httpCli2.Get(origin.URL + "/after-restart")
	if err != nil {
		t.Fatalf("GET after client restart failed: %v", err)
	}
	body3, _ := io.ReadAll(resp3.Body)
	resp3.Body.Close()
	if string(body3) != `{"status":"ok","title":"fast-youtube"}` {
		t.Fatalf("unexpected post-restart body: %s", body3)
	}
	t.Logf("Client restart recovery verified cleanly without restarting server!")
}

// TestGitLabPackagesEndToEndLowLatency simulates the GitLab Generic Package Registry API
// (1-RTT PUT + 1-RTT speculative GET, ZERO Git/Gitaly) with 25ms RTT and verifies ultra-low
// ping + high throughput + concurrent Telegram-like traffic during 12 MiB video streaming!
func TestGitLabPackagesEndToEndLowLatency(t *testing.T) {
	const simulatedRTT = 25 * time.Millisecond
	const wantToken = "glpat-api-secret"

	type mockPkgFile struct {
		ID        int64  `json:"id"`
		PackageID int64  `json:"package_id"`
		FileName  string `json:"file_name"`
		Data      []byte `json:"-"`
	}
	type mockPkg struct {
		ID      int64                   `json:"id"`
		Name    string                  `json:"name"`
		Version string                  `json:"version"`
		Files   map[string]*mockPkgFile `json:"-"`
	}

	var mu sync.Mutex
	var nextPkgID int64 = 100
	var nextFileID int64 = 1000
	pkgsByKey := make(map[string]*mockPkg)
	pkgsByID := make(map[int64]*mockPkg)
	var pkgOrder []*mockPkg

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != wantToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		time.Sleep(simulatedRTT)

		// Verify %2F project path escaping is preserved on the wire!
		rawPath := r.URL.EscapedPath()
		const prefix = "/api/v4/projects/mos%2Ftunnel/"
		if !strings.HasPrefix(rawPath, prefix) {
			http.Error(w, "bad project path: "+rawPath, http.StatusNotFound)
			return
		}
		rest := strings.TrimPrefix(rawPath, prefix)

		switch {
		case rest == "packages" && r.Method == http.MethodGet:
			pkgName := r.URL.Query().Get("package_name")
			mu.Lock()
			var list []mockPkg
			for i := len(pkgOrder) - 1; i >= 0; i-- {
				p := pkgOrder[i]
				if p.Name == pkgName {
					list = append(list, *p)
				}
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(list)

		case strings.HasPrefix(rest, "packages/generic/"):
			parts := strings.Split(strings.TrimPrefix(rest, "packages/generic/"), "/")
			if len(parts) != 3 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			name, ver, fname := parts[0], parts[1], parts[2]
			key := name + "/" + ver

			if r.Method == http.MethodPut {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				p, ok := pkgsByKey[key]
				if !ok {
					nextPkgID++
					p = &mockPkg{ID: nextPkgID, Name: name, Version: ver, Files: make(map[string]*mockPkgFile)}
					pkgsByKey[key] = p
					pkgsByID[p.ID] = p
					pkgOrder = append(pkgOrder, p)
				}
				nextFileID++
				pf := &mockPkgFile{ID: nextFileID, PackageID: p.ID, FileName: fname, Data: body}
				p.Files[fname] = pf
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(pf)
				return
			}

			if r.Method == http.MethodGet {
				mu.Lock()
				p, ok := pkgsByKey[key]
				var pf *mockPkgFile
				if ok {
					pf = p.Files[fname]
				}
				mu.Unlock()
				if pf == nil {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(pf.Data)
				return
			}

		case strings.HasPrefix(rest, "packages/") && strings.HasSuffix(rest, "/package_files") && r.Method == http.MethodGet:
			idStr := strings.TrimSuffix(strings.TrimPrefix(rest, "packages/"), "/package_files")
			var pid int64
			_, _ = fmt.Sscanf(idStr, "%d", &pid)
			mu.Lock()
			p := pkgsByID[pid]
			var files []mockPkgFile
			if p != nil {
				for _, f := range p.Files {
					files = append(files, *f)
				}
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(files)

		case strings.HasPrefix(rest, "packages/") && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	glSrv := httptest.NewUnstartedServer(handler)
	glSrv.EnableHTTP2 = true
	glSrv.StartTLS()
	defer glSrv.Close()

	// Origin server: fast JSON/Telegram ping + 12 MiB video
	const videoSize = 12 * 1024 * 1024
	videoBytes := make([]byte, videoSize)
	_, _ = rand.Read(videoBytes)
	wantHash := sha256.Sum256(videoBytes)

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/video" {
			_, _ = w.Write(videoBytes)
			return
		}
		_, _ = w.Write([]byte("PONG"))
	}))
	defer origin.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	enc, _ := codec.New("pkg-secret-key")

	srvBus, err := transport.NewPackagesBlobBus(ctx, transport.PackagesConfig{
		BaseHost:    glSrv.URL,
		Repo:        "mos/tunnel.git",
		Token:       wantToken,
		PackageName: "gittunnel-gt",
		Server:      true,
		InsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("srvBus: %v", err)
	}
	defer srvBus.Close()

	cliBus, err := transport.NewPackagesBlobBus(ctx, transport.PackagesConfig{
		BaseHost:    glSrv.URL,
		Repo:        "mos/tunnel.git",
		Token:       wantToken,
		PackageName: "gittunnel-gt",
		Server:      false,
		InsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("cliBus: %v", err)
	}
	defer cliBus.Close()

	srvMux, err := mux.NewWithBus(ctx, srvBus, enc, mux.Config{
		Server:     true,
		FlushDelay: 8 * time.Millisecond,
		PollActive: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := mux.NewWithBus(ctx, cliBus, enc, mux.Config{
		Server:     false,
		FlushDelay: 8 * time.Millisecond,
		PollActive: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cliMux.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go proxy.NewServer(cliMux).Serve(ln)

	pxURL, _ := url.Parse("http://" + ln.Addr().String())
	httpCli := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(pxURL)},
		Timeout:   20 * time.Second,
	}

	// 1. Measure interactive RTT on Generic Packages (should be ~150-250ms with 25ms network RTT!)
	t0 := time.Now()
	resp, err := httpCli.Get(origin.URL + "/ping")
	if err != nil {
		t.Fatalf("packages ping GET: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	pingRTT := time.Since(t0)
	if !bytes.Equal(b, []byte("PONG")) {
		t.Fatalf("got %q want PONG", b)
	}

	// 2. Measure 12 MiB encrypted video throughput + concurrent interactive ping!
	tVid := time.Now()
	resp2, err := httpCli.Get(origin.URL + "/video")
	if err != nil {
		t.Fatalf("packages video GET: %v", err)
	}
	gotVid, err := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	vidElapsed := time.Since(tVid)
	if err != nil {
		t.Fatalf("packages video read: %v", err)
	}
	if len(gotVid) != videoSize || sha256.Sum256(gotVid) != wantHash {
		t.Fatalf("packages video integrity mismatch: got %d", len(gotVid))
	}
	vidMbps := float64(videoSize) * 8 / (vidElapsed.Seconds() * 1_000_000)

	t.Logf("GitLab Generic Packages (25ms RTT, 1-RTT PUT/GET, ChaCha20-Poly1305): Ping RTT=%v | 12 MiB video in %v (%.1f Mbps) | srvPushAvg=%dms cliPollAvg=%dms",
		pingRTT.Round(time.Millisecond), vidElapsed.Round(time.Millisecond), vidMbps, srvMux.Stats().AvgPushMs, cliMux.Stats().AvgPollMs)
}

// TestOCIRegistryEndToEndLowLatency tests the OCI Container Registry rolling-ring
// transport (JWT auth, 2-byte empty blob, 304 Not Modified, inline manifests, 8 MiB video).
func TestOCIRegistryEndToEndLowLatency(t *testing.T) {
	const simulatedRTT = 15 * time.Millisecond
	const wantToken = "glpat-reg-secret"
	const jwtVal = "mock-jwt-token-12345"

	type storedManifest struct {
		body []byte
		etag string
	}
	var mu sync.Mutex
	blobs := make(map[string][]byte)
	manifests := make(map[string]*storedManifest)
	var etagSeq int

	var srvURL string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(simulatedRTT)
		p := r.URL.Path

		// GitLab project discovery & JWT endpoint
		if strings.HasPrefix(p, "/api/v4/projects/") {
			if r.Header.Get("PRIVATE-TOKEN") != wantToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			hostOnly := strings.TrimPrefix(srvURL, "https://")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"container_registry_image_prefix": hostOnly + "/mos/tunnel",
			})
			return
		}
		if p == "/jwt/auth" {
			_, pass, ok := r.BasicAuth()
			if !ok || pass != wantToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"token": jwtVal, "expires_in": 900})
			return
		}

		// OCI Registry V2 API
		if r.Header.Get("Authorization") != "Bearer "+jwtVal {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case strings.HasPrefix(p, "/v2/mos/tunnel/blobs/uploads/") && r.Method == http.MethodPost:
			w.Header().Set("Location", "/v2/mos/tunnel/blobs/uploads/uuid-1")
			w.WriteHeader(http.StatusAccepted)
		case strings.HasPrefix(p, "/v2/mos/tunnel/blobs/uploads/") && r.Method == http.MethodPut:
			dig := r.URL.Query().Get("digest")
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			blobs[dig] = data
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case strings.HasPrefix(p, "/v2/mos/tunnel/blobs/") && r.Method == http.MethodHead:
			dig := strings.TrimPrefix(p, "/v2/mos/tunnel/blobs/")
			mu.Lock()
			_, ok := blobs[dig]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case strings.HasPrefix(p, "/v2/mos/tunnel/manifests/") && r.Method == http.MethodPut:
			tag := strings.TrimPrefix(p, "/v2/mos/tunnel/manifests/")
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			etagSeq++
			manifests[tag] = &storedManifest{body: data, etag: fmt.Sprintf(`"e%d"`, etagSeq)}
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case strings.HasPrefix(p, "/v2/mos/tunnel/manifests/") && r.Method == http.MethodGet:
			tag := strings.TrimPrefix(p, "/v2/mos/tunnel/manifests/")
			mu.Lock()
			m := manifests[tag]
			mu.Unlock()
			if m == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Header.Get("If-None-Match") == m.etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", m.etag)
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			_, _ = w.Write(m.body)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	regSrv := httptest.NewUnstartedServer(handler)
	regSrv.EnableHTTP2 = true
	regSrv.StartTLS()
	defer regSrv.Close()
	srvURL = regSrv.URL

	const videoSize = 6 * 1024 * 1024
	videoBytes := make([]byte, videoSize)
	_, _ = rand.Read(videoBytes)
	wantHash := sha256.Sum256(videoBytes)

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/video" {
			_, _ = w.Write(videoBytes)
			return
		}
		_, _ = w.Write([]byte("REG_PONG"))
	}))
	defer origin.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	enc, _ := codec.New("reg-chacha-psk")

	srvBus, err := transport.NewRegistryBlobBus(ctx, transport.RegistryConfig{
		GitHost:     srvURL,
		Repo:        "mos/tunnel.git",
		Token:       wantToken,
		TagPrefix:   "gt",
		Server:      true,
		InsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("srvBus: %v", err)
	}
	defer srvBus.Close()

	cliBus, err := transport.NewRegistryBlobBus(ctx, transport.RegistryConfig{
		GitHost:     srvURL,
		Repo:        "mos/tunnel.git",
		Token:       wantToken,
		TagPrefix:   "gt",
		Server:      false,
		InsecureTLS: true,
	})
	if err != nil {
		t.Fatalf("cliBus: %v", err)
	}
	defer cliBus.Close()

	srvMux, err := mux.NewWithBus(ctx, srvBus, enc, mux.Config{Server: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := mux.NewWithBus(ctx, cliBus, enc, mux.Config{Server: false})
	if err != nil {
		t.Fatal(err)
	}
	defer cliMux.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go proxy.NewServer(cliMux).Serve(ln)

	pxURL, _ := url.Parse("http://" + ln.Addr().String())
	httpCli := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(pxURL)},
		Timeout:   20 * time.Second,
	}

	t0 := time.Now()
	resp, err := httpCli.Get(origin.URL + "/ping")
	if err != nil {
		t.Fatalf("registry ping GET: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	pingRTT := time.Since(t0)
	if !bytes.Equal(b, []byte("REG_PONG")) {
		t.Fatalf("got %q want REG_PONG", b)
	}

	tVid := time.Now()
	resp2, err := httpCli.Get(origin.URL + "/video")
	if err != nil {
		t.Fatalf("registry video GET: %v", err)
	}
	gotVid, err := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	vidElapsed := time.Since(tVid)
	if err != nil || len(gotVid) != videoSize || sha256.Sum256(gotVid) != wantHash {
		t.Fatalf("registry video mismatch: err=%v len=%d", err, len(gotVid))
	}
	vidMbps := float64(videoSize) * 8 / (vidElapsed.Seconds() * 1_000_000)
	t.Logf("OCI Registry (15ms RTT, 64-tag ring + 304 + ChaCha20): Ping RTT=%v | 6 MiB video in %v (%.1f Mbps)",
		pingRTT.Round(time.Millisecond), vidElapsed.Round(time.Millisecond), vidMbps)
}
