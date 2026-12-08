package clientengine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/mux"
	"gittunnel/internal/proxy"
	"gittunnel/internal/transport"
	"gittunnel/internal/tun"
)

// Profile stores all user-editable connection parameters and serializes cleanly
// both to local JSON config files and shareable `gittunnel://` links.
type Profile struct {
	Transport   string `json:"transport"` // "packages" | "https" | "ssh"
	GitServer   string `json:"gitserver"` // e.g. "hub.mos.ru"
	UserAndRepo string `json:"repo"`      // e.g. "username/repository.git"
	Token       string `json:"token"`     // Mos.Hub Personal/Project Access Token
	HTTPUser    string `json:"http_user"` // default "oauth2"
	KeyFile     string `json:"keyfile"`   // for ssh transport
	PSK         string `json:"psk"`       // ChaCha20-Poly1305 shared secret
	Branch      string `json:"branch"`    // default "gt"
	Listen      string `json:"listen"`    // default "127.0.0.1:1080"
	Lanes       int    `json:"lanes"`     // 0 = auto
	PollMs      int    `json:"poll_ms"`   // 0 = auto
	AutoProxy   bool   `json:"auto_proxy"`
	AutoConnect bool   `json:"auto_connect"`
	TunSock     string `json:"-"` // Android abstract unix socket name (runtime only)
}

// DefaultProfile returns a clean universal default profile (credentials entered by user in Settings).
func DefaultProfile() Profile {
	return Profile{
		Transport:   "registry",
		GitServer:   "hub.mos.ru",
		UserAndRepo: "",
		Token:       "",
		HTTPUser:    "oauth2",
		PSK:         "",
		Branch:      "gt2",
		Listen:      "127.0.0.1:1080",
		AutoProxy:   true,
	}
}

// EncodeShareURI encodes non-local profile fields into a compact `gittunnel://` share link
// so Windows and Android apps can sync settings with 1 click!
func (p Profile) EncodeShareURI() (string, error) {
	cp := p
	cp.KeyFile = ""
	cp.TunSock = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	return "gittunnel://" + base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeShareURI decodes a `gittunnel://...` share link or raw JSON string into a Profile.
func DecodeShareURI(s string) (Profile, error) {
	s = strings.TrimSpace(s)
	var raw []byte
	var err error
	if strings.HasPrefix(s, "gittunnel://") {
		payload := strings.TrimPrefix(s, "gittunnel://")
		raw, err = base64.RawURLEncoding.DecodeString(payload)
		if err != nil {
			raw, err = base64.URLEncoding.DecodeString(payload)
		}
		if err != nil {
			return Profile{}, fmt.Errorf("invalid gittunnel:// link: %w", err)
		}
	} else {
		raw = []byte(s)
	}
	p := DefaultProfile()
	if err := json.Unmarshal(raw, &p); err != nil {
		return Profile{}, fmt.Errorf("invalid profile JSON: %w", err)
	}
	if p.Listen == "" {
		p.Listen = "127.0.0.1:1080"
	}
	if p.Branch == "" {
		p.Branch = "gt2"
	}
	if p.HTTPUser == "" {
		p.HTTPUser = "oauth2"
	}
	return p, nil
}

// State represents the client engine lifecycle state.
type State string

const (
	StateDisconnected State = "disconnected"
	StateConnecting   State = "connecting"
	StateConnected    State = "connected"
	StateError        State = "error"
)

// Snapshot is returned to the Windows/Android UI every second.
type Snapshot struct {
	State         State     `json:"state"`
	Error         string    `json:"error,omitempty"`
	TransportName string    `json:"transport_name,omitempty"`
	Listen        string    `json:"listen,omitempty"`
	UptimeSec     int64     `json:"uptime_sec"`
	TxMbps        float64   `json:"tx_mbps"`
	RxMbps        float64   `json:"rx_mbps"`
	Stats         mux.Stats `json:"stats"`
	TunActive     bool      `json:"tun_active"`
}

// LogRing captures recent log lines safely for UI display.
type LogRing struct {
	mu    sync.Mutex
	lines []string
	max   int
}

func NewLogRing(max int) *LogRing {
	return &LogRing{max: max}
}

func (r *LogRing) Write(p []byte) (int, error) {
	text := strings.TrimRight(string(p), "\r\n")
	if text != "" {
		r.mu.Lock()
		for _, line := range strings.Split(text, "\n") {
			line = strings.TrimRight(line, "\r")
			if line == "" {
				continue
			}
			r.lines = append(r.lines, line)
			if len(r.lines) > r.max {
				r.lines = r.lines[len(r.lines)-r.max:]
			}
		}
		r.mu.Unlock()
	}
	return len(p), nil
}

func (r *LogRing) Lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.lines))
	copy(out, r.lines)
	return out
}

// Engine manages a toggleable client tunnel session (on/off on the fly) with live stats.
type Engine struct {
	mu            sync.Mutex
	state         State
	lastErr       string
	transportName string
	listenAddr    string
	startedAt     time.Time
	tunActive     bool

	cancel   context.CancelFunc
	bus      transport.BlobBus
	m        *mux.Mux
	ln       net.Listener
	tunClose func() error

	// Rate computation
	rateMu    sync.Mutex
	prevTx    uint64
	prevRx    uint64
	prevTime  time.Time
	lastTxBps float64
	lastRxBps float64

	Logs     *LogRing
	OnChange func(State)
}

func New(extraLogWriter io.Writer) *Engine {
	ring := NewLogRing(300)
	if extraLogWriter != nil {
		log.SetOutput(io.MultiWriter(extraLogWriter, ring))
	} else {
		log.SetOutput(ring)
	}
	return &Engine{
		state: StateDisconnected,
		Logs:  ring,
	}
}

func (e *Engine) notify(st State) {
	if cb := e.OnChange; cb != nil {
		go cb(st)
	}
}

// Start connects the tunnel cleanly. Safe to call repeatedly after Stop().
func (e *Engine) Start(p Profile) error {
	e.mu.Lock()
	if e.state == StateConnecting || e.state == StateConnected {
		e.mu.Unlock()
		return nil
	}
	e.state = StateConnecting
	e.lastErr = ""
	e.transportName = ""
	e.tunActive = false
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	e.mu.Unlock()
	e.notify(StateConnecting)

	fail := func(err error) error {
		log.Printf("[engine] start failed: %v", err)
		cancel()
		e.mu.Lock()
		e.state = StateError
		e.lastErr = err.Error()
		e.cancel = nil
		e.mu.Unlock()
		e.notify(StateError)
		return err
	}

	if p.GitServer == "" {
		p.GitServer = "hub.mos.ru"
	}
	if strings.TrimSpace(p.UserAndRepo) == "" {
		return fail(errors.New("укажите репозиторий (user/repo.git) во вкладке «Настройки»"))
	}
	if p.Branch == "" {
		p.Branch = "gt2"
	}
	if p.Listen == "" {
		p.Listen = "127.0.0.1:1080"
	}
	if p.HTTPUser == "" {
		p.HTTPUser = "oauth2"
	}

	enc, err := codec.New(p.PSK)
	if err != nil {
		return fail(err)
	}

	trMode := strings.ToLower(strings.TrimSpace(p.Transport))
	if trMode == "" || trMode == "auto" {
		if p.Token != "" {
			trMode = "registry"
		} else {
			trMode = "ssh"
		}
	}
	if (trMode == "registry" || trMode == "reg" || trMode == "packages" || trMode == "pkg" || trMode == "https") && strings.TrimSpace(p.Token) == "" {
		return fail(errors.New("укажите токен доступа (glpat-...) во вкладке «Настройки»"))
	}

	var bus transport.BlobBus
	switch trMode {
	case "registry", "reg":
		bus, err = transport.NewRegistryBlobBus(ctx, transport.RegistryConfig{
			GitHost:   p.GitServer,
			Repo:      p.UserAndRepo,
			Username:  p.HTTPUser,
			Token:     p.Token,
			TagPrefix: p.Branch,
			Server:    false,
		})
	case "packages", "pkg":
		bus, err = transport.NewPackagesBlobBus(ctx, transport.PackagesConfig{
			BaseHost:    p.GitServer,
			Repo:        p.UserAndRepo,
			Token:       p.Token,
			PackageName: "gittunnel-" + p.Branch,
			Server:      false,
		})
	case "https", "http":
		repoNorm := strings.TrimPrefix(strings.TrimSpace(p.UserAndRepo), "/")
		if !strings.HasSuffix(repoNorm, ".git") {
			repoNorm += ".git"
		}
		scheme := "https"
		if trMode == "http" {
			scheme = "http"
		}
		baseURL := fmt.Sprintf("%s://%s/%s", scheme, strings.TrimRight(p.GitServer, "/"), repoNorm)
		var tr transport.Transport
		tr, err = transport.NewHTTPSTransport(transport.HTTPSConfig{
			BaseURL:  baseURL,
			Username: p.HTTPUser,
			Token:    p.Token,
		})
		if err == nil {
			effLanes := p.Lanes
			if effLanes <= 0 {
				effLanes = 2
			}
			bus, err = transport.NewGitBlobBus(ctx, tr, p.Branch, false, effLanes, true, "")
			if err != nil {
				_ = tr.Close()
			}
		}
	case "ssh":
		repoNorm := strings.TrimPrefix(strings.TrimSpace(p.UserAndRepo), "/")
		if !strings.HasSuffix(repoNorm, ".git") {
			repoNorm += ".git"
		}
		var tr transport.Transport
		tr, err = transport.NewSSHTransport(transport.SSHConfig{
			Host:     p.GitServer,
			User:     "git",
			Repo:     repoNorm,
			KeyFile:  p.KeyFile,
			PoolSize: 3,
		})
		if err == nil {
			effLanes := p.Lanes
			if effLanes <= 0 {
				effLanes = 2
			}
			bus, err = transport.NewGitBlobBus(ctx, tr, p.Branch, false, effLanes, true, "")
			if err != nil {
				_ = tr.Close()
			}
		}
	default:
		err = fmt.Errorf("unknown transport %q", p.Transport)
	}
	if err != nil {
		return fail(err)
	}

	if ctx.Err() != nil {
		_ = bus.Close()
		return errors.New("cancelled")
	}

	m, err := mux.NewWithBus(ctx, bus, enc, mux.Config{
		Server:       false,
		BranchPrefix: p.Branch,
		TxLanes:      p.Lanes,
		PollActive:   time.Duration(p.PollMs) * time.Millisecond,
	})
	if err != nil {
		_ = bus.Close()
		return fail(err)
	}

	ln, err := net.Listen("tcp", p.Listen)
	if err != nil {
		_ = m.Close()
		_ = bus.Close()
		return fail(fmt.Errorf("listen %s: %w", p.Listen, err))
	}

	var tunClose func() error
	tunActive := false
	if p.TunSock != "" {
		tc, terr := tun.StartFromUnixSocket(ctx, p.TunSock, m)
		if terr != nil {
			_ = ln.Close()
			_ = m.Close()
			_ = bus.Close()
			return fail(fmt.Errorf("tun init: %w", terr))
		}
		tunClose = tc
		tunActive = true
	}

	e.mu.Lock()
	if ctx.Err() != nil {
		e.mu.Unlock()
		if tunClose != nil {
			_ = tunClose()
		}
		_ = ln.Close()
		_ = m.Close()
		_ = bus.Close()
		return errors.New("cancelled")
	}
	e.bus = bus
	e.m = m
	e.ln = ln
	e.tunClose = tunClose
	e.tunActive = tunActive
	e.transportName = bus.Name()
	e.listenAddr = ln.Addr().String()
	e.startedAt = time.Now()
	e.state = StateConnected
	e.mu.Unlock()

	e.rateMu.Lock()
	e.prevTx = 0
	e.prevRx = 0
	e.prevTime = time.Now()
	e.lastTxBps = 0
	e.lastRxBps = 0
	e.rateMu.Unlock()

	log.Printf("[client] connected | transport=%s | proxy=%s | tun=%v", bus.Name(), ln.Addr().String(), tunActive)
	e.notify(StateConnected)

	px := proxy.NewServer(m)
	go func() {
		_ = px.Serve(ln)
	}()
	return nil
}

// Stop gracefully tears down the tunnel, proxy listener, TUN stack, and cleans up remote session files.
func (e *Engine) Stop() {
	e.mu.Lock()
	cancel := e.cancel
	ln := e.ln
	tunClose := e.tunClose
	m := e.m
	bus := e.bus
	wasRunning := e.state != StateDisconnected

	e.cancel = nil
	e.ln = nil
	e.tunClose = nil
	e.m = nil
	e.bus = nil
	e.tunActive = false
	e.state = StateDisconnected
	e.lastErr = ""
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if tunClose != nil {
		_ = tunClose()
	}
	if m != nil {
		_ = m.Close()
	}
	if bus != nil {
		_ = bus.Close()
	}
	if wasRunning {
		log.Printf("[client] disconnected cleanly")
		e.notify(StateDisconnected)
	}
}

// Snapshot returns live telemetry including smoothed TX/RX Mbps.
func (e *Engine) Snapshot() Snapshot {
	e.mu.Lock()
	st := e.state
	lastErr := e.lastErr
	trName := e.transportName
	listen := e.listenAddr
	started := e.startedAt
	tunAct := e.tunActive
	m := e.m
	e.mu.Unlock()

	snap := Snapshot{
		State:         st,
		Error:         lastErr,
		TransportName: trName,
		Listen:        listen,
		TunActive:     tunAct,
	}
	if st == StateConnected && !started.IsZero() {
		snap.UptimeSec = int64(time.Since(started).Seconds())
	}
	if m != nil {
		cur := m.Stats()
		snap.Stats = cur

		e.rateMu.Lock()
		now := time.Now()
		dt := now.Sub(e.prevTime).Seconds()
		if dt >= 0.4 {
			if cur.TxBytes >= e.prevTx {
				e.lastTxBps = float64(cur.TxBytes-e.prevTx) * 8 / (dt * 1_000_000)
			}
			if cur.RxBytes >= e.prevRx {
				e.lastRxBps = float64(cur.RxBytes-e.prevRx) * 8 / (dt * 1_000_000)
			}
			e.prevTx = cur.TxBytes
			e.prevRx = cur.RxBytes
			e.prevTime = now
		}
		snap.TxMbps = e.lastTxBps
		snap.RxMbps = e.lastRxBps
		e.rateMu.Unlock()
	}
	return snap
}
