package transport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/http2"

	"gittunnel/internal/gitwire"
)

// RateLimitError is returned when the Git HTTP server responds with HTTP 429.
type RateLimitError struct {
	RetryAfter time.Duration
	Msg        string
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("rate limited (retry after %v): %s", e.RetryAfter, e.Msg)
}

// HTTPSConfig configures the persistent Smart HTTP/2 Git transport (works over port 443!).
type HTTPSConfig struct {
	BaseURL         string // e.g. "https://hub.mos.ru/username/repository.git"
	Username        string // e.g. "oauth2" or Mos.Hub username
	Token           string // Personal Access Token (read_repository + write_repository)
	InsecureTLS     bool   // skip TLS certificate verification if needed
	OpTimeout       time.Duration
	MaxConnsPerHost int
}

// HTTPSTransport speaks Smart HTTP/2 Git directly over SEPARATE persistent RX and TX
// TLS connections so large uploads NEVER head-of-line block incoming polls/downloads!
type HTTPSTransport struct {
	cfg      HTTPSConfig
	baseURL  string
	rxClient *http.Client
	rxTr     *http.Transport
	txClient *http.Client
	txTr     *http.Transport
}

func newDedicatedHTTP2Transport(insecureTLS bool, maxConns int, respHeaderTimeout time.Duration) *http.Transport {
	dialer := &net.Dialer{
		Timeout:       10 * time.Second,
		KeepAlive:     20 * time.Second,
		FallbackDelay: 100 * time.Millisecond,
	}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialNoDelay(dialer),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   maxConns,
		MaxConnsPerHost:       maxConns * 2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: respHeaderTimeout,
		DisableCompression:    true, // avoid double-compressing raw packfiles
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: insecureTLS, //nolint:gosec
			RootCAs:            loadSystemOrAndroidRootCAs(),
			ClientSessionCache: tls.NewLRUClientSessionCache(64),
			MinVersion:         tls.VersionTLS12,
		},
	}
	if h2t, err := http2.ConfigureTransports(tr); err == nil {
		h2t.ReadIdleTimeout = 20 * time.Second
		h2t.PingTimeout = 8 * time.Second
	}
	return tr
}

// NewHTTPSTransport creates a Smart HTTP/2 transport with isolated RX & TX connection pools.
func NewHTTPSTransport(cfg HTTPSConfig) (*HTTPSTransport, error) {
	if cfg.BaseURL == "" {
		return nil, errors.New("https: BaseURL is required")
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 25 * time.Second
	}
	if cfg.MaxConnsPerHost <= 0 {
		cfg.MaxConnsPerHost = 8
	}
	if cfg.Username == "" && cfg.Token != "" {
		cfg.Username = "oauth2"
	}

	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	rxTr := newDedicatedHTTP2Transport(cfg.InsecureTLS, cfg.MaxConnsPerHost, 10*time.Second)
	txTr := newDedicatedHTTP2Transport(cfg.InsecureTLS, cfg.MaxConnsPerHost, 18*time.Second)

	pollTimeout := 15 * time.Second
	if cfg.OpTimeout < pollTimeout {
		pollTimeout = cfg.OpTimeout
	}

	return &HTTPSTransport{
		cfg:     cfg,
		baseURL: baseURL,
		rxTr:    rxTr,
		rxClient: &http.Client{
			Transport: rxTr,
			Timeout:   pollTimeout,
		},
		txTr: txTr,
		txClient: &http.Client{
			Transport: txTr,
			Timeout:   cfg.OpTimeout,
		},
	}, nil
}

func dialNoDelay(d *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		target := resolvePinnedAddr(addr)
		c, err := d.DialContext(ctx, network, target)
		if err != nil {
			return nil, err
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			_ = tc.SetKeepAlive(true)
			_ = tc.SetKeepAlivePeriod(20 * time.Second)
		}
		return c, nil
	}
}

func (t *HTTPSTransport) Name() string {
	return fmt.Sprintf("smart-https-h2(%s)", t.baseURL)
}

func (t *HTTPSTransport) applyAuth(req *http.Request) {
	req.Header.Set("User-Agent", "git/2.45.0")
	if t.cfg.Token != "" || t.cfg.Username != "" {
		req.SetBasicAuth(t.cfg.Username, t.cfg.Token)
	}
}

func isTransientConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "goaway") ||
		strings.Contains(msg, "client connection lost") ||
		strings.Contains(msg, "use of closed network connection")
}

func doWithReconnectRetry(ctx context.Context, client *http.Client, makeReq func() (*http.Request, error)) (*http.Response, error) {
	req, err := makeReq()
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil && ctx.Err() == nil && isTransientConnErr(err) {
		// Immediate 1-shot reconnect retry for dropped idle HTTP/2 streams.
		req2, err2 := makeReq()
		if err2 != nil {
			return nil, err
		}
		return client.Do(req2)
	}
	return resp, err
}

func checkHTTPStatus(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	msg := strings.TrimSpace(string(body))
	if resp.StatusCode == http.StatusTooManyRequests {
		retry := 2 * time.Second
		if ra := resp.Header.Get("Retry-After"); ra != "" {
			if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
				retry = time.Duration(secs) * time.Second
			}
		}
		return &RateLimitError{RetryAfter: retry, Msg: msg}
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("http %d auth failed (check -token and -http-user): %s", resp.StatusCode, msg)
	}
	return fmt.Errorf("http %d: %s", resp.StatusCode, msg)
}

func (t *HTTPSTransport) getRefs(ctx context.Context, service string) (*gitwire.RefAdvertisement, error) {
	u := fmt.Sprintf("%s/info/refs?service=%s", t.baseURL, service)
	resp, err := doWithReconnectRetry(ctx, t.rxClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		t.applyAuth(req)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := checkHTTPStatus(resp); err != nil {
		return nil, err
	}
	return gitwire.ParseRefAdvertisement(resp.Body)
}

// LsRefs fetches remote refs matching prefix in 1 HTTP/2 GET RTT.
func (t *HTTPSTransport) LsRefs(ctx context.Context, prefix string) (map[string]string, error) {
	ad, err := t.getRefs(ctx, "git-upload-pack")
	if err != nil {
		return nil, err
	}
	return filterRefs(ad.Refs, prefix), nil
}

// PollAndFetch polls /info/refs (1 HTTP/2 RTT) on the dedicated RX socket and only
// fires POST /git-upload-pack if one or more peer refs changed.
func (t *HTTPSTransport) PollAndFetch(ctx context.Context, prefix string, known map[string][20]byte) (map[string][20]byte, []gitwire.ExtractedBlob, error) {
	ad, err := t.getRefs(ctx, "git-upload-pack")
	if err != nil {
		return nil, nil, err
	}

	wants, haves, stopAt, updated := diffRefs(ad.Refs, prefix, known)
	if len(wants) == 0 {
		return nil, nil, nil
	}

	var body bytes.Buffer
	caps := buildUploadCaps(ad.Caps)
	for i, w := range wants {
		if i == 0 {
			body.Write(gitwire.AppendPktString(nil, fmt.Sprintf("want %s %s\n", gitwire.SHAToHex(w), caps)))
		} else {
			body.Write(gitwire.AppendPktString(nil, fmt.Sprintf("want %s\n", gitwire.SHAToHex(w))))
		}
	}
	body.WriteString("0000")
	for _, h := range haves {
		body.Write(gitwire.AppendPktString(nil, fmt.Sprintf("have %s\n", gitwire.SHAToHex(h))))
	}
	body.Write(gitwire.AppendPktString(nil, "done\n"))
	reqBytes := body.Bytes()

	resp, err := doWithReconnectRetry(ctx, t.rxClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.baseURL+"/git-upload-pack", bytes.NewReader(reqBytes))
		if err != nil {
			return nil, err
		}
		t.applyAuth(req)
		req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
		req.Header.Set("Accept", "application/x-git-upload-pack-result")
		return req, nil
	})
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	if err := checkHTTPStatus(resp); err != nil {
		return nil, nil, err
	}

	packData, err := gitwire.ReadUploadPackV1(bufio.NewReaderSize(resp.Body, 64*1024))
	if err != nil {
		return nil, nil, fmt.Errorf("https upload-pack: %w", err)
	}
	if len(packData) == 0 {
		return updated, nil, nil
	}
	blobs, err := gitwire.ExtractBatchBlobs(packData, wants, stopAt)
	if err != nil {
		return nil, nil, err
	}
	return updated, blobs, nil
}

// PushCommit performs a direct 1-RTT stateless Smart HTTP POST /git-receive-pack
// over the dedicated TX socket so pushes never stall incoming polls/downloads.
func (t *HTTPSTransport) PushCommit(ctx context.Context, ref string, oldSHA, newSHA [20]byte, pack []byte) (*PushResult, error) {
	oldHex := gitwire.ZeroSHA
	if !gitwire.IsZeroSHA(oldSHA) {
		oldHex = gitwire.SHAToHex(oldSHA)
	}
	cmdLine := fmt.Sprintf("%s %s %s\x00report-status\n", oldHex, gitwire.SHAToHex(newSHA), ref)
	var wire bytes.Buffer
	wire.Grow(len(cmdLine) + 12 + len(pack))
	wire.Write(gitwire.AppendPktString(nil, cmdLine))
	wire.WriteString("0000")
	wire.Write(pack)
	wireBytes := wire.Bytes()

	resp, err := doWithReconnectRetry(ctx, t.txClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.baseURL+"/git-receive-pack", bytes.NewReader(wireBytes))
		if err != nil {
			return nil, err
		}
		t.applyAuth(req)
		req.Header.Set("Content-Type", "application/x-git-receive-pack-request")
		req.Header.Set("Accept", "application/x-git-receive-pack-result")
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := checkHTTPStatus(resp); err != nil {
		return nil, err
	}

	unpackOK, refErrs, err := gitwire.ParseReportStatus(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("https receive-pack status: %w", err)
	}
	res := &PushResult{
		Ref:    ref,
		NewSHA: newSHA,
	}
	if reason, bad := refErrs[ref]; bad {
		res.NonFF, res.StaleOld = classifyRefRejection(reason)
		return res, fmt.Errorf("push %s rejected: %s", ref, reason)
	}
	if !unpackOK {
		if msg, ok := refErrs["__unpack__"]; ok {
			return res, fmt.Errorf("push %s unpack failed: %s", ref, msg)
		}
		return res, fmt.Errorf("push %s failed: unpack not ok", ref)
	}
	return res, nil
}

func (t *HTTPSTransport) Close() error {
	t.rxTr.CloseIdleConnections()
	t.txTr.CloseIdleConnections()
	return nil
}
