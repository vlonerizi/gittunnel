package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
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

const (
	expressRingSize = 128
	bulkRingSize    = 256
	bulkSocketCount = 3

	ociManifestMT = "application/vnd.oci.image.manifest.v1+json"
	ociEmptyMT    = "application/vnd.oci.empty.v1+json"

	// Express hedged dual-socket staggers:
	//   - RX: fire 2nd socket at 18ms for ultra-low polling latency
	//   - TX: fire idempotent 2nd socket at 220ms ONLY on rare tail stalls (>98% finish in 35-60ms!)
	expressHedgeStagger   = 18 * time.Millisecond
	expressTxHedgeStagger = 220 * time.Millisecond
)

var (
	emptyBlobBytes  = []byte("{}")
	emptyBlobDigest = func() string {
		h := sha256.Sum256(emptyBlobBytes)
		return "sha256:" + hex.EncodeToString(h[:])
	}()

	// Pre-computed OCI manifest static prefix (zero reflection on hot path!).
	ociManifestPrefix = []byte(fmt.Sprintf(
		`{"schemaVersion":2,"mediaType":"%s","config":{"mediaType":"%s","digest":"%s","size":2},"layers":[{"mediaType":"application/octet-stream","digest":"%s","size":2}],"annotations":{`,
		ociManifestMT, ociEmptyMT, emptyBlobDigest, emptyBlobDigest,
	))
	ociManifestSuffix = []byte(`}}`)
)

// RegistryConfig configures the V2 Dual-Plane OCI Container Registry transport
// (talks directly to GitLab's native Go Container Registry, e.g. registry-hub.mos.ru,
// with isolated Express & Bulk HTTP/2 socket pools and 64+256 slot rolling rings).
type RegistryConfig struct {
	GitHost      string // e.g. "hub.mos.ru"
	RegistryHost string // optional override (auto-discovered via GitLab API -> "registry-hub.mos.ru")
	Repo         string // e.g. "username/repository.git"
	Username     string // default "oauth2"
	Token        string // Token with read_registry + write_registry (+ read_api for auto-discovery)
	TagPrefix    string // e.g. "gt2"
	Server       bool
	InsecureTLS  bool
}

type ociDescriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int    `json:"size"`
}

type ociManifest struct {
	SchemaVersion int               `json:"schemaVersion"`
	MediaType     string            `json:"mediaType"`
	Config        ociDescriptor     `json:"config"`
	Layers        []ociDescriptor   `json:"layers"`
	Annotations   map[string]string `json:"annotations,omitempty"`
}

// RegistryBlobBus implements DualPlaneBus over OCI Container Registry manifests:
//   - Express Plane (64-slot ring): isolated 1x TX + 2x hedged RX TCP/HTTP2 sockets
//   - Bulk Plane (256-slot ring):   isolated 3x TX + 3x RX TCP/HTTP2 sockets (200+ Mbps capable)
//   - Control client:               dedicated socket for JWT auth + background beacon watcher
type RegistryBlobBus struct {
	cfg          RegistryConfig
	gitBase      string
	registryBase string
	repoPath     string
	tagPrefix    string
	txDir        string
	rxDir        string
	myVersion    string

	ctrlClient *http.Client
	ctrlTr     *http.Transport

	expTxClient  *http.Client
	expTxTr      *http.Transport
	expTxClient2 *http.Client
	expTxTr2     *http.Transport
	expRxClient1 *http.Client
	expRxTr1     *http.Transport
	expRxClient2 *http.Client
	expRxTr2     *http.Transport

	bulkTxClients []*http.Client
	bulkTxTrs     []*http.Transport
	bulkRxClients []*http.Client
	bulkRxTrs     []*http.Transport

	jwtMu     sync.Mutex
	jwtToken  string
	jwtExpiry time.Time

	rxMu          sync.Mutex
	myVersionTS   int64
	peerVersion   string
	peerVersionTS int64
	initExpSeq    uint64
	initBulkSeq   uint64
	expSlotETags  [expressRingSize]string
	bulkSlotETags [bulkRingSize]string
	headETag      string

	// Legacy single-plane Poll fallback state (used only if called via BlobBus.Poll)
	legacyNextSeq uint64
}

var _ DualPlaneBus = (*RegistryBlobBus)(nil)

func sanitizeTagPart(s string) string {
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
		return "gt2"
	}
	return res
}

// NewRegistryBlobBus discovers the Container Registry host, acquires a JWT Bearer token,
// ensures the 2-byte empty blob exists, publishes our v2 session beacon, and syncs with peer.
func NewRegistryBlobBus(ctx context.Context, cfg RegistryConfig) (*RegistryBlobBus, error) {
	if cfg.GitHost == "" {
		return nil, errors.New("registry: GitHost is required")
	}
	if cfg.Token == "" {
		return nil, errors.New("registry: -token (with read_registry + write_registry) is required")
	}
	if cfg.Username == "" {
		cfg.Username = "oauth2"
	}

	gitBase := strings.TrimRight(cfg.GitHost, "/")
	if !strings.HasPrefix(gitBase, "http://") && !strings.HasPrefix(gitBase, "https://") {
		gitBase = "https://" + gitBase
	}
	repoPath := strings.ToLower(strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(cfg.Repo), ".git"), "/"))
	if repoPath == "" {
		return nil, errors.New("registry: -userandrepo is required")
	}

	txDir, rxDir := "c2s", "s2c"
	if cfg.Server {
		txDir, rxDir = "s2c", "c2s"
	}

	ctrlTr := newDedicatedHTTP2Transport(cfg.InsecureTLS, 4, 8*time.Second)
	expTxTr := newDedicatedHTTP2Transport(cfg.InsecureTLS, 4, 6*time.Second)
	expTxTr2 := newDedicatedHTTP2Transport(cfg.InsecureTLS, 4, 6*time.Second)
	expRxTr1 := newDedicatedHTTP2Transport(cfg.InsecureTLS, 4, 5*time.Second)
	expRxTr2 := newDedicatedHTTP2Transport(cfg.InsecureTLS, 4, 5*time.Second)

	bulkTxTrs := make([]*http.Transport, bulkSocketCount)
	bulkTxClients := make([]*http.Client, bulkSocketCount)
	bulkRxTrs := make([]*http.Transport, bulkSocketCount)
	bulkRxClients := make([]*http.Client, bulkSocketCount)
	for i := 0; i < bulkSocketCount; i++ {
		bulkTxTrs[i] = newDedicatedHTTP2Transport(cfg.InsecureTLS, 6, 12*time.Second)
		bulkTxClients[i] = &http.Client{Transport: bulkTxTrs[i], Timeout: 20 * time.Second}
		bulkRxTrs[i] = newDedicatedHTTP2Transport(cfg.InsecureTLS, 6, 10*time.Second)
		bulkRxClients[i] = &http.Client{Transport: bulkRxTrs[i], Timeout: 16 * time.Second}
	}

	nowMs := time.Now().UnixMilli()
	r := &RegistryBlobBus{
		cfg:           cfg,
		gitBase:       gitBase,
		repoPath:      repoPath,
		tagPrefix:     sanitizeTagPart(cfg.TagPrefix),
		txDir:         txDir,
		rxDir:         rxDir,
		myVersion:     fmt.Sprintf("%s-%d", txDir, nowMs),
		myVersionTS:   nowMs,
		ctrlTr:        ctrlTr,
		ctrlClient:    &http.Client{Transport: ctrlTr, Timeout: 12 * time.Second},
		expTxTr:       expTxTr,
		expTxClient:   &http.Client{Transport: expTxTr, Timeout: 10 * time.Second},
		expTxTr2:      expTxTr2,
		expTxClient2:  &http.Client{Transport: expTxTr2, Timeout: 10 * time.Second},
		expRxTr1:      expRxTr1,
		expRxClient1:  &http.Client{Transport: expRxTr1, Timeout: 8 * time.Second},
		expRxTr2:      expRxTr2,
		expRxClient2:  &http.Client{Transport: expRxTr2, Timeout: 8 * time.Second},
		bulkTxTrs:     bulkTxTrs,
		bulkTxClients: bulkTxClients,
		bulkRxTrs:     bulkRxTrs,
		bulkRxClients: bulkRxClients,
		initExpSeq:    1,
		initBulkSeq:   1,
		legacyNextSeq: 1,
	}

	regBase, discoveredRepo := r.resolveRegistryHost(ctx)
	r.registryBase = regBase
	if discoveredRepo != "" {
		r.repoPath = strings.ToLower(discoveredRepo)
	}

	if _, err := r.getJWT(ctx, true); err != nil {
		r.Close()
		return nil, fmt.Errorf("registry auth: %w", err)
	}

	if err := r.ensureEmptyBlob(ctx); err != nil {
		r.Close()
		return nil, fmt.Errorf("registry init blob: %w", err)
	}

	if err := r.publishBeacon(ctx, r.myVersion, ""); err != nil {
		r.Close()
		return nil, fmt.Errorf("registry publish beacon: %w", err)
	}

	// Zero-scan startup: NEVER download 256 old Bulk manifests on connect!
	// Perform 1 lightweight beacon check (~25ms); full 1-GET handshake completes immediately in beaconWatcher.
	_, _, _, _, _ = r.RefreshPeer(ctx, true)

	return r, nil
}

func (r *RegistryBlobBus) currentMyVersion() string {
	r.rxMu.Lock()
	v := r.myVersion
	r.rxMu.Unlock()
	return v
}

func (r *RegistryBlobBus) Name() string {
	return fmt.Sprintf("oci-v2-dual(%s/%s:%s)", strings.TrimPrefix(r.registryBase, "https://"), r.repoPath, r.currentMyVersion())
}

func (r *RegistryBlobBus) IsGit() bool { return false }

func (r *RegistryBlobBus) RingSize(plane uint8) uint64 {
	if plane == PlaneBulk {
		return bulkRingSize
	}
	return expressRingSize
}

func (r *RegistryBlobBus) InitialSeqs() (uint64, uint64) {
	r.rxMu.Lock()
	defer r.rxMu.Unlock()
	return r.initExpSeq, r.initBulkSeq
}

func (r *RegistryBlobBus) PeerReady() bool {
	r.rxMu.Lock()
	defer r.rxMu.Unlock()
	return r.peerVersion != ""
}

func (r *RegistryBlobBus) resolveRegistryHost(ctx context.Context) (string, string) {
	if h := strings.TrimSpace(r.cfg.RegistryHost); h != "" {
		h = strings.TrimRight(h, "/")
		if !strings.HasPrefix(h, "http://") && !strings.HasPrefix(h, "https://") {
			h = "https://" + h
		}
		return h, ""
	}

	apiURL := fmt.Sprintf("%s/api/v4/projects/%s", r.gitBase, url.PathEscape(r.repoPath))
	if req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil); err == nil {
		req.Header.Set("PRIVATE-TOKEN", r.cfg.Token)
		if resp, err := r.ctrlClient.Do(req); err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var proj struct {
					Prefix string `json:"container_registry_image_prefix"`
				}
				if json.NewDecoder(resp.Body).Decode(&proj) == nil && proj.Prefix != "" {
					host, rest, ok := strings.Cut(proj.Prefix, "/")
					if ok && host != "" {
						scheme := "https://"
						if strings.HasPrefix(r.gitBase, "http://") {
							scheme = "http://"
						}
						return scheme + host, rest
					}
				}
			}
		}
	}

	u, err := url.Parse(r.gitBase)
	if err == nil && u.Host != "" {
		if strings.HasPrefix(u.Host, "hub.") {
			return u.Scheme + "://registry-" + u.Host, ""
		}
		return u.Scheme + "://registry." + u.Host, ""
	}
	return r.gitBase, ""
}

func (r *RegistryBlobBus) getJWT(ctx context.Context, force bool) (string, error) {
	r.jwtMu.Lock()
	if !force && r.jwtToken != "" && time.Now().Before(r.jwtExpiry) {
		tok := r.jwtToken
		r.jwtMu.Unlock()
		return tok, nil
	}
	r.jwtMu.Unlock()

	authURL := fmt.Sprintf("%s/jwt/auth?service=container_registry&scope=%s",
		r.gitBase,
		url.QueryEscape(fmt.Sprintf("repository:%s:pull,push", r.repoPath)),
	)
	resp, err := doWithReconnectRetry(ctx, r.ctrlClient, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, authURL, nil)
		if err != nil {
			return nil, err
		}
		req.SetBasicAuth(r.cfg.Username, r.cfg.Token)
		req.Header.Set("User-Agent", "gittunnel/3.0")
		return req, nil
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if err := checkHTTPStatus(resp); err != nil {
		return "", err
	}

	var parsed struct {
		Token     string `json:"token"`
		AccessTok string `json:"access_token"`
		ExpiresIn int    `json:"expires_in"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", err
	}
	tok := parsed.Token
	if tok == "" {
		tok = parsed.AccessTok
	}
	if tok == "" {
		return "", errors.New("empty JWT token from /jwt/auth (check read_registry + write_registry token scopes)")
	}
	ttl := time.Duration(parsed.ExpiresIn) * time.Second
	if ttl < 120*time.Second {
		ttl = 10 * time.Minute
	}

	r.jwtMu.Lock()
	r.jwtToken = tok
	r.jwtExpiry = time.Now().Add(ttl - 60*time.Second)
	r.jwtMu.Unlock()
	return tok, nil
}

func (r *RegistryBlobBus) doAuthed(ctx context.Context, client *http.Client, makeReq func(jwt string) (*http.Request, error)) (*http.Response, error) {
	jwt, err := r.getJWT(ctx, false)
	if err != nil {
		return nil, err
	}
	resp, err := doWithReconnectRetry(ctx, client, func() (*http.Request, error) {
		return makeReq(jwt)
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		jwt2, err := r.getJWT(ctx, true)
		if err != nil {
			return nil, err
		}
		return doWithReconnectRetry(ctx, client, func() (*http.Request, error) {
			return makeReq(jwt2)
		})
	}
	return resp, nil
}

func (r *RegistryBlobBus) ensureEmptyBlob(ctx context.Context) error {
	headURL := fmt.Sprintf("%s/v2/%s/blobs/%s", r.registryBase, r.repoPath, emptyBlobDigest)
	resp, err := r.doAuthed(ctx, r.ctrlClient, func(jwt string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, headURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		return req, nil
	})
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return nil
	}

	initURL := fmt.Sprintf("%s/v2/%s/blobs/uploads/", r.registryBase, r.repoPath)
	resp2, err := r.doAuthed(ctx, r.ctrlClient, func(jwt string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, initURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		return req, nil
	})
	if err != nil {
		return err
	}
	loc := resp2.Header.Get("Location")
	_, _ = io.Copy(io.Discard, resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusAccepted || loc == "" {
		return fmt.Errorf("blob upload init HTTP %d (empty location)", resp2.StatusCode)
	}
	if !strings.HasPrefix(loc, "http://") && !strings.HasPrefix(loc, "https://") {
		loc = r.registryBase + loc
	}
	sep := "?"
	if strings.Contains(loc, "?") {
		sep = "&"
	}
	putURL := loc + sep + "digest=" + url.QueryEscape(emptyBlobDigest)

	resp3, err := r.doAuthed(ctx, r.ctrlClient, func(jwt string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, bytes.NewReader(emptyBlobBytes))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("Content-Type", "application/octet-stream")
		req.ContentLength = int64(len(emptyBlobBytes))
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp3.Body.Close()
	return checkHTTPStatus(resp3)
}

func (r *RegistryBlobBus) headTag(dir string) string {
	return fmt.Sprintf("%s-%s-v2head", r.tagPrefix, dir)
}

func (r *RegistryBlobBus) planeSlotTag(dir string, plane uint8, seq uint64) string {
	if plane == PlaneBulk {
		return fmt.Sprintf("%s-%s-b-%d", r.tagPrefix, dir, seq%bulkRingSize)
	}
	return fmt.Sprintf("%s-%s-e-%d", r.tagPrefix, dir, seq%expressRingSize)
}

// encodeDataManifest builds a valid OCI manifest JSON directly into a single pre-sized buffer
// without json.Marshal reflection or escape scanning on 340KB base64 strings (~10x faster!).
func encodeDataManifest(version string, seq uint64, blob []byte) []byte {
	b64Len := base64.RawStdEncoding.EncodedLen(len(blob))
	var seqBuf [24]byte
	seqBytes := strconv.AppendUint(seqBuf[:0], seq, 10)

	// annotations: "s":"<ver>","n":"<seq>","d":"<b64>"
	total := len(ociManifestPrefix) + 5 + len(version) + 6 + len(seqBytes) + 6 + b64Len + 1 + len(ociManifestSuffix)
	out := make([]byte, 0, total)
	out = append(out, ociManifestPrefix...)
	out = append(out, `"s":"`...)
	out = append(out, version...)
	out = append(out, `","n":"`...)
	out = append(out, seqBytes...)
	out = append(out, `","d":"`...)
	pos := len(out)
	out = out[:pos+b64Len]
	base64.RawStdEncoding.Encode(out[pos:], blob)
	out = append(out, '"')
	out = append(out, ociManifestSuffix...)
	return out
}

func encodeBeaconManifest(version, targetFor string) []byte {
	out := make([]byte, 0, len(ociManifestPrefix)+24+len(version)+len(targetFor)+len(ociManifestSuffix))
	out = append(out, ociManifestPrefix...)
	out = append(out, `"v":"`...)
	out = append(out, version...)
	out = append(out, '"')
	if targetFor != "" {
		out = append(out, `,"for":"`...)
		out = append(out, targetFor...)
		out = append(out, '"')
	}
	out = append(out, ociManifestSuffix...)
	return out
}

// extractJSONStringField quickly extracts a simple unescaped JSON string field `"key":"value"`
// from raw OCI manifest JSON without reflection. Returns ("", false) to trigger json.Unmarshal fallback.
func extractJSONStringField(raw []byte, key string) ([]byte, bool) {
	pat := `"` + key + `":"`
	idx := bytes.Index(raw, []byte(pat))
	if idx < 0 {
		return nil, false
	}
	start := idx + len(pat)
	end := bytes.IndexByte(raw[start:], '"')
	if end < 0 {
		return nil, false
	}
	val := raw[start : start+end]
	if bytes.IndexByte(val, '\\') >= 0 {
		return nil, false
	}
	return val, true
}

func (r *RegistryBlobBus) putManifestRaw(ctx context.Context, client *http.Client, tag string, body []byte) error {
	u := fmt.Sprintf("%s/v2/%s/manifests/%s", r.registryBase, r.repoPath, tag)
	resp, err := r.doAuthed(ctx, client, func(jwt string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("Content-Type", ociManifestMT)
		req.ContentLength = int64(len(body))
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return checkHTTPStatus(resp)
}

func (r *RegistryBlobBus) publishBeacon(ctx context.Context, version, targetFor string) error {
	return r.putManifestRaw(ctx, r.ctrlClient, r.headTag(r.txDir), encodeBeaconManifest(version, targetFor))
}

func (r *RegistryBlobBus) nextMyVersion() (string, int64) {
	r.rxMu.Lock()
	ts := time.Now().UnixMilli()
	if ts <= r.myVersionTS {
		ts = r.myVersionTS + 1
	}
	ver := fmt.Sprintf("%s-%d", r.txDir, ts)
	r.rxMu.Unlock()
	return ver, ts
}

// SendPlane writes blob to the exact (plane, seq) ring slot on an isolated HTTP/2 socket.
// Express uses dedicated expTxClient with a 220ms idempotent hedged fallback on expTxClient2
// to eliminate rare 1-2s TCP/WARP tail spikes! Bulk distributes across 3 independent bulkTxClients.
func (r *RegistryBlobBus) SendPlane(ctx context.Context, plane uint8, seq uint64, blob []byte) error {
	tag := r.planeSlotTag(r.txDir, plane, seq)
	body := encodeDataManifest(r.currentMyVersion(), seq, blob)
	if plane == PlaneBulk {
		client := r.bulkTxClients[seq%uint64(len(r.bulkTxClients))]
		return r.putManifestRaw(ctx, client, tag, body)
	}

	hctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch1 := make(chan error, 1)
	go func() {
		ch1 <- r.putManifestRaw(hctx, r.expTxClient, tag, body)
	}()

	timer := time.NewTimer(expressTxHedgeStagger)
	defer timer.Stop()

	select {
	case err1 := <-ch1:
		return err1
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		ch2 := make(chan error, 1)
		go func() {
			ch2 <- r.putManifestRaw(hctx, r.expTxClient2, tag, body)
		}()
		var got1, got2 bool
		var lastErr error
		for !(got1 && got2) {
			select {
			case err1 := <-ch1:
				got1 = true
				if err1 == nil {
					cancel()
					return nil
				}
				lastErr = err1
			case err2 := <-ch2:
				got2 = true
				if err2 == nil {
					cancel()
					return nil
				}
				lastErr = err2
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return lastErr
	}
}

// Send satisfies legacy BlobBus by routing onto Express plane.
func (r *RegistryBlobBus) Send(ctx context.Context, laneID uint8, batchSeq uint64, blob []byte, alreadyPacked bool, orphanHint bool) (bool, error) {
	return false, r.SendPlane(ctx, PlaneExpress, batchSeq, blob)
}

type manifestFetchRes struct {
	s           string
	n           uint64
	hasN        bool
	v           string
	forVer      string
	dRaw        []byte
	etag        string
	notFound    bool
	notModified bool
}

func (r *RegistryBlobBus) getManifestFast(ctx context.Context, client *http.Client, tag, ifNoneMatch string, needData bool) (*manifestFetchRes, error) {
	u := fmt.Sprintf("%s/v2/%s/manifests/%s", r.registryBase, r.repoPath, tag)
	resp, err := r.doAuthed(ctx, client, func(jwt string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("Accept", ociManifestMT)
		if ifNoneMatch != "" {
			req.Header.Set("If-None-Match", ifNoneMatch)
		}
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified {
		_, _ = io.Copy(io.Discard, resp.Body)
		return &manifestFetchRes{notModified: true, etag: ifNoneMatch}, nil
	}
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		return &manifestFetchRes{notFound: true}, nil
	}
	if err := checkHTTPStatus(resp); err != nil {
		return nil, err
	}

	etag := resp.Header.Get("ETag")
	if etag == "" {
		etag = resp.Header.Get("Docker-Content-Digest")
	}

	var body []byte
	if resp.ContentLength > 0 && resp.ContentLength < 8*1024*1024 {
		body = make([]byte, resp.ContentLength)
		nRead, rerr := io.ReadFull(resp.Body, body)
		if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
			return nil, rerr
		}
		body = body[:nRead]
	} else {
		body, err = io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
	}

	res := &manifestFetchRes{etag: etag}

	// Fast zero-reflection parse of annotations ("s", "n", "d", "v", "for")!
	if vBytes, ok := extractJSONStringField(body, "v"); ok {
		res.v = string(vBytes)
		if fBytes, okF := extractJSONStringField(body, "for"); okF {
			res.forVer = string(fBytes)
		}
		if !needData {
			return res, nil
		}
	}
	sBytes, okS := extractJSONStringField(body, "s")
	nBytes, okN := extractJSONStringField(body, "n")
	if okS && okN {
		res.s = string(sBytes)
		if nv, perr := strconv.ParseUint(string(nBytes), 10, 64); perr == nil {
			res.n = nv
			res.hasN = true
		}
		if needData {
			if dBytes, okD := extractJSONStringField(body, "d"); okD {
				res.dRaw = dBytes
				return res, nil
			}
		} else {
			return res, nil
		}
	}

	// Safe fallback to standard JSON decode if registry reformatted/pretty-printed the manifest.
	var m ociManifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	res.v = m.Annotations["v"]
	res.forVer = m.Annotations["for"]
	res.s = m.Annotations["s"]
	if nv, perr := strconv.ParseUint(m.Annotations["n"], 10, 64); perr == nil {
		res.n = nv
		res.hasN = true
	}
	if needData && m.Annotations["d"] != "" {
		res.dRaw = []byte(m.Annotations["d"])
	}
	return res, nil
}

func decodeBase64Flexible(src []byte) ([]byte, error) {
	if len(src) == 0 {
		return nil, nil
	}
	if src[len(src)-1] == '=' {
		dst := make([]byte, base64.StdEncoding.DecodedLen(len(src)))
		n, err := base64.StdEncoding.Decode(dst, src)
		return dst[:n], err
	}
	dst := make([]byte, base64.RawStdEncoding.DecodedLen(len(src)))
	n, err := base64.RawStdEncoding.Decode(dst, src)
	return dst[:n], err
}

func (r *RegistryBlobBus) parsePeerTS(ver string) (int64, bool) {
	prefix := r.rxDir + "-"
	if !strings.HasPrefix(ver, prefix) {
		return 0, false
	}
	ts, err := strconv.ParseInt(strings.TrimPrefix(ver, prefix), 10, 64)
	if err != nil {
		return 0, false
	}
	return ts, true
}

func (r *RegistryBlobBus) getSlotETag(plane uint8, slot uint64) (peerVer string, peerTS int64, etag string) {
	r.rxMu.Lock()
	peerVer = r.peerVersion
	peerTS = r.peerVersionTS
	if plane == PlaneBulk {
		etag = r.bulkSlotETags[slot%bulkRingSize]
	} else {
		etag = r.expSlotETags[slot%expressRingSize]
	}
	r.rxMu.Unlock()
	return
}

func (r *RegistryBlobBus) setSlotETag(plane uint8, slot uint64, peerVer, etag string) {
	if etag == "" {
		return
	}
	r.rxMu.Lock()
	if r.peerVersion == peerVer {
		if plane == PlaneBulk {
			r.bulkSlotETags[slot%bulkRingSize] = etag
		} else {
			r.expSlotETags[slot%expressRingSize] = etag
		}
	}
	r.rxMu.Unlock()
}

func (r *RegistryBlobBus) fetchPlaneOnce(ctx context.Context, client *http.Client, plane uint8, seq uint64) ([]byte, bool, error) {
	peerVer, peerTS, prevETag := r.getSlotETag(plane, seq)
	if peerVer == "" {
		return nil, false, nil
	}

	tag := r.planeSlotTag(r.rxDir, plane, seq)
	res, err := r.getManifestFast(ctx, client, tag, prevETag, true)
	if err != nil {
		return nil, false, err
	}
	if res.notFound || res.notModified {
		return nil, false, nil
	}

	// Instant peer restart detection: if slot already carries a NEWER peer session version,
	// alert Mux immediately (<50ms) instead of waiting for the periodic beacon watcher!
	if res.s != peerVer {
		if ts, ok := r.parsePeerTS(res.s); ok && ts > peerTS {
			return nil, false, ErrPeerSessionChanged
		}
		// Older session residue -> cache ETag so future polls get fast 304.
		r.setSlotETag(plane, seq, peerVer, res.etag)
		return nil, false, nil
	}

	if !res.hasN || res.n != seq {
		// Older batch from ringSize batches ago -> cache ETag for fast 304 until overwritten.
		if res.hasN && res.n < seq {
			r.setSlotETag(plane, seq, peerVer, res.etag)
		}
		return nil, false, nil
	}

	raw, err := decodeBase64Flexible(res.dRaw)
	if err != nil {
		return nil, false, fmt.Errorf("registry decode p=%d seq=%d: %w", plane, seq, err)
	}
	r.setSlotETag(plane, seq, peerVer, res.etag)
	return raw, true, nil
}

// FetchPlane fetches exact (plane, seq). When plane==PlaneExpress && hedged==true,
// uses dual-socket 18ms staggered hedging across expRxClient1 & expRxClient2 so even
// a dropped TCP packet on one connection cannot add latency jitter!
func (r *RegistryBlobBus) FetchPlane(ctx context.Context, plane uint8, seq uint64, hedged bool) ([]byte, bool, error) {
	if plane == PlaneBulk {
		cli := r.bulkRxClients[seq%uint64(len(r.bulkRxClients))]
		return r.fetchPlaneOnce(ctx, cli, PlaneBulk, seq)
	}
	if !hedged {
		return r.fetchPlaneOnce(ctx, r.expRxClient1, PlaneExpress, seq)
	}

	type out struct {
		data  []byte
		found bool
		err   error
	}
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch1 := make(chan out, 1)
	go func() {
		d, ok, err := r.fetchPlaneOnce(hctx, r.expRxClient1, PlaneExpress, seq)
		ch1 <- out{d, ok, err}
	}()

	timer := time.NewTimer(expressHedgeStagger)
	defer timer.Stop()

	select {
	case r1 := <-ch1:
		return r1.data, r1.found, r1.err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-timer.C:
		ch2 := make(chan out, 1)
		go func() {
			d, ok, err := r.fetchPlaneOnce(hctx, r.expRxClient2, PlaneExpress, seq)
			ch2 <- out{d, ok, err}
		}()
		var got1, got2 bool
		var lastErr error
		for !(got1 && got2) {
			select {
			case r1 := <-ch1:
				got1 = true
				if r1.found || errors.Is(r1.err, ErrPeerSessionChanged) {
					cancel()
					return r1.data, r1.found, r1.err
				}
				if r1.err != nil {
					lastErr = r1.err
				}
			case r2 := <-ch2:
				got2 = true
				if r2.found || errors.Is(r2.err, ErrPeerSessionChanged) {
					cancel()
					return r2.data, r2.found, r2.err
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

// Poll satisfies legacy BlobBus interface (used only by direct unit tests).
func (r *RegistryBlobBus) Poll(ctx context.Context) ([][]byte, error) {
	if !r.PeerReady() {
		changed, _, startExp, _, err := r.RefreshPeer(ctx, false)
		if err != nil {
			return nil, err
		}
		if changed {
			r.rxMu.Lock()
			r.legacyNextSeq = startExp
			r.rxMu.Unlock()
		}
		if !r.PeerReady() {
			return nil, nil
		}
	}
	r.rxMu.Lock()
	seq := r.legacyNextSeq
	r.rxMu.Unlock()

	data, found, err := r.FetchPlane(ctx, PlaneExpress, seq, false)
	if errors.Is(err, ErrPeerSessionChanged) {
		changed, _, startExp, _, rerr := r.RefreshPeer(ctx, false)
		if rerr != nil {
			return nil, rerr
		}
		if changed {
			r.rxMu.Lock()
			r.legacyNextSeq = startExp
			r.rxMu.Unlock()
		}
		return nil, nil
	}
	if err != nil || !found {
		return nil, err
	}
	r.rxMu.Lock()
	if r.legacyNextSeq == seq {
		r.legacyNextSeq++
	}
	r.rxMu.Unlock()
	return [][]byte{data}, nil
}

// RefreshPeer performs the zero-scan 1-GET session handshake over the peer's v2head beacon:
//   - Server: when any new client beacon arrives, rotates server myVersion with for=<clientVer>
//     and resets both TX & RX planes cleanly to seq=1 (ZERO ring scanning ever!).
//   - Client: adopts server beacon once for==<myClientVer> (~200ms connect, <1KB instead of 87MB!);
//     if server restarts mid-session, client rotates once with for=<newServerVer> and resets to seq=1.
func (r *RegistryBlobBus) RefreshPeer(ctx context.Context, initial bool) (bool, bool, uint64, uint64, error) {
	r.rxMu.Lock()
	prevHeadETag := r.headETag
	curMyVer := r.myVersion
	curPeerVer := r.peerVersion
	curPeerTS := r.peerVersionTS
	r.rxMu.Unlock()

	res, err := r.getManifestFast(ctx, r.ctrlClient, r.headTag(r.rxDir), prevHeadETag, false)
	if err != nil {
		return false, false, 0, 0, err
	}
	if res.notFound || res.notModified {
		return false, false, 0, 0, nil
	}

	peerVer := res.v
	peerFor := res.forVer
	if peerVer == "" || peerVer == curPeerVer {
		if res.etag != "" {
			r.rxMu.Lock()
			r.headETag = res.etag
			r.rxMu.Unlock()
		}
		return false, false, 0, 0, nil
	}

	ts, ok := r.parsePeerTS(peerVer)
	if !ok || ts <= curPeerTS {
		if res.etag != "" {
			r.rxMu.Lock()
			r.headETag = res.etag
			r.rxMu.Unlock()
		}
		return false, false, 0, 0, nil
	}

	if r.cfg.Server {
		// Server side: if client already targeted our exact myVersion, adopt directly;
		// otherwise rotate server myVersion with for=peerVer so client starts cleanly at seq=1!
		if peerFor == curMyVer {
			r.rxMu.Lock()
			if ts > r.peerVersionTS {
				r.headETag = res.etag
				r.peerVersion = peerVer
				r.peerVersionTS = ts
				r.expSlotETags = [expressRingSize]string{}
				r.bulkSlotETags = [bulkRingSize]string{}
				r.rxMu.Unlock()
				return true, true, 1, 1, nil
			}
			r.rxMu.Unlock()
			return false, false, 0, 0, nil
		}

		newVer, newTS := r.nextMyVersion()
		if err := r.publishBeacon(ctx, newVer, peerVer); err != nil {
			return false, false, 0, 0, err
		}
		r.rxMu.Lock()
		if ts > r.peerVersionTS {
			r.myVersion = newVer
			r.myVersionTS = newTS
			r.headETag = res.etag
			r.peerVersion = peerVer
			r.peerVersionTS = ts
			r.expSlotETags = [expressRingSize]string{}
			r.bulkSlotETags = [bulkRingSize]string{}
			r.rxMu.Unlock()
			return true, true, 1, 1, nil
		}
		r.rxMu.Unlock()
		return false, false, 0, 0, nil
	}

	// Client side:
	// 1) Server rotated specifically for us (for == curMyVer) -> adopt immediately!
	if peerFor == curMyVer {
		r.rxMu.Lock()
		if ts > r.peerVersionTS {
			hadPeer := r.peerVersion != ""
			r.headETag = res.etag
			r.peerVersion = peerVer
			r.peerVersionTS = ts
			r.expSlotETags = [expressRingSize]string{}
			r.bulkSlotETags = [bulkRingSize]string{}
			r.rxMu.Unlock()
			// On initial handshake (hadPeer==false), keep any seq=1 Express frames already queued!
			return true, hadPeer, 1, 1, nil
		}
		r.rxMu.Unlock()
		return false, false, 0, 0, nil
	}

	// 2) Server restarted mid-session while this client was already connected -> rotate client once!
	if curPeerVer != "" {
		newVer, newTS := r.nextMyVersion()
		if err := r.publishBeacon(ctx, newVer, peerVer); err != nil {
			return false, false, 0, 0, err
		}
		r.rxMu.Lock()
		if ts > r.peerVersionTS {
			r.myVersion = newVer
			r.myVersionTS = newTS
			r.headETag = res.etag
			r.peerVersion = peerVer
			r.peerVersionTS = ts
			r.expSlotETags = [expressRingSize]string{}
			r.bulkSlotETags = [bulkRingSize]string{}
			r.rxMu.Unlock()
			return true, true, 1, 1, nil
		}
		r.rxMu.Unlock()
		return false, false, 0, 0, nil
	}

	// 3) Startup client saw an OLD server beacon (for an earlier client or before server noticed us).
	// Cache its ETag so our next 150ms poll gets fast 304 until server publishes for==curMyVer!
	if res.etag != "" {
		r.rxMu.Lock()
		r.headETag = res.etag
		r.rxMu.Unlock()
	}
	return false, false, 0, 0, nil
}

func (r *RegistryBlobBus) Close() error {
	r.ctrlTr.CloseIdleConnections()
	r.expTxTr.CloseIdleConnections()
	r.expTxTr2.CloseIdleConnections()
	r.expRxTr1.CloseIdleConnections()
	r.expRxTr2.CloseIdleConnections()
	for _, tr := range r.bulkTxTrs {
		tr.CloseIdleConnections()
	}
	for _, tr := range r.bulkRxTrs {
		tr.CloseIdleConnections()
	}
	return nil
}
