package transport

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"gittunnel/internal/gitwire"
)

// SSHConfig configures the pure-Go persistent SSH Git transport.
type SSHConfig struct {
	Host            string // "hub.mos.ru" or "hub.mos.ru:22"
	User            string // default "git"
	Repo            string // "username/repository.git"
	KeyFile         string // path to private key (supports ~/...)
	KeyPass         string // optional key passphrase
	PoolSize        int    // number of persistent SSH TCP connections (default 3)
	DialTimeout     time.Duration
	OpTimeout       time.Duration
	InsecureHostKey bool // skip known_hosts verification (still pins TOFU in-memory)
}

type sshSlot struct {
	mu     sync.Mutex
	client *ssh.Client
}

// SSHTransport speaks native Git wire protocol (git-upload-pack / git-receive-pack)
// directly over a pool of persistent authenticated SSH connections in memory.
type SSHTransport struct {
	cfg      SSHConfig
	addr     string
	repoArg  string
	sshCfg   *ssh.ClientConfig
	slots    []*sshSlot
	rr       atomic.Uint64
	closed   atomic.Bool
	stopCh   chan struct{}
	tofuMu   sync.Mutex
	tofuKeys map[string][]byte
}

// NewSSHTransport initializes a persistent SSH transport pool.
func NewSSHTransport(cfg SSHConfig) (*SSHTransport, error) {
	if cfg.User == "" {
		cfg.User = "git"
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 3
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 15 * time.Second
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 30 * time.Second
	}
	addr := cfg.Host
	if !strings.Contains(addr, ":") {
		addr = net.JoinHostPort(addr, "22")
	}

	signer, err := loadPrivateKey(cfg.KeyFile, cfg.KeyPass)
	if err != nil {
		return nil, err
	}

	t := &SSHTransport{
		cfg:      cfg,
		addr:     addr,
		repoArg:  quoteShellSingle(strings.TrimPrefix(cfg.Repo, "/")),
		slots:    make([]*sshSlot, cfg.PoolSize),
		stopCh:   make(chan struct{}),
		tofuKeys: make(map[string][]byte),
	}
	for i := range t.slots {
		t.slots[i] = &sshSlot{}
	}

	t.sshCfg = &ssh.ClientConfig{
		User:            cfg.User,
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(signer)},
		HostKeyCallback: t.hostKeyCallback(cfg.InsecureHostKey),
		Timeout:         cfg.DialTimeout,
	}

	// Eagerly establish the first persistent connection so auth/network errors surface immediately.
	if _, err := t.getSlotClient(t.slots[0]); err != nil {
		return nil, fmt.Errorf("ssh connect %s: %w", addr, err)
	}

	// Pre-warm remaining pool connections asynchronously in background.
	for i := 1; i < len(t.slots); i++ {
		slot := t.slots[i]
		go func() {
			_, _ = t.getSlotClient(slot)
		}()
	}

	go t.keepaliveLoop()
	return t, nil
}

func (t *SSHTransport) Name() string {
	return fmt.Sprintf("ssh-native(%s:%s, pool=%d)", t.addr, t.cfg.Repo, len(t.slots))
}

func (t *SSHTransport) hostKeyCallback(insecure bool) ssh.HostKeyCallback {
	var khCB ssh.HostKeyCallback
	if !insecure {
		if home, err := os.UserHomeDir(); err == nil {
			khPath := filepath.Join(home, ".ssh", "known_hosts")
			if cb, err := knownhosts.New(khPath); err == nil {
				khCB = cb
			}
		}
	}
	return func(hostname string, remote net.Addr, key ssh.PublicKey) error {
		if khCB != nil {
			err := khCB(hostname, remote, key)
			if err == nil {
				return nil
			}
			// Accept-new semantics: only reject on actual key mismatch (MITM),
			// allow unknown hosts and pin them for this session.
			var kerr *knownhosts.KeyError
			if errors.As(err, &kerr) && len(kerr.Want) > 0 {
				return fmt.Errorf("ssh host key mismatch for %s (check ~/.ssh/known_hosts): %w", hostname, err)
			}
		}
		// In-memory TOFU pinning so the host key cannot change mid-session.
		marshaled := key.Marshal()
		t.tofuMu.Lock()
		defer t.tofuMu.Unlock()
		if prev, ok := t.tofuKeys[hostname]; ok {
			if !bytes.Equal(prev, marshaled) {
				return fmt.Errorf("ssh host key changed mid-session for %s", hostname)
			}
			return nil
		}
		t.tofuKeys[hostname] = marshaled
		return nil
	}
}

func (t *SSHTransport) getSlotClient(slot *sshSlot) (*ssh.Client, error) {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.client != nil {
		return slot.client, nil
	}
	if t.closed.Load() {
		return nil, errors.New("ssh transport closed")
	}
	dialer := &net.Dialer{
		Timeout:   t.cfg.DialTimeout,
		KeepAlive: 20 * time.Second,
	}
	rawConn, err := dialer.Dial("tcp", resolvePinnedAddr(t.addr))
	if err != nil {
		return nil, err
	}
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c, chans, reqs, err := ssh.NewClientConn(rawConn, t.addr, t.sshCfg)
	if err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	client := ssh.NewClient(c, chans, reqs)
	slot.client = client
	return client, nil
}

func (t *SSHTransport) dropSlotClient(slot *sshSlot, bad *ssh.Client) {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.client == bad && bad != nil {
		_ = bad.Close()
		slot.client = nil
	}
}

func (t *SSHTransport) acquireSession() (*sshSlot, *ssh.Client, *ssh.Session, error) {
	n := len(t.slots)
	start := int(t.rr.Add(1) % uint64(n))

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		slot := t.slots[(start+attempt)%n]
		client, err := t.getSlotClient(slot)
		if err != nil {
			lastErr = err
			continue
		}
		sess, err := client.NewSession()
		if err != nil {
			t.dropSlotClient(slot, client)
			lastErr = err
			continue
		}
		return slot, client, sess, nil
	}
	return nil, nil, nil, lastErr
}

func (t *SSHTransport) keepaliveLoop() {
	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-t.stopCh:
			return
		case <-ticker.C:
			for _, slot := range t.slots {
				slot.mu.Lock()
				c := slot.client
				slot.mu.Unlock()
				if c == nil {
					continue
				}
				done := make(chan error, 1)
				go func(cl *ssh.Client) {
					_, _, err := cl.SendRequest("keepalive@openssh.com", true, nil)
					done <- err
				}(c)
				select {
				case err := <-done:
					if err != nil {
						t.dropSlotClient(slot, c)
					}
				case <-time.After(8 * time.Second):
					t.dropSlotClient(slot, c)
				case <-t.stopCh:
					return
				}
			}
		}
	}
}

// LsRefs lists remote refs matching prefix using a single git-upload-pack channel (1 RTT).
func (t *SSHTransport) LsRefs(ctx context.Context, prefix string) (map[string]string, error) {
	slot, client, sess, err := t.acquireSession()
	if err != nil {
		return nil, err
	}
	defer sess.Close()

	stdin, err := sess.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := sess.StdoutPipe()
	if err != nil {
		return nil, err
	}

	stopWatch := watchContext(ctx, t.cfg.OpTimeout, sess)
	defer stopWatch()

	if err := sess.Start("git-upload-pack " + t.repoArg); err != nil {
		t.dropSlotClient(slot, client)
		return nil, err
	}

	ad, err := gitwire.ParseRefAdvertisement(stdout)
	_ = gitwire.WriteFlush(stdin)
	_ = stdin.Close()
	_ = sess.Wait()
	if err != nil {
		t.dropSlotClient(slot, client)
		return nil, err
	}
	return filterRefs(ad.Refs, prefix), nil
}

// PollAndFetch opens one git-upload-pack channel on the persistent SSH pool:
// - If no peer refs changed: 1 RTT total (flush + close).
// - If peer refs changed: immediately fetches all changed refs on the SAME channel (2 RTTs total).
func (t *SSHTransport) PollAndFetch(ctx context.Context, prefix string, known map[string][20]byte) (map[string][20]byte, []gitwire.ExtractedBlob, error) {
	slot, client, sess, err := t.acquireSession()
	if err != nil {
		return nil, nil, err
	}
	defer sess.Close()

	stdin, err := sess.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := sess.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}

	stopWatch := watchContext(ctx, t.cfg.OpTimeout, sess)
	defer stopWatch()

	if err := sess.Start("git-upload-pack " + t.repoArg); err != nil {
		t.dropSlotClient(slot, client)
		return nil, nil, err
	}

	br := bufio.NewReaderSize(stdout, 64*1024)
	ad, err := gitwire.ParseRefAdvertisement(br)
	if err != nil {
		_ = stdin.Close()
		t.dropSlotClient(slot, client)
		return nil, nil, err
	}

	wants, haves, stopAt, updated := diffRefs(ad.Refs, prefix, known)
	if len(wants) == 0 {
		_ = gitwire.WriteFlush(stdin)
		_ = stdin.Close()
		_ = sess.Wait()
		return nil, nil, nil
	}

	// Build protocol v1 want/have/done request on the exact same SSH channel.
	var req bytes.Buffer
	caps := buildUploadCaps(ad.Caps)
	for i, w := range wants {
		if i == 0 {
			req.Write(gitwire.AppendPktString(nil, fmt.Sprintf("want %s %s\n", gitwire.SHAToHex(w), caps)))
		} else {
			req.Write(gitwire.AppendPktString(nil, fmt.Sprintf("want %s\n", gitwire.SHAToHex(w))))
		}
	}
	req.WriteString("0000")
	for _, h := range haves {
		req.Write(gitwire.AppendPktString(nil, fmt.Sprintf("have %s\n", gitwire.SHAToHex(h))))
	}
	req.Write(gitwire.AppendPktString(nil, "done\n"))

	if _, err := stdin.Write(req.Bytes()); err != nil {
		_ = stdin.Close()
		t.dropSlotClient(slot, client)
		return nil, nil, err
	}
	_ = stdin.Close()

	packData, err := gitwire.ReadUploadPackV1(br)
	waitErr := sess.Wait()
	if err != nil {
		if waitErr != nil {
			t.dropSlotClient(slot, client)
		}
		return nil, nil, fmt.Errorf("ssh upload-pack: %w", err)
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

// PushCommit pushes an in-memory packfile directly to git-receive-pack over the persistent SSH pool.
// When oldSHA is already known, it pipelines the push payload immediately while draining the ref
// advertisement concurrently to eliminate a full round-trip of latency.
func (t *SSHTransport) PushCommit(ctx context.Context, ref string, oldSHA, newSHA [20]byte, pack []byte) (*PushResult, error) {
	slot, client, sess, err := t.acquireSession()
	if err != nil {
		return nil, err
	}
	defer sess.Close()

	stdin, err := sess.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := sess.StdoutPipe()
	if err != nil {
		return nil, err
	}
	var stderr bytes.Buffer
	sess.Stderr = &stderr

	stopWatch := watchContext(ctx, t.cfg.OpTimeout, sess)
	defer stopWatch()

	if err := sess.Start("git-receive-pack " + t.repoArg); err != nil {
		t.dropSlotClient(slot, client)
		return nil, err
	}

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

	// Pipeline the write immediately in a goroutine while reading the ref advertisement
	// + report-status concurrently so we don't stall for an extra RTT before streaming bytes.
	writeErrCh := make(chan error, 1)
	go func() {
		_, werr := stdin.Write(wire.Bytes())
		_ = stdin.Close()
		writeErrCh <- werr
	}()

	br := bufio.NewReaderSize(stdout, 16*1024)
	ad, adErr := gitwire.ParseRefAdvertisement(br)
	var unpackOK bool
	var refErrs map[string]string
	var repErr error
	if adErr == nil {
		unpackOK, refErrs, repErr = gitwire.ParseReportStatus(br)
	}

	werr := <-writeErrCh
	waitErr := sess.Wait()

	if adErr != nil {
		t.dropSlotClient(slot, client)
		return nil, fmt.Errorf("ssh receive-pack ref-ad: %w (stderr: %s)", adErr, strings.TrimSpace(stderr.String()))
	}
	if repErr != nil {
		return nil, fmt.Errorf("ssh receive-pack status: %w (stderr: %s)", repErr, strings.TrimSpace(stderr.String()))
	}

	res := &PushResult{
		Ref:    ref,
		NewSHA: newSHA,
		Refs:   ad.Refs,
	}
	if reason, bad := refErrs[ref]; bad {
		res.NonFF, res.StaleOld = classifyRefRejection(reason)
		return res, fmt.Errorf("push %s rejected: %s", ref, reason)
	}
	if !unpackOK {
		if msg, ok := refErrs["__unpack__"]; ok {
			return res, fmt.Errorf("push %s unpack failed: %s", ref, msg)
		}
		if werr != nil {
			t.dropSlotClient(slot, client)
			return res, fmt.Errorf("push %s write: %w", ref, werr)
		}
		if waitErr != nil {
			return res, fmt.Errorf("push %s failed: %w (%s)", ref, waitErr, strings.TrimSpace(stderr.String()))
		}
	}
	return res, nil
}

func (t *SSHTransport) Close() error {
	if t.closed.Swap(true) {
		return nil
	}
	close(t.stopCh)
	for _, slot := range t.slots {
		slot.mu.Lock()
		if slot.client != nil {
			_ = slot.client.Close()
			slot.client = nil
		}
		slot.mu.Unlock()
	}
	return nil
}

func buildUploadCaps(serverCaps map[string]string) string {
	var caps []string
	if _, ok := serverCaps["ofs-delta"]; ok {
		caps = append(caps, "ofs-delta")
	}
	if _, ok := serverCaps["side-band-64k"]; ok {
		caps = append(caps, "side-band-64k")
	} else if _, ok := serverCaps["side-band"]; ok {
		caps = append(caps, "side-band")
	}
	if _, ok := serverCaps["no-progress"]; ok {
		caps = append(caps, "no-progress")
	}
	return strings.Join(caps, " ")
}

func watchContext(ctx context.Context, timeout time.Duration, sess *ssh.Session) func() {
	done := make(chan struct{})
	timer := time.NewTimer(timeout)
	go func() {
		select {
		case <-done:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			_ = sess.Close()
		case <-timer.C:
			_ = sess.Close()
		}
	}()
	return func() { close(done) }
}

func loadPrivateKey(keyPath, passphrase string) (ssh.Signer, error) {
	if keyPath == "" {
		return nil, errors.New("ssh: -keyfile is required for ssh transport")
	}
	expanded := expandHome(keyPath)
	raw, err := os.ReadFile(expanded)
	if err != nil {
		return nil, fmt.Errorf("ssh: read key %s: %w", expanded, err)
	}
	if passphrase != "" {
		return ssh.ParsePrivateKeyWithPassphrase(raw, []byte(passphrase))
	}
	signer, err := ssh.ParsePrivateKey(raw)
	if err != nil {
		return nil, fmt.Errorf("ssh: parse key %s (use -keypass if encrypted): %w", expanded, err)
	}
	return signer, nil
}

func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[1:])
		}
	}
	return p
}

func quoteShellSingle(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
