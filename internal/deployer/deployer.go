package deployer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	"gittunnel/internal/transport"
)

const (
	DefaultReleaseBaseURL = "https://github.com/vlonerizi/gittunnel/releases/latest/download"
	DefaultSourceTarURL   = "https://github.com/vlonerizi/gittunnel/archive/refs/heads/v3.tar.gz"
)

// Request specifies SSH credentials and GitTunnel server settings for auto-deployment.
// SSHPassword is NEVER written to disk by clients.
type Request struct {
	Host           string `json:"host"`             // IP or hostname (optionally host:port)
	Port           int    `json:"port"`             // default 22
	User           string `json:"user"`             // default "root"
	Password       string `json:"password"`         // SSH password (memory-only)
	Action         string `json:"action"`           // "deploy" | "check" | "uninstall" (empty falls back to CheckOnly)
	CheckOnly      bool   `json:"check_only"`       // legacy alias for Action="check"
	AutoWarp       bool   `json:"auto_warp"`        // install/configure proxy-only WARP only if direct fails
	ForceReinstall bool   `json:"force_reinstall"`  // reinstall /usr/local/bin/gittunnel-v2 even if present
	SkipChecks     bool   `json:"skip_checks"`      // bypass Mos.Hub reachability & active-state checks (for VPN / whitelist setup)
	RemoveWarp     bool   `json:"remove_warp"`      // uninstall only: also remove proxy-only cloudflare-warp (default false)
	ReleaseBaseURL string `json:"release_base_url"` // optional override for GitHub Releases download base
	SourceTarURL   string `json:"source_tar_url"`   // optional fallback source archive URL
	LocalBinDir    string `json:"-"`                // optional local dir containing gittunnel-v2-linux-<arch>

	// Tunnel parameters from user's Settings tab
	Transport string `json:"transport"` // default "registry"
	GitServer string `json:"gitserver"` // default "hub.mos.ru"
	Repo      string `json:"repo"`      // e.g. "username/repository.git"
	Token     string `json:"token"`     // Personal/Project Access Token
	HTTPUser  string `json:"http_user"` // default "oauth2"
	PSK       string `json:"psk"`       // ChaCha20-Poly1305 shared secret
	Branch    string `json:"branch"`    // default "gt2"
}

// ServerReport summarizes non-destructive inspection findings on the VPS.
type ServerReport struct {
	OSPretty       string `json:"os_pretty"`
	OSID           string `json:"os_id"`
	Arch           string `json:"arch"`            // "amd64" | "arm64" | "arm"
	PkgMgr         string `json:"pkg_mgr"`         // "apt" | "dnf" | "yum" | ""
	HasSystemd     bool   `json:"has_systemd"`
	MemFreeMB      int    `json:"mem_free_mb"`
	V2BinExists    bool   `json:"v2_bin_exists"`
	V2SvcActive    bool   `json:"v2_svc_active"`
	V1SvcActive    bool   `json:"v1_svc_active"`
	WarpInstalled  bool   `json:"warp_installed"`
	WarpActive     bool   `json:"warp_active"`
	WarpProxyPort  int    `json:"warp_proxy_port"`
	FreeProxyPort  int    `json:"free_proxy_port"`
	DirectGitCode  string `json:"direct_git_code"`
	DirectRegCode  string `json:"direct_reg_code"`
	DirectOK       bool   `json:"direct_ok"`
	WarpGitCode    string `json:"warp_git_code"`
	WarpRegCode    string `json:"warp_reg_code"`
	WarpOK         bool   `json:"warp_ok"`
	UsingWarpProxy string `json:"using_warp_proxy"`
}

// Status represents the live state of an ongoing or completed deploy/check/uninstall job.
type Status struct {
	State      string       `json:"state"`            // "idle" | "running" | "success" | "error"
	Action     string       `json:"action,omitempty"` // "deploy" | "check" | "uninstall"
	Step       int          `json:"step"`
	TotalSteps int          `json:"total_steps"`
	StepTitle  string       `json:"step_title"`
	Error      string       `json:"error,omitempty"`
	Summary    string       `json:"summary,omitempty"`
	Report     ServerReport `json:"report"`
	Logs       []string     `json:"logs"`
}

// Event is emitted on every step/log update (used for UI live updates & Android NDJSON streaming).
type Event struct {
	Type   string `json:"type"` // "log" | "status"
	Line   string `json:"line,omitempty"`
	Status Status `json:"status"`
}

// Manager coordinates a single background deploy/check task safely for HTTP UIs.
type Manager struct {
	mu     sync.Mutex
	st     Status
	cancel context.CancelFunc
}

func NewManager() *Manager {
	return &Manager{
		st: Status{State: "idle"},
	}
}

func (m *Manager) Snapshot() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := m.st
	if len(m.st.Logs) > 0 {
		cp.Logs = append([]string(nil), m.st.Logs...)
	}
	return cp
}

func (m *Manager) Stop() {
	m.mu.Lock()
	cancel := m.cancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Start launches a deploy or check-only job in the background.
func (m *Manager) Start(req Request) error {
	if err := ValidateRequest(req); err != nil {
		return err
	}
	m.mu.Lock()
	if m.st.State == "running" {
		m.mu.Unlock()
		return errors.New("деплой уже выполняется — дождитесь завершения или нажмите «Отмена»")
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	act := effectiveAction(req)
	total := 6
	if act == "check" || act == "uninstall" {
		total = 3
	}
	m.st = Status{
		State:      "running",
		Action:     act,
		Step:       0,
		TotalSteps: total,
		StepTitle:  "Подготовка подключения...",
		Logs:       []string{},
	}
	m.mu.Unlock()

	go func() {
		defer cancel()
		_ = Run(ctx, req, func(ev Event) {
			m.mu.Lock()
			if ev.Type == "log" && ev.Line != "" {
				m.st.Logs = append(m.st.Logs, ev.Line)
				if len(m.st.Logs) > 300 {
					m.st.Logs = m.st.Logs[len(m.st.Logs)-300:]
				}
			} else {
				logs := m.st.Logs
				m.st = ev.Status
				m.st.Logs = logs
			}
			m.mu.Unlock()
		})
	}()
	return nil
}

func effectiveAction(req Request) string {
	act := strings.ToLower(strings.TrimSpace(req.Action))
	if act != "" {
		return act
	}
	if req.CheckOnly {
		return "check"
	}
	return "deploy"
}

// ValidateRequest checks inputs before dialing SSH.
func ValidateRequest(req Request) error {
	if strings.TrimSpace(req.Host) == "" {
		return errors.New("укажите IP или домен VPS-сервера")
	}
	if strings.TrimSpace(req.Password) == "" {
		return errors.New("укажите SSH-пароль сервера")
	}
	act := effectiveAction(req)
	switch act {
	case "deploy":
		if strings.TrimSpace(req.Repo) == "" {
			return errors.New("сначала укажите репозиторий (user/repo.git) во вкладке «Настройки»")
		}
		if strings.TrimSpace(req.Token) == "" {
			return errors.New("сначала укажите токен доступа (glpat-...) во вкладке «Настройки»")
		}
	case "check", "uninstall":
		// Read-only diagnostics and uninstall only need SSH host & credentials.
	default:
		return fmt.Errorf("неизвестное действие %q (ожидается deploy, check или uninstall)", act)
	}
	return nil
}

func normalizeRequest(req Request) (Request, string, int) {
	req.Host = strings.TrimSpace(req.Host)
	req.User = strings.TrimSpace(req.User)
	if req.User == "" {
		req.User = "root"
	}
	port := req.Port
	if port <= 0 {
		port = 22
	}
	host := req.Host
	if h, p, err := net.SplitHostPort(req.Host); err == nil && h != "" {
		host = h
		if pv, perr := strconv.Atoi(p); perr == nil && pv > 0 {
			port = pv
		}
	}
	req.Transport = strings.ToLower(strings.TrimSpace(req.Transport))
	if req.Transport == "" || req.Transport == "auto" {
		req.Transport = "registry"
	}
	req.GitServer = cleanHost(req.GitServer)
	if req.GitServer == "" {
		req.GitServer = "hub.mos.ru"
	}
	req.HTTPUser = strings.TrimSpace(req.HTTPUser)
	if req.HTTPUser == "" {
		req.HTTPUser = "oauth2"
	}
	req.Branch = sanitizeShellToken(req.Branch, "gt2")
	req.Repo = strings.TrimPrefix(strings.TrimSpace(req.Repo), "/")
	if req.Repo != "" && !strings.HasSuffix(req.Repo, ".git") {
		req.Repo += ".git"
	}
	req.ReleaseBaseURL = strings.TrimRight(strings.TrimSpace(req.ReleaseBaseURL), "/")
	if req.ReleaseBaseURL == "" {
		req.ReleaseBaseURL = DefaultReleaseBaseURL
	}
	req.SourceTarURL = strings.TrimSpace(req.SourceTarURL)
	if req.SourceTarURL == "" {
		req.SourceTarURL = DefaultSourceTarURL
	}
	return req, host, port
}

func cleanHost(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimRight(s, "/")
	if i := strings.IndexByte(s, '/'); i >= 0 {
		s = s[:i]
	}
	return s
}

func registryHostFor(gitHost string) string {
	h := cleanHost(gitHost)
	if h == "" {
		return "registry-hub.mos.ru"
	}
	if strings.HasPrefix(h, "hub.") {
		return "registry-" + h
	}
	return "registry." + h
}

func sanitizeShellToken(s, fallback string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' || r == '/' || r == ':' {
			b.WriteRune(r)
		}
	}
	res := b.String()
	if res == "" {
		return fallback
	}
	return res
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func isDirectHTTPReachable(gitCode, regCode string, transportMode string) bool {
	gitOK := gitCode == "200" || gitCode == "301" || gitCode == "302" || gitCode == "303" || gitCode == "307" || gitCode == "308" || gitCode == "401"
	if transportMode != "registry" && transportMode != "reg" {
		return gitOK
	}
	// For OCI Registry /v2/, HTTP 401 Unauthorized or 200 OK proves direct reachability!
	regOK := regCode == "200" || regCode == "401" || regCode == "301" || regCode == "302"
	return gitOK && regOK
}

type sshRunner struct {
	client   *ssh.Client
	isRoot   bool
	password string
}

func (r *sshRunner) run(ctx context.Context, script string) (string, error) {
	return r.runInternal(ctx, script, false)
}

func (r *sshRunner) runRoot(ctx context.Context, script string) (string, error) {
	return r.runInternal(ctx, script, !r.isRoot)
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (r *sshRunner) runInternal(ctx context.Context, script string, useSudo bool) (string, error) {
	sess, err := r.client.NewSession()
	if err != nil {
		return "", err
	}
	defer sess.Close()

	var out lockedBuffer
	sess.Stdout = &out
	sess.Stderr = &out

	cmd := "bash -s"
	var stdinData bytes.Buffer
	if useSudo {
		// Feed sudo password via stdin safely, then run script via sh -c
		cmd = "sudo -S -p '' bash -c " + shellSingleQuote(script)
		stdinData.WriteString(r.password)
		stdinData.WriteByte('\n')
		sess.Stdin = &stdinData
	} else {
		stdinData.WriteString(script)
		sess.Stdin = &stdinData
	}

	done := make(chan error, 1)
	go func() {
		done <- sess.Run(cmd)
	}()

	select {
	case err := <-done:
		return out.String(), err
	case <-ctx.Done():
		_ = sess.Signal(ssh.SIGKILL)
		_ = sess.Close()
		return out.String(), ctx.Err()
	}
}

func (r *sshRunner) uploadFile(ctx context.Context, localPath, remoteTmpPath string) (int64, error) {
	f, err := os.Open(localPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	sess, err := r.client.NewSession()
	if err != nil {
		return 0, err
	}
	defer sess.Close()

	stdin, err := sess.StdinPipe()
	if err != nil {
		return 0, err
	}
	var errBuf bytes.Buffer
	sess.Stderr = &errBuf

	if err := sess.Start("cat > " + shellSingleQuote(remoteTmpPath)); err != nil {
		return 0, err
	}

	doneCopy := make(chan struct{})
	var n int64
	var copyErr error
	go func() {
		n, copyErr = io.Copy(stdin, f)
		_ = stdin.Close()
		close(doneCopy)
	}()

	select {
	case <-ctx.Done():
		_ = sess.Close()
		return 0, ctx.Err()
	case <-doneCopy:
	}

	waitErr := sess.Wait()
	if copyErr != nil {
		return n, copyErr
	}
	if waitErr != nil {
		return n, fmt.Errorf("%w: %s", waitErr, strings.TrimSpace(errBuf.String()))
	}
	return n, nil
}

// Run executes either non-destructive server diagnostics (req.CheckOnly=true) or
// full non-destructive auto-deployment of GitTunnel V2 (with smart proxy-only WARP if needed).
func Run(ctx context.Context, rawReq Request, emit func(Event)) error {
	if emit == nil {
		emit = func(Event) {}
	}
	if err := ValidateRequest(rawReq); err != nil {
		st := Status{State: "error", Error: err.Error()}
		emit(Event{Type: "status", Status: st})
		return err
	}

	req, host, port := normalizeRequest(rawReq)
	act := effectiveAction(req)
	totalSteps := 6
	if act == "check" || act == "uninstall" {
		totalSteps = 3
	}
	st := Status{
		State:      "running",
		Action:     act,
		TotalSteps: totalSteps,
	}

	logf := func(format string, args ...any) {
		line := time.Now().Format("15:04:05") + " " + fmt.Sprintf(format, args...)
		emit(Event{Type: "log", Line: line, Status: st})
	}
	setStep := func(step int, title string) {
		st.Step = step
		st.StepTitle = title
		emit(Event{Type: "status", Status: st})
		logf("[%d/%d] %s", step, totalSteps, title)
	}
	fail := func(err error) error {
		st.State = "error"
		if st.Step > 0 {
			st.StepTitle = fmt.Sprintf("Ошибка на шаге %d/%d", st.Step, totalSteps)
		} else {
			st.StepTitle = "Ошибка"
		}
		st.Error = err.Error()
		emit(Event{Type: "status", Status: st})
		logf("ОШИБКА: %v", err)
		return err
	}

	// Ensure pure-Go DNS works on Android (no /etc/resolv.conf), without overriding native Windows DNS.
	if runtime.GOOS != "windows" || os.Getenv("GITTUNNEL_DNS") != "" {
		transport.InitAndroidDNS()
	}

	// STEP 1: Connect SSH
	setStep(1, fmt.Sprintf("Подключение по SSH к %s@%s:%d...", req.User, host, port))
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	dialer := &net.Dialer{Timeout: 12 * time.Second}
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fail(fmt.Errorf("не удалось подключиться к %s: %w", addr, err))
	}

	sshCfg := &ssh.ClientConfig{
		User: req.User,
		Auth: []ssh.AuthMethod{
			ssh.Password(req.Password),
			ssh.KeyboardInteractive(func(user, instruction string, questions []string, echos []bool) ([]string, error) {
				ans := make([]string, len(questions))
				for i := range questions {
					ans[i] = req.Password
				}
				return ans, nil
			}),
		},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), //nolint:gosec // user explicitly supplies target VPS IP & password
		Timeout:         15 * time.Second,
	}
	cc, chans, reqs, err := ssh.NewClientConn(rawConn, addr, sshCfg)
	if err != nil {
		_ = rawConn.Close()
		return fail(fmt.Errorf("ошибка авторизации SSH (%s@%s): %w", req.User, addr, err))
	}
	client := ssh.NewClient(cc, chans, reqs)
	defer client.Close()

	runner := &sshRunner{
		client:   client,
		isRoot:   req.User == "root",
		password: req.Password,
	}
	logf("SSH-соединение установлено с %s", addr)

	// STEP 2: Non-destructive system & port/service inspection
	setStep(2, "Проверка ОС, архитектуры, установленных сервисов и свободных портов...")
	report, err := inspectServer(ctx, runner, req.GitServer, req.Transport)
	if err != nil {
		return fail(fmt.Errorf("ошибка диагностики сервера: %w", err))
	}
	st.Report = report
	emit(Event{Type: "status", Status: st})

	logf("Система: %s | Архитектура: %s | Свободно ОЗУ: %d MB | Пакеты: %s",
		report.OSPretty, report.Arch, report.MemFreeMB, report.PkgMgr)
	logf("Статус на сервере: gittunnel-v2=%v (бинарник=%v), V1=%v, WARP=%v (active=%v, порт=%d)",
		report.V2SvcActive, report.V2BinExists, report.V1SvcActive, report.WarpInstalled, report.WarpActive, report.WarpProxyPort)

	if act == "uninstall" {
		setStep(3, "Безопасное удаление GitTunnel V2 (другие сервисы и порты не затрагиваются)...")
		summary, uerr := uninstallServer(ctx, runner, req, &report, host, logf)
		if uerr != nil {
			return fail(uerr)
		}
		st.Report = report
		st.State = "success"
		st.StepTitle = "Удаление завершено"
		st.Summary = summary
		emit(Event{Type: "status", Status: st})
		logf("ГОТОВО! %s", summary)
		return nil
	}

	// STEP 3: Connectivity probe from VPS to GitServer + Registry
	regHost := registryHostFor(req.GitServer)
	if req.SkipChecks && act == "deploy" {
		setStep(3, fmt.Sprintf("Режим VPN / белые списки: пропускаем проверку доступности %s...", req.GitServer))
		logf("Проверка доступности %s и %s пропущена по выбору пользователя — продолжаем установку.", req.GitServer, regHost)
	} else {
		setStep(3, fmt.Sprintf("Проверка прохождения трафика с сервера до %s и %s...", req.GitServer, regHost))
		if err := probeConnectivity(ctx, runner, &report, req.GitServer, regHost, req.Transport); err != nil {
			return fail(fmt.Errorf("ошибка проверки доступности: %w", err))
		}
		st.Report = report
		emit(Event{Type: "status", Status: st})

		logf("Прямой доступ с VPS: %s -> %s | %s -> %s | Итог: %v",
			req.GitServer, fmtProbeCode(report.DirectGitCode), regHost, fmtProbeCode(report.DirectRegCode), report.DirectOK)
		if report.WarpProxyPort > 0 {
			logf("Через существующий WARP (127.0.0.1:%d): %s -> %s | %s -> %s | Итог: %v",
				report.WarpProxyPort, req.GitServer, fmtProbeCode(report.WarpGitCode), regHost, fmtProbeCode(report.WarpRegCode), report.WarpOK)
		}
	}

	if act == "check" {
		summary := buildDiagnosticSummary(report, req.GitServer)
		st.State = "success"
		st.StepTitle = "Диагностика завершена"
		st.Summary = summary
		emit(Event{Type: "status", Status: st})
		logf("Диагностика завершена (ни один файл на сервере не изменён). %s", summary)
		return nil
	}

	if report.Arch == "" {
		return fail(errors.New("неподдерживаемая архитектура CPU сервера (поддерживаются x86_64/amd64 и arm64/aarch64)"))
	}
	if !report.HasSystemd {
		return fail(errors.New("на сервере не обнаружен systemd — автоматическая установка сервиса требует Linux с systemd"))
	}

	// STEP 4: Smart non-destructive WARP decision (ONLY if direct traffic is blocked!)
	setStep(4, "Настройка маршрута до Git-сервера (WARP ставится только при необходимости)...")
	proxyURL := ""
	switch {
	case !req.SkipChecks && report.DirectOK:
		logf("Прямой трафик с VPS проходит отлично — WARP НЕ нужен, сеть и порты сервера не трогаем!")
	case (!req.SkipChecks && report.WarpOK && report.WarpProxyPort > 0) || (req.SkipChecks && req.AutoWarp && report.WarpProxyPort > 0):
		proxyURL = fmt.Sprintf("socks5://127.0.0.1:%d", report.WarpProxyPort)
		logf("Используем уже работающий WARP proxy на %s — существующая конфигурация WARP не изменена!", proxyURL)
	case !req.AutoWarp:
		if req.SkipChecks {
			logf("Режим без проверки + авто-WARP выключен: ставим gittunnel-v2 напрямую, сеть сервера не трогаем.")
		} else {
			logf("ВНИМАНИЕ: прямой доступ к %s заблокирован (HTTP %s/%s), авто-установка WARP отключена пользователем.",
				req.GitServer, report.DirectGitCode, report.DirectRegCode)
		}
	default:
		portToUse := report.FreeProxyPort
		if portToUse <= 0 {
			portToUse = 40000
		}
		if req.SkipChecks {
			logf("Режим VPN / белые списки: настраиваем изолированный WARP proxy на свободном 127.0.0.1:%d (без проверки Mos.Hub)...", portToUse)
		} else {
			logf("Прямой доступ с VPS заблокирован — ставим/настраиваем Cloudflare WARP в режиме ТОЛЬКО proxy на свободном 127.0.0.1:%d (основной маршрут, SSH и все порты сервера остаются нетронутыми)...", portToUse)
		}
		actualPort, werr := ensureWarpProxyOnly(ctx, runner, report, portToUse, req.GitServer, regHost, req.Transport, req.SkipChecks, logf)
		if werr != nil {
			if req.SkipChecks {
				logf("ВНИМАНИЕ (режим без проверки): не удалось настроить WARP proxy (%v) — продолжаем установку gittunnel-v2 без локального proxy.", werr)
			} else {
				return fail(fmt.Errorf("не удалось настроить WARP proxy: %w", werr))
			}
		} else if actualPort > 0 {
			report.WarpInstalled = true
			report.WarpActive = true
			report.WarpProxyPort = actualPort
			report.WarpOK = !req.SkipChecks
			proxyURL = fmt.Sprintf("socks5://127.0.0.1:%d", actualPort)
			if req.SkipChecks {
				logf("WARP proxy-only настроен на %s (проверка Mos.Hub пропущена).", proxyURL)
			} else {
				logf("WARP proxy-only успешно работает на %s — трафик до %s проверен!", proxyURL, req.GitServer)
			}
		}
	}
	report.UsingWarpProxy = proxyURL
	st.Report = report
	emit(Event{Type: "status", Status: st})

	// STEP 5: Install / update /usr/local/bin/gittunnel-v2 cleanly
	setStep(5, fmt.Sprintf("Установка бинарника gittunnel-v2 (%s)...", report.Arch))
	if err := ensureServerBinary(ctx, runner, req, report, proxyURL, logf); err != nil {
		return fail(fmt.Errorf("не удалось установить бинарник сервера: %w", err))
	}

	// STEP 6: Write isolated /etc/gittunnel-v2.env + gittunnel-v2.service & verify live startup
	setStep(6, "Создание изолированного systemd-сервиса gittunnel-v2 и проверка запуска...")
	svcActive, err := installAndVerifyService(ctx, runner, req, proxyURL, logf)
	if err != nil {
		return fail(err)
	}
	report.V2BinExists = true
	report.V2SvcActive = svcActive
	st.Report = report

	modeText := "напрямую (без WARP)"
	if proxyURL != "" {
		modeText = "через изолированный WARP proxy (" + proxyURL + ")"
	}
	st.State = "success"
	st.StepTitle = "Установка завершена"
	if svcActive {
		st.Summary = fmt.Sprintf("Сервер GitTunnel V2 запущен на %s (%s), %s. Порты и сторонние конфиги сервера не затронуты.", host, report.Arch, modeText)
	} else {
		st.Summary = fmt.Sprintf("Сервер GitTunnel V2 установлен на %s (%s), %s и добавлен в автозапуск (Restart=always). Подключится к %s автоматически, как только пройдёт трафик.", host, report.Arch, modeText, req.GitServer)
	}
	emit(Event{Type: "status", Status: st})
	logf("ГОТОВО! %s", st.Summary)
	return nil
}

func inspectServer(ctx context.Context, runner *sshRunner, gitServer, trMode string) (ServerReport, error) {
	script := `set +e
OS_ID="unknown"
OS_PRETTY="$(uname -sr)"
if [ -r /etc/os-release ]; then
  . /etc/os-release 2>/dev/null
  [ -n "$ID" ] && OS_ID="$ID"
  [ -n "$PRETTY_NAME" ] && OS_PRETTY="$PRETTY_NAME"
fi
RAW_ARCH="$(uname -m)"
case "$RAW_ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  armv7l|armv7*) ARCH="arm" ;;
  *) ARCH="" ;;
esac
PKG_MGR=""
command -v apt-get >/dev/null 2>&1 && PKG_MGR="apt"
[ -z "$PKG_MGR" ] && command -v dnf >/dev/null 2>&1 && PKG_MGR="dnf"
[ -z "$PKG_MGR" ] && command -v yum >/dev/null 2>&1 && PKG_MGR="yum"
HAS_SYSTEMD="0"
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then HAS_SYSTEMD="1"; fi
MEM_FREE_MB="$(free -m 2>/dev/null | awk '/^Mem:/{print $7}')"
[ -z "$MEM_FREE_MB" ] && MEM_FREE_MB="0"
V2_BIN="0"
[ -x /usr/local/bin/gittunnel-v2 ] && V2_BIN="1"
V2_SVC="$(systemctl is-active gittunnel-v2 2>/dev/null || echo inactive)"
V1_SVC="$(systemctl is-active gittunnel 2>/dev/null || echo inactive)"
WARP_INST="0"
command -v warp-cli >/dev/null 2>&1 && WARP_INST="1"
WARP_SVC="$(systemctl is-active warp-svc 2>/dev/null || echo inactive)"
WARP_PORT="0"
if [ "$WARP_SVC" = "active" ]; then
  if command -v ss >/dev/null 2>&1; then
    WP="$(ss -tlnp 2>/dev/null | grep -i warp-svc | grep -oE '127\.0\.0\.1:[0-9]+' | head -n1 | cut -d: -f2)"
    [ -n "$WP" ] && WARP_PORT="$WP"
  fi
  if [ "$WARP_PORT" = "0" ] && command -v warp-cli >/dev/null 2>&1; then
    WP="$(warp-cli --accept-tos settings 2>/dev/null | grep -i 'Proxy port' | grep -oE '[0-9]+' | head -n1)"
    [ -n "$WP" ] && WARP_PORT="$WP"
  fi
fi
FREE_PORT="40000"
for P in $(seq 40000 40050); do
  if command -v ss >/dev/null 2>&1; then
    if ! ss -tln 2>/dev/null | grep -qE ":$P([^0-9]|$)"; then
      FREE_PORT="$P"
      break
    fi
  else
    FREE_PORT="$P"
    break
  fi
done
echo "OS_ID=$OS_ID"
echo "OS_PRETTY=$OS_PRETTY"
echo "ARCH=$ARCH"
echo "PKG_MGR=$PKG_MGR"
echo "HAS_SYSTEMD=$HAS_SYSTEMD"
echo "MEM_FREE_MB=$MEM_FREE_MB"
echo "V2_BIN=$V2_BIN"
echo "V2_SVC=$V2_SVC"
echo "V1_SVC=$V1_SVC"
echo "WARP_INST=$WARP_INST"
echo "WARP_SVC=$WARP_SVC"
echo "WARP_PORT=$WARP_PORT"
echo "FREE_PORT=$FREE_PORT"
`
	out, err := runner.run(ctx, script)
	if err != nil && strings.TrimSpace(out) == "" {
		return ServerReport{}, err
	}
	kv := parseKV(out)
	var rep ServerReport
	rep.OSID = kv["OS_ID"]
	rep.OSPretty = kv["OS_PRETTY"]
	rep.Arch = kv["ARCH"]
	rep.PkgMgr = kv["PKG_MGR"]
	rep.HasSystemd = kv["HAS_SYSTEMD"] == "1"
	rep.MemFreeMB, _ = strconv.Atoi(kv["MEM_FREE_MB"])
	rep.V2BinExists = kv["V2_BIN"] == "1"
	rep.V2SvcActive = kv["V2_SVC"] == "active"
	rep.V1SvcActive = kv["V1_SVC"] == "active"
	rep.WarpInstalled = kv["WARP_INST"] == "1"
	rep.WarpActive = kv["WARP_SVC"] == "active"
	rep.WarpProxyPort, _ = strconv.Atoi(kv["WARP_PORT"])
	rep.FreeProxyPort, _ = strconv.Atoi(kv["FREE_PORT"])
	if rep.FreeProxyPort <= 0 {
		rep.FreeProxyPort = 40000
	}
	return rep, nil
}

func probeConnectivity(ctx context.Context, runner *sshRunner, rep *ServerReport, gitHost, regHost, trMode string) error {
	probeScript := fmt.Sprintf(`set +e
probe_url() {
  local U="$1"
  local PX="$2"
  local CODE=""
  if command -v curl >/dev/null 2>&1; then
    if [ -n "$PX" ]; then
      CODE="$(curl -sS -o /dev/null -w '%%{http_code}' --proxy "$PX" --connect-timeout 6 --max-time 10 "$U" 2>/dev/null || true)"
    else
      CODE="$(curl -sS -o /dev/null -w '%%{http_code}' --connect-timeout 5 --max-time 8 "$U" 2>/dev/null || true)"
    fi
    CODE="$(printf '%%s' "$CODE" | tr -dc '0-9' | head -c 3)"
    [ -z "$CODE" ] && CODE="000"
    echo "$CODE"
  else
    echo "NOCURL"
  fi
}
echo "D_GIT=$(probe_url %s '')"
echo "D_REG=$(probe_url %s '')"
if [ %d -gt 0 ]; then
  PX="socks5h://127.0.0.1:%d"
  echo "W_GIT=$(probe_url %s "$PX")"
  echo "W_REG=$(probe_url %s "$PX")"
fi
`,
		shellSingleQuote("https://"+gitHost+"/"),
		shellSingleQuote("https://"+regHost+"/v2/"),
		rep.WarpProxyPort, rep.WarpProxyPort,
		shellSingleQuote("https://"+gitHost+"/"),
		shellSingleQuote("https://"+regHost+"/v2/"),
	)
	out, err := runner.run(ctx, probeScript)
	if err != nil && strings.TrimSpace(out) == "" {
		return err
	}
	kv := parseKV(out)
	rep.DirectGitCode = kv["D_GIT"]
	rep.DirectRegCode = kv["D_REG"]
	rep.DirectOK = isDirectHTTPReachable(rep.DirectGitCode, rep.DirectRegCode, trMode)
	if rep.WarpProxyPort > 0 {
		rep.WarpGitCode = kv["W_GIT"]
		rep.WarpRegCode = kv["W_REG"]
		rep.WarpOK = isDirectHTTPReachable(rep.WarpGitCode, rep.WarpRegCode, trMode)
	}
	return nil
}

func ensureWarpProxyOnly(ctx context.Context, runner *sshRunner, rep ServerReport, freePort int, gitHost, regHost, trMode string, skipProbe bool, logf func(string, ...any)) (int, error) {
	// Safety check: if warp-cli is already installed & connected in full-tunnel mode, DO NOT touch user's routing!
	if rep.WarpInstalled && rep.WarpActive {
		out, _ := runner.run(ctx, `warp-cli --accept-tos settings 2>/dev/null | grep -iE 'Mode:|Proxy port:' || true`)
		low := strings.ToLower(out)
		if strings.Contains(low, "mode: warp") && !strings.Contains(low, "proxy") {
			if skipProbe {
				logf("На сервере уже включён WARP в полнотуннельном режиме — не трогаем его и продолжаем установку gittunnel-v2 напрямую.")
				return 0, nil
			}
			return 0, errors.New("на сервере уже включён WARP в полнотуннельном режиме — не меняем его, чтобы не затронуть сеть сервера")
		}
	}

	if !rep.WarpInstalled {
		logf("Устанавливаем официальный пакет cloudflare-warp (%s)...", rep.PkgMgr)
		var installScript string
		switch rep.PkgMgr {
		case "apt":
			installScript = `set -e
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq curl gnupg lsb-release ca-certificates >/dev/null
CODENAME="$(lsb_release -cs 2>/dev/null || (. /etc/os-release 2>/dev/null && echo "${VERSION_CODENAME:-bookworm}"))"
[ -z "$CODENAME" ] && CODENAME="bookworm"
if ! curl -fsI "https://pkg.cloudflareclient.com/dists/${CODENAME}/Release" >/dev/null 2>&1; then
  CODENAME="bookworm"
fi
curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg | gpg --yes --dearmor --output /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ ${CODENAME} main" > /etc/apt/sources.list.d/cloudflare-client.list
apt-get update -qq
apt-get install -y -qq cloudflare-warp >/dev/null
systemctl enable --now warp-svc
`
		case "dnf", "yum":
			installScript = fmt.Sprintf(`set -e
%s install -y -q curl ca-certificates >/dev/null
curl -fsSL https://pkg.cloudflareclient.com/cloudflare-warp-ascii.repo -o /etc/yum.repos.d/cloudflare-warp.repo
%s install -y -q cloudflare-warp >/dev/null
systemctl enable --now warp-svc
`, rep.PkgMgr, rep.PkgMgr)
		default:
			return 0, fmt.Errorf("авто-установка WARP поддерживается для Debian/Ubuntu (apt) и RHEL/CentOS/Alma/Rocky (dnf/yum), обнаружено: %q", rep.PkgMgr)
		}
		if out, err := runner.runRoot(ctx, installScript); err != nil {
			return 0, fmt.Errorf("установка cloudflare-warp: %w (%s)", err, tailLines(out, 6))
		}
		logf("cloudflare-warp установлен, настраиваем изолированный proxy-режим на 127.0.0.1:%d...", freePort)
	} else {
		_, _ = runner.runRoot(ctx, "systemctl enable --now warp-svc")
	}

	// Configure STRICT proxy-only mode on free loopback port (NEVER touches system routing/firewall/ports!).
	cfgScript := fmt.Sprintf(`set -e
for i in $(seq 1 15); do
  warp-cli --accept-tos status >/dev/null 2>&1 && break
  sleep 1
done
warp-cli --accept-tos registration new >/dev/null 2>&1 || warp-cli --accept-tos register >/dev/null 2>&1 || true
warp-cli --accept-tos mode proxy >/dev/null 2>&1 || warp-cli --accept-tos set-mode proxy >/dev/null 2>&1
warp-cli --accept-tos proxy port %d >/dev/null 2>&1 || warp-cli --accept-tos set-proxy-port %d >/dev/null 2>&1
warp-cli --accept-tos connect >/dev/null 2>&1
for i in $(seq 1 12); do
  if warp-cli --accept-tos status 2>/dev/null | grep -qi "Connected"; then
    break
  fi
  sleep 1
done
echo "WARP_STATUS=$(warp-cli --accept-tos status 2>/dev/null | tr '\n' ' ')"
`, freePort, freePort)
	out, err := runner.runRoot(ctx, cfgScript)
	if err != nil {
		return 0, fmt.Errorf("настройка WARP proxy: %w (%s)", err, tailLines(out, 5))
	}

	if skipProbe {
		return freePort, nil
	}

	// Verify GitServer + Registry actually respond through the new proxy-only WARP!
	checkRep := ServerReport{WarpProxyPort: freePort}
	if err := probeConnectivity(ctx, runner, &checkRep, gitHost, regHost, trMode); err != nil {
		return 0, err
	}
	if !checkRep.WarpOK {
		return 0, fmt.Errorf("WARP proxy на 127.0.0.1:%d не смог достучаться до %s/%s (%s / %s). Если сейчас включён VPN или белые списки — включите «Без проверки Mos.Hub»",
			freePort, gitHost, regHost, fmtProbeCode(checkRep.WarpGitCode), fmtProbeCode(checkRep.WarpRegCode))
	}
	return freePort, nil
}

func ensureServerBinary(ctx context.Context, runner *sshRunner, req Request, rep ServerReport, proxyURL string, logf func(string, ...any)) error {
	if !req.ForceReinstall && rep.V2BinExists {
		logf("/usr/local/bin/gittunnel-v2 уже установлен — оставляем текущий бинарник.")
		return nil
	}

	binName := "gittunnel-v2-linux-" + rep.Arch
	tmpRemote := "/tmp/gittunnel-v2.upload"

	// Tier 1: Local precompiled binary sitting right beside the Windows EXE (works even offline from GitHub!)
	if req.LocalBinDir != "" {
		cand := filepath.Join(req.LocalBinDir, binName)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() && info.Size() > 1024*1024 {
			logf("Найден локальный бинарник %s (%.1f MB) — загружаем напрямую по SSH...", binName, float64(info.Size())/1048576.0)
			if _, err := runner.uploadFile(ctx, cand, tmpRemote); err == nil {
				installCmd := fmt.Sprintf("set -e\nchown root:root %s 2>/dev/null || true\nchmod 755 %s\nmv -f %s /usr/local/bin/gittunnel-v2\n", shellSingleQuote(tmpRemote), shellSingleQuote(tmpRemote), shellSingleQuote(tmpRemote))
				if out, err := runner.runRoot(ctx, installCmd); err == nil {
					logf("Бинарник успешно загружен в /usr/local/bin/gittunnel-v2")
					return nil
				} else {
					logf("Не удалось переместить локальный бинарник (%v: %s), пробуем скачать на сервере...", err, tailLines(out, 3))
				}
			}
		}
	}

	// Tier 2: Direct download on the VPS from GitHub Releases (with automatic fallback via WARP proxy if configured)
	dlURL := req.ReleaseBaseURL + "/" + binName
	logf("Скачиваем %s напрямую на VPS...", dlURL)
	proxyFallback := ""
	if proxyURL != "" {
		socks5h := strings.Replace(proxyURL, "socks5://", "socks5h://", 1)
		proxyFallback = fmt.Sprintf(" || curl -fSL --proxy %s --connect-timeout 10 --max-time 60 %s -o /tmp/gittunnel-v2.dl",
			shellSingleQuote(socks5h), shellSingleQuote(dlURL))
	}
	dlScript := fmt.Sprintf(`set -e
if ! command -v curl >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then DEBIAN_FRONTEND=noninteractive apt-get update -qq && apt-get install -y -qq curl ca-certificates >/dev/null; fi
  if command -v dnf >/dev/null 2>&1; then dnf install -y -q curl ca-certificates >/dev/null; fi
fi
rm -f /tmp/gittunnel-v2.dl
curl -fSL --connect-timeout 10 --max-time 60 %s -o /tmp/gittunnel-v2.dl%s
# Verify ELF binary magic header
head -c 4 /tmp/gittunnel-v2.dl | grep -q $'\x7fELF'
chmod +x /tmp/gittunnel-v2.dl
mv -f /tmp/gittunnel-v2.dl /usr/local/bin/gittunnel-v2
`, shellSingleQuote(dlURL), proxyFallback)
	if _, err := runner.runRoot(ctx, dlScript); err == nil {
		logf("Бинарник скачан из GitHub Releases в /usr/local/bin/gittunnel-v2")
		return nil
	}
	logf("Релизный бинарник по URL недоступен — пробуем сборку из исходников ветки v3 во временной папке /tmp (без засорения системы)...")

	// Tier 3: Clean ephemeral /tmp build from GitHub source tarball (leaves ZERO system changes!)
	goArch := rep.Arch
	if goArch == "arm" {
		goArch = "armv6l"
	}
	buildScript := fmt.Sprintf(`set -e
WORK="$(mktemp -d /tmp/gt-build.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
curl -fSL --connect-timeout 10 --max-time 90 "https://go.dev/dl/go1.26.0.linux-%s.tar.gz" -o "$WORK/go.tgz"
tar -C "$WORK" -xzf "$WORK/go.tgz"
curl -fSL --connect-timeout 10 --max-time 60 %s -o "$WORK/src.tgz"
mkdir -p "$WORK/src"
tar -C "$WORK/src" --strip-components=1 -xzf "$WORK/src.tgz"
cd "$WORK/src"
CGO_ENABLED=0 "$WORK/go/bin/go" build -trimpath -ldflags='-s -w' -o /tmp/gittunnel-v2.built .
chmod +x /tmp/gittunnel-v2.built
mv -f /tmp/gittunnel-v2.built /usr/local/bin/gittunnel-v2
`, goArch, shellSingleQuote(req.SourceTarURL))
	if out, err := runner.runRoot(ctx, buildScript); err != nil {
		return fmt.Errorf("не удалось ни скачать релиз, ни собрать из исходников: %w (%s)", err, tailLines(out, 6))
	}
	logf("Бинарник собран из исходников в /usr/local/bin/gittunnel-v2 (временные файлы /tmp очищены)")
	return nil
}

func sanitizeEnvValue(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return strings.TrimSpace(s)
}

func installAndVerifyService(ctx context.Context, runner *sshRunner, req Request, proxyURL string, logf func(string, ...any)) (bool, error) {
	var envLines []string
	envLines = append(envLines, "GITTUNNEL_TOKEN="+sanitizeEnvValue(req.Token))
	if strings.TrimSpace(req.PSK) != "" {
		envLines = append(envLines, "GITTUNNEL_PSK="+sanitizeEnvValue(req.PSK))
	}
	if proxyURL != "" {
		envLines = append(envLines, "HTTPS_PROXY="+sanitizeEnvValue(proxyURL))
		envLines = append(envLines, "HTTP_PROXY="+sanitizeEnvValue(proxyURL))
	}
	envContent := strings.Join(envLines, "\n") + "\n"

	afterUnit := "network-online.target"
	if proxyURL != "" {
		afterUnit = "network-online.target warp-svc.service"
	}
	execStart := fmt.Sprintf(
		"/usr/local/bin/gittunnel-v2 -mode server -transport %s -gitserver %s -userandrepo %s -http-user %s -branch %s -ipv4 -stats 15s",
		sanitizeShellToken(req.Transport, "registry"),
		sanitizeShellToken(req.GitServer, "hub.mos.ru"),
		sanitizeShellToken(req.Repo, ""),
		sanitizeShellToken(req.HTTPUser, "oauth2"),
		sanitizeShellToken(req.Branch, "gt2"),
	)

	unitContent := fmt.Sprintf(`[Unit]
Description=GitTunnel V2 Dual-Plane Server
After=%s
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=/etc/gittunnel-v2.env
ExecStart=%s
Restart=always
RestartSec=3
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
`, afterUnit, execStart)

	setupScript := fmt.Sprintf(`set -e
cat >/etc/gittunnel-v2.env <<'GTENV_EOF'
%sGTENV_EOF
chmod 600 /etc/gittunnel-v2.env

cat >/etc/systemd/system/gittunnel-v2.service <<'GTUNIT_EOF'
%sGTUNIT_EOF
chmod 644 /etc/systemd/system/gittunnel-v2.service

systemctl daemon-reload
systemctl enable gittunnel-v2 >/dev/null 2>&1
systemctl restart gittunnel-v2
sleep 3
STATE="$(systemctl is-active gittunnel-v2 2>/dev/null || echo failed)"
ENABLED="$(systemctl is-enabled gittunnel-v2 2>/dev/null || echo disabled)"
FILES_OK="0"
if [ -x /usr/local/bin/gittunnel-v2 ] && [ -f /etc/gittunnel-v2.env ] && [ -f /etc/systemd/system/gittunnel-v2.service ]; then
  FILES_OK="1"
fi
echo "SVC_STATE=$STATE"
echo "SVC_ENABLED=$ENABLED"
echo "FILES_OK=$FILES_OK"
echo "=== LOGS ==="
journalctl -u gittunnel-v2 -n 12 --no-pager 2>/dev/null || true
`, envContent, unitContent)

	out, err := runner.runRoot(ctx, setupScript)
	if err != nil {
		return false, fmt.Errorf("ошибка создания/запуска systemd-сервиса: %w (%s)", err, tailLines(out, 8))
	}

	svcState := ""
	svcEnabled := ""
	filesOK := false
	inLogs := false
	var svcLogs []string
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "SVC_STATE="):
			svcState = strings.TrimSpace(strings.TrimPrefix(line, "SVC_STATE="))
		case strings.HasPrefix(line, "SVC_ENABLED="):
			svcEnabled = strings.TrimSpace(strings.TrimPrefix(line, "SVC_ENABLED="))
		case strings.HasPrefix(line, "FILES_OK="):
			filesOK = strings.TrimSpace(strings.TrimPrefix(line, "FILES_OK=")) == "1"
		case line == "=== LOGS ===":
			inLogs = true
		case inLogs && strings.TrimSpace(line) != "":
			svcLogs = append(svcLogs, line)
		}
	}

	for _, l := range svcLogs {
		logf("[vps] %s", l)
	}
	if svcState == "active" {
		return true, nil
	}
	if req.SkipChecks && (filesOK || svcEnabled == "enabled") {
		logf("Сервис gittunnel-v2 установлен и включён в автозапуск (статус: %s — при активном VPN/ограничениях подключится к %s автоматически).", svcState, req.GitServer)
		return false, nil
	}
	return false, fmt.Errorf("сервис gittunnel-v2 не запустился (статус: %s). Если сейчас включён VPN или недоступен Mos.Hub — включите опцию «Без проверки Mos.Hub (режим VPN / белые списки)»", svcState)
}

// uninstallServer cleanly removes ONLY GitTunnel V2 (unit, env, binary, temp upload files)
// without touching V1 gittunnel, firewall, ports, SSH, or any other services.
// If req.RemoveWarp is true, it also removes cloudflare-warp ONLY when WARP is not in full-tunnel mode.
func uninstallServer(ctx context.Context, runner *sshRunner, req Request, rep *ServerReport, host string, logf func(string, ...any)) (string, error) {
	rmScript := `set +e
FOUND="0"
if [ -e /etc/systemd/system/gittunnel-v2.service ] || [ -e /etc/gittunnel-v2.env ] || [ -e /usr/local/bin/gittunnel-v2 ]; then
  FOUND="1"
fi
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
  systemctl stop gittunnel-v2 >/dev/null 2>&1 || true
  systemctl disable gittunnel-v2 >/dev/null 2>&1 || true
fi
rm -f /etc/systemd/system/gittunnel-v2.service
rm -f /etc/gittunnel-v2.env
rm -f /usr/local/bin/gittunnel-v2
rm -f /tmp/gittunnel-v2.upload /tmp/gittunnel-v2.dl /tmp/gittunnel-v2.built
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
  systemctl daemon-reload >/dev/null 2>&1 || true
  systemctl reset-failed gittunnel-v2 >/dev/null 2>&1 || true
fi
STILL_ACTIVE="no"
if command -v systemctl >/dev/null 2>&1 && [ "$(systemctl is-active gittunnel-v2 2>/dev/null)" = "active" ]; then
  STILL_ACTIVE="yes"
fi
LEFTOVER="no"
if [ -e /etc/systemd/system/gittunnel-v2.service ] || [ -e /etc/gittunnel-v2.env ] || [ -e /usr/local/bin/gittunnel-v2 ]; then
  LEFTOVER="yes"
fi
echo "FOUND=$FOUND"
echo "STILL_ACTIVE=$STILL_ACTIVE"
echo "LEFTOVER=$LEFTOVER"
`
	out, err := runner.runRoot(ctx, rmScript)
	if err != nil && strings.TrimSpace(out) == "" {
		return "", fmt.Errorf("ошибка удаления gittunnel-v2: %w", err)
	}
	kv := parseKV(out)
	if kv["STILL_ACTIVE"] == "yes" || kv["LEFTOVER"] == "yes" {
		return "", fmt.Errorf("не удалось полностью удалить gittunnel-v2 (active=%s, leftover=%s: %s)",
			kv["STILL_ACTIVE"], kv["LEFTOVER"], tailLines(out, 5))
	}

	foundV2 := kv["FOUND"] == "1"
	rep.V2BinExists = false
	rep.V2SvcActive = false
	rep.UsingWarpProxy = ""

	if foundV2 {
		logf("Удалены: gittunnel-v2.service, /etc/gittunnel-v2.env, /usr/local/bin/gittunnel-v2 (systemctl daemon-reload выполнен)")
	} else {
		logf("Компоненты gittunnel-v2 на сервере уже отсутствовали")
	}

	warpNote := ""
	if req.RemoveWarp {
		if !rep.WarpInstalled {
			logf("Cloudflare WARP не установлен на сервере — пропускаем")
			warpNote = "WARP не был установлен"
		} else {
			// Safety guard: NEVER uninstall WARP if user is running full-tunnel mode!
			modeOut, _ := runner.run(ctx, `warp-cli --accept-tos settings 2>/dev/null | grep -iE 'Mode:|Proxy port:' || true`)
			low := strings.ToLower(modeOut)
			if strings.Contains(low, "mode: warp") && !strings.Contains(low, "proxy") {
				logf("ВНИМАНИЕ: WARP работает в полнотуннельном режиме — НЕ удаляем его, чтобы не сломать сеть сервера!")
				warpNote = "WARP сохранён (полнотуннельный режим)"
			} else {
				logf("Останавливаем и удаляем Cloudflare WARP (proxy-режим)...")
				var pkgRm string
				switch rep.PkgMgr {
				case "apt":
					pkgRm = `DEBIAN_FRONTEND=noninteractive apt-get remove -y -qq cloudflare-warp >/dev/null 2>&1 || true
rm -f /etc/apt/sources.list.d/cloudflare-client.list /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg`
				case "dnf", "yum":
					pkgRm = fmt.Sprintf(`%s remove -y -q cloudflare-warp >/dev/null 2>&1 || true
rm -f /etc/yum.repos.d/cloudflare-warp.repo`, rep.PkgMgr)
				}
				warpScript := fmt.Sprintf(`set +e
warp-cli --accept-tos disconnect >/dev/null 2>&1 || true
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
  systemctl disable --now warp-svc >/dev/null 2>&1 || true
fi
%s
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
  systemctl daemon-reload >/dev/null 2>&1 || true
fi
WARP_LEFT="0"
command -v warp-cli >/dev/null 2>&1 && WARP_LEFT="1"
echo "WARP_LEFT=$WARP_LEFT"
`, pkgRm)
				wOut, wErr := runner.runRoot(ctx, warpScript)
				if wErr != nil && strings.TrimSpace(wOut) == "" {
					return "", fmt.Errorf("gittunnel-v2 удалён, но не удалось удалить WARP: %w", wErr)
				}
				wKV := parseKV(wOut)
				if wKV["WARP_LEFT"] == "0" {
					rep.WarpInstalled = false
					rep.WarpActive = false
					rep.WarpProxyPort = 0
					rep.WarpOK = false
					logf("Cloudflare WARP полностью удалён с сервера")
					warpNote = "Cloudflare WARP также удалён"
				} else {
					rep.WarpActive = false
					logf("WARP остановлен, но пакет остался в системе (%s)", tailLines(wOut, 3))
					warpNote = "WARP остановлен"
				}
			}
		}
	} else if rep.WarpInstalled {
		logf("Cloudflare WARP оставлен без изменений (флаг удаления WARP выключен)")
		warpNote = "WARP оставлен нетронутым"
	}

	var notes []string
	if foundV2 {
		notes = append(notes, fmt.Sprintf("GitTunnel V2 полностью удалён с %s", host))
	} else {
		notes = append(notes, fmt.Sprintf("GitTunnel V2 на %s не найден (сервер чист)", host))
	}
	if warpNote != "" {
		notes = append(notes, warpNote)
	}
	if rep.V1SvcActive {
		notes = append(notes, "V1 (gittunnel.service) не затронут")
	}
	notes = append(notes, "порты и сторонние конфиги не изменялись")
	return strings.Join(notes, " • "), nil
}

func fmtProbeCode(code string) string {
	c := strings.TrimSpace(code)
	switch {
	case c == "", c == "000", strings.Trim(c, "0") == "":
		return "нет ответа"
	case c == "NOCURL":
		return "нет curl"
	default:
		return "HTTP " + c
	}
}

func buildDiagnosticSummary(r ServerReport, gitServer string) string {
	var parts []string
	parts = append(parts, fmt.Sprintf("ОС: %s (%s)", r.OSPretty, r.Arch))
	if r.DirectOK {
		parts = append(parts, fmt.Sprintf("Прямой доступ к %s ЕСТЬ — WARP не нужен", gitServer))
	} else if r.WarpOK && r.WarpProxyPort > 0 {
		parts = append(parts, fmt.Sprintf("Прямой доступ закрыт, но уже работает WARP proxy на 127.0.0.1:%d — готов к использованию", r.WarpProxyPort))
	} else {
		parts = append(parts, fmt.Sprintf("Прямой доступ к %s закрыт (%s / %s) — при деплое поставится изолированный WARP proxy на свободный 127.0.0.1:%d", gitServer, fmtProbeCode(r.DirectGitCode), fmtProbeCode(r.DirectRegCode), r.FreeProxyPort))
	}
	if r.V2SvcActive {
		parts = append(parts, "gittunnel-v2 уже запущен")
	} else {
		parts = append(parts, "gittunnel-v2 ещё не установлен")
	}
	return strings.Join(parts, " • ")
}

func parseKV(s string) map[string]string {
	m := make(map[string]string)
	sc := bufio.NewScanner(strings.NewReader(s))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if k, v, ok := strings.Cut(line, "="); ok && k != "" {
			m[k] = strings.TrimSpace(v)
		}
	}
	return m
}

func tailLines(s string, maxLines int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) <= maxLines {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(strings.Join(lines[len(lines)-maxLines:], " | "))
}
