//go:build windows

package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"gittunnel/internal/clientengine"
	"gittunnel/internal/deployer"
)

//go:embed ui.html
var uiHTML []byte

// DeployPrefs stores ONLY non-secret SSH target hints locally (NEVER the SSH password!).
type DeployPrefs struct {
	Host string `json:"host"`
	Port int    `json:"port"`
	User string `json:"user"`
}

type App struct {
	mu              sync.Mutex
	cfgPath         string
	deployPrefsPath string
	portPath        string
	profile         clientengine.Profile
	engine          *clientengine.Engine
	deployer        *deployer.Manager
	sysProxy        *SysProxyManager
	tray            *TrayApp
	uiURL           string
	exitOnce        sync.Once
}

func appDataDir() string {
	base := os.Getenv("APPDATA")
	if base == "" {
		base, _ = os.UserHomeDir()
	}
	dir := filepath.Join(base, "GitTunnelV2")
	_ = os.MkdirAll(dir, 0o755)
	return dir
}

func main() {
	// Single-instance guard: if already running in tray, just open the existing UI window!
	mutexName, _ := syscall.UTF16PtrFromString("Local\\GitTunnelV2WinApp")
	hMutex, _, lastErr := procCreateMutexW.Call(0, 1, uintptr(unsafe.Pointer(mutexName)))
	if hMutex != 0 && lastErr == syscall.ERROR_ALREADY_EXISTS {
		portFile := filepath.Join(appDataDir(), "ui.port")
		if raw, err := os.ReadFile(portFile); err == nil {
			u := strings.TrimSpace(string(raw))
			if strings.HasPrefix(u, "http://127.0.0.1:") {
				openAppWindow(u)
			}
		}
		return
	}

	dir := appDataDir()
	app := &App{
		cfgPath:         filepath.Join(dir, "config.json"),
		deployPrefsPath: filepath.Join(dir, "deploy_prefs.json"),
		portPath:        filepath.Join(dir, "ui.port"),
		deployer:        deployer.NewManager(),
		sysProxy:        NewSysProxyManager(),
	}
	app.loadProfile()

	app.engine = clientengine.New(nil)
	app.engine.OnChange = func(st clientengine.State) {
		app.syncTray()
	}

	// Start localhost UI & control API on a free port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("ui listen: %v", err)
	}
	app.uiURL = "http://" + ln.Addr().String()
	_ = os.WriteFile(app.portPath, []byte(app.uiURL), 0o600)

	go app.serveHTTP(ln)

	app.tray = NewTrayApp(
		func() { openAppWindow(app.uiURL) },
		func() { app.toggleTunnel() },
		func() { app.toggleSysProxy(!app.sysProxy.IsActive()) },
		func() { app.shutdown() },
	)

	// Open the clean desktop control window right away on launch!
	go func() {
		time.Sleep(150 * time.Millisecond)
		openAppWindow(app.uiURL)
		app.mu.Lock()
		autoConn := app.profile.AutoConnect
		app.mu.Unlock()
		if autoConn {
			_ = app.startTunnel()
		}
	}()

	app.tray.Run()
	app.shutdown()
}

func (a *App) loadProfile() {
	raw, err := os.ReadFile(a.cfgPath)
	if err != nil {
		a.profile = clientengine.DefaultProfile()
		_ = a.saveProfileLocked()
		return
	}
	p := clientengine.DefaultProfile()
	if err := json.Unmarshal(raw, &p); err == nil {
		a.profile = p
	} else {
		a.profile = clientengine.DefaultProfile()
	}
}

func (a *App) saveProfileLocked() error {
	raw, err := json.MarshalIndent(a.profile, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(a.cfgPath, raw, 0o600)
}

func (a *App) startTunnel() error {
	a.mu.Lock()
	prof := a.profile
	a.mu.Unlock()

	if err := a.engine.Start(prof); err != nil {
		a.syncTray()
		return err
	}
	if prof.AutoProxy {
		if err := a.sysProxy.Enable(prof.Listen, prof.GitServer); err != nil {
			log.Printf("[win] enable sysproxy: %v", err)
		}
	}
	a.syncTray()
	return nil
}

func (a *App) stopTunnel() {
	_ = a.sysProxy.Disable()
	a.engine.Stop()
	a.syncTray()
}

func (a *App) toggleTunnel() {
	snap := a.engine.Snapshot()
	if snap.State == clientengine.StateConnected || snap.State == clientengine.StateConnecting {
		a.stopTunnel()
	} else {
		_ = a.startTunnel()
	}
}

func (a *App) toggleSysProxy(enable bool) error {
	a.mu.Lock()
	prof := a.profile
	a.mu.Unlock()

	var err error
	if enable {
		err = a.sysProxy.Enable(prof.Listen, prof.GitServer)
	} else {
		err = a.sysProxy.Disable()
	}
	a.syncTray()
	return err
}

func (a *App) syncTray() {
	if a.tray == nil {
		return
	}
	snap := a.engine.Snapshot()
	proxyOn := a.sysProxy.IsActive()
	tip := "GitTunnel V2 — Отключён"
	switch snap.State {
	case clientengine.StateConnected:
		tip = fmt.Sprintf("GitTunnel V2 — Подключён (%s)", snap.Listen)
	case clientengine.StateConnecting:
		tip = "GitTunnel V2 — Подключение..."
	case clientengine.StateError:
		tip = "GitTunnel V2 — Ошибка подключения"
	}
	a.tray.UpdateState(
		snap.State == clientengine.StateConnected,
		snap.State == clientengine.StateConnecting,
		snap.State == clientengine.StateError,
		proxyOn,
		tip,
	)
}

func (a *App) loadDeployPrefs() DeployPrefs {
	def := DeployPrefs{Port: 22, User: "root"}
	raw, err := os.ReadFile(a.deployPrefsPath)
	if err != nil {
		return def
	}
	var p DeployPrefs
	if err := json.Unmarshal(raw, &p); err != nil {
		return def
	}
	if p.Port <= 0 {
		p.Port = 22
	}
	if strings.TrimSpace(p.User) == "" {
		p.User = "root"
	}
	return p
}

func (a *App) saveDeployPrefs(p DeployPrefs) {
	p.Host = strings.TrimSpace(p.Host)
	p.User = strings.TrimSpace(p.User)
	if p.User == "" {
		p.User = "root"
	}
	if p.Port <= 0 {
		p.Port = 22
	}
	if raw, err := json.MarshalIndent(p, "", "  "); err == nil {
		_ = os.WriteFile(a.deployPrefsPath, raw, 0o600)
	}
}

func findLocalServerBinDir() string {
	exe, err := os.Executable()
	if err != nil {
		return ""
	}
	exeDir := filepath.Dir(exe)
	for _, candDir := range []string{exeDir, filepath.Join(exeDir, "releases")} {
		for _, arch := range []string{"amd64", "arm64"} {
			if st, err := os.Stat(filepath.Join(candDir, "gittunnel-v2-linux-"+arch)); err == nil && !st.IsDir() {
				return candDir
			}
		}
	}
	return exeDir
}

func (a *App) shutdown() {
	a.exitOnce.Do(func() {
		_ = a.sysProxy.Disable()
		if a.deployer != nil {
			a.deployer.Stop()
		}
		if a.engine != nil {
			a.engine.Stop()
		}
		_ = os.Remove(a.portPath)
		if a.tray != nil {
			a.tray.Quit()
		}
	})
}

func (a *App) serveHTTP(ln net.Listener) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(uiHTML)
	})
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		snap := a.engine.Snapshot()
		out := struct {
			clientengine.Snapshot
			SysProxy bool `json:"sys_proxy"`
		}{
			Snapshot: snap,
			SysProxy: a.sysProxy.IsActive(),
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/api/start", func(w http.ResponseWriter, r *http.Request) {
		go func() { _ = a.startTunnel() }()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/api/stop", func(w http.ResponseWriter, r *http.Request) {
		go a.stopTunnel()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/api/sysproxy", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := a.toggleSysProxy(req.Enabled); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			a.mu.Lock()
			p := a.profile
			a.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(p)
			return
		}
		var p clientengine.Profile
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		a.mu.Lock()
		a.profile = p
		err := a.saveProfileLocked()
		a.mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/api/share", func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		p := a.profile
		a.mu.Unlock()
		uri, err := p.EncodeShareURI()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"uri": uri})
	})
	mux.HandleFunc("/api/import", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			URI string `json:"uri"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		p, err := clientengine.DecodeShareURI(req.URI)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		a.mu.Lock()
		a.profile = p
		err = a.saveProfileLocked()
		a.mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/api/logs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"lines": a.engine.Logs.Lines()})
	})
	mux.HandleFunc("/api/deploy/prefs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(a.loadDeployPrefs())
	})
	mux.HandleFunc("/api/deploy/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(a.deployer.Snapshot())
	})
	mux.HandleFunc("/api/deploy/stop", func(w http.ResponseWriter, r *http.Request) {
		a.deployer.Stop()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/api/deploy/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Host           string `json:"host"`
			Port           int    `json:"port"`
			User           string `json:"user"`
			Password       string `json:"password"`
			Action         string `json:"action"`
			AutoWarp       bool   `json:"auto_warp"`
			ForceReinstall bool   `json:"force_reinstall"`
			SkipChecks     bool   `json:"skip_checks"`
			RemoveWarp     bool   `json:"remove_warp"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Persist ONLY non-secret host/port/user (NEVER password!)
		a.saveDeployPrefs(DeployPrefs{Host: body.Host, Port: body.Port, User: body.User})

		a.mu.Lock()
		prof := a.profile
		a.mu.Unlock()

		req := deployer.Request{
			Host:           body.Host,
			Port:           body.Port,
			User:           body.User,
			Password:       body.Password,
			Action:         body.Action,
			AutoWarp:       body.AutoWarp,
			ForceReinstall: body.ForceReinstall,
			SkipChecks:     body.SkipChecks,
			RemoveWarp:     body.RemoveWarp,
			LocalBinDir:    findLocalServerBinDir(),
			Transport:      prof.Transport,
			GitServer:      prof.GitServer,
			Repo:           prof.UserAndRepo,
			Token:          prof.Token,
			HTTPUser:       prof.HTTPUser,
			PSK:            prof.PSK,
			Branch:         prof.Branch,
		}
		if err := a.deployer.Start(req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	_ = http.Serve(ln, mux)
}

func openAppWindow(targetURL string) {
	// Prefer a sleek borderless native-feel Edge or Chrome --app window!
	userData := filepath.Join(os.Getenv("LOCALAPPDATA"), "GitTunnelV2", "WebAppProfile")
	_ = os.MkdirAll(userData, 0o755)

	candidates := []string{
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Google", "Chrome", "Application", "chrome.exe"),
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Google", "Chrome", "Application", "chrome.exe"),
	}
	for _, bin := range candidates {
		if _, err := os.Stat(bin); err == nil {
			cmd := exec.Command(bin,
				"--app="+targetURL,
				"--window-size=460,760",
				"--user-data-dir="+userData,
				"--no-first-run",
				"--no-default-browser-check",
				"--disable-extensions",
				"--disable-sync",
				"--disable-background-networking",
				"--disable-features=msImplicitSignIn,msAutoSignIn,msEdgeAccountConsistency",
			)
			if err := cmd.Start(); err == nil {
				return
			}
		}
	}
	// Fallback to default Windows browser
	_ = exec.Command("rundll32", "url.dll,FileProtocolHandler", targetURL).Start()
}
