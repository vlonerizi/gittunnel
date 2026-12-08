//go:build windows

package main

import (
	"fmt"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/windows/registry"
)

const (
	internetSettingsPath          = `Software\Microsoft\Windows\CurrentVersion\Internet Settings`
	internetOptionSettingsChanged = 39
	internetOptionRefresh         = 37
	defaultProxyBypass            = "localhost;127.*;10.*;192.168.*;172.16.*;*.local;hub.mos.ru;registry-hub.mos.ru;*.mos.ru;<local>"
)

var (
	wininetDLL         = syscall.NewLazyDLL("wininet.dll")
	procInternetSetOpt = wininetDLL.NewProc("InternetSetOptionW")
)

type savedProxyState struct {
	hadOriginal bool
	enable      uint32
	server      string
	override    string
}

// SysProxyManager safely enables/disables the Windows per-user HTTP/HTTPS system proxy
// with automatic bypass for hub.mos.ru and guaranteed restoration on exit.
type SysProxyManager struct {
	mu      sync.Mutex
	active  bool
	listen  string
	saved   savedProxyState
	bypass  string
}

func NewSysProxyManager() *SysProxyManager {
	return &SysProxyManager{bypass: defaultProxyBypass}
}

func (m *SysProxyManager) IsActive() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active
}

func notifyWinInet() {
	_, _, _ = procInternetSetOpt.Call(0, internetOptionSettingsChanged, 0, 0)
	_, _, _ = procInternetSetOpt.Call(0, internetOptionRefresh, 0, 0)
}

// Enable sets Windows system proxy to listenAddr while bypassing hub.mos.ru and local subnets.
func (m *SysProxyManager) Enable(listenAddr, gitHost string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	k, err := registry.OpenKey(registry.CURRENT_USER, internetSettingsPath, registry.QUERY_VALUE|registry.SET_VALUE)
	if err != nil {
		return fmt.Errorf("open internet settings registry: %w", err)
	}
	defer k.Close()

	if !m.active {
		en, _, _ := k.GetIntegerValue("ProxyEnable")
		srv, _, _ := k.GetStringValue("ProxyServer")
		ovr, _, _ := k.GetStringValue("ProxyOverride")
		m.saved = savedProxyState{
			hadOriginal: true,
			enable:      uint32(en),
			server:      srv,
			override:    ovr,
		}
	}

	bypass := m.bypass
	hostOnly := strings.TrimSpace(gitHost)
	if idx := strings.IndexByte(hostOnly, ':'); idx > 0 {
		hostOnly = hostOnly[:idx]
	}
	hostOnly = strings.TrimPrefix(strings.TrimPrefix(hostOnly, "https://"), "http://")
	if hostOnly != "" && !strings.Contains(strings.ToLower(bypass), strings.ToLower(hostOnly)) {
		bypass = hostOnly + ";" + bypass
	}

	if err := k.SetDWordValue("ProxyEnable", 1); err != nil {
		return err
	}
	if err := k.SetStringValue("ProxyServer", listenAddr); err != nil {
		return err
	}
	if err := k.SetStringValue("ProxyOverride", bypass); err != nil {
		return err
	}

	m.active = true
	m.listen = listenAddr
	notifyWinInet()
	return nil
}

// Disable restores the original Windows system proxy settings cleanly.
func (m *SysProxyManager) Disable() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.active {
		return nil
	}

	k, err := registry.OpenKey(registry.CURRENT_USER, internetSettingsPath, registry.SET_VALUE)
	if err != nil {
		return err
	}
	defer k.Close()

	if m.saved.hadOriginal && m.saved.enable == 1 && m.saved.server != "" && m.saved.server != m.listen {
		_ = k.SetDWordValue("ProxyEnable", 1)
		_ = k.SetStringValue("ProxyServer", m.saved.server)
		_ = k.SetStringValue("ProxyOverride", m.saved.override)
	} else {
		_ = k.SetDWordValue("ProxyEnable", 0)
	}

	m.active = false
	notifyWinInet()
	return nil
}
