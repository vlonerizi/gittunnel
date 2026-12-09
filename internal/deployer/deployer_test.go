package deployer

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"
)

type mockExec struct {
	Cmd   string
	Stdin string
}

func startMockSSHServer(t *testing.T, expectedUser, expectedPass string, handler func(cmd string, stdin []byte) (string, uint32)) (string, int, *[]mockExec, *sync.Mutex) {
	t.Helper()

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519 keygen: %v", err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatalf("ssh signer: %v", err)
	}

	cfg := &ssh.ServerConfig{
		PasswordCallback: func(c ssh.ConnMetadata, pass []byte) (*ssh.Permissions, error) {
			if c.User() == expectedUser && string(pass) == expectedPass {
				return &ssh.Permissions{}, nil
			}
			return nil, os.ErrPermission
		},
	}
	cfg.AddHostKey(signer)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var mu sync.Mutex
	var recorded []mockExec

	go func() {
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				sconn, chans, reqs, err := ssh.NewServerConn(c, cfg)
				if err != nil {
					return
				}
				defer sconn.Close()
				go ssh.DiscardRequests(reqs)

				for newCh := range chans {
					if newCh.ChannelType() != "session" {
						_ = newCh.Reject(ssh.UnknownChannelType, "unsupported")
						continue
					}
					ch, chReqs, err := newCh.Accept()
					if err != nil {
						continue
					}
					go func(ch ssh.Channel, in <-chan *ssh.Request) {
						defer ch.Close()
						for req := range in {
							if req.Type != "exec" {
								_ = req.Reply(false, nil)
								continue
							}
							if len(req.Payload) < 4 {
								_ = req.Reply(false, nil)
								continue
							}
							cmdLen := binary.BigEndian.Uint32(req.Payload[:4])
							cmd := string(req.Payload[4 : 4+cmdLen])
							_ = req.Reply(true, nil)

							stdinBytes, _ := io.ReadAll(ch)
							mu.Lock()
							stdinPreview := string(stdinBytes)
							if len(stdinPreview) > 4096 {
								stdinPreview = stdinPreview[:64] + "...(binary)"
							}
							recorded = append(recorded, mockExec{Cmd: cmd, Stdin: stdinPreview})
							mu.Unlock()

							out, code := handler(cmd, stdinBytes)
							if out != "" {
								_, _ = io.WriteString(ch, out)
							}
							_ = ch.CloseWrite()
							var statusPayload [4]byte
							binary.BigEndian.PutUint32(statusPayload[:], code)
							_, _ = ch.SendRequest("exit-status", false, statusPayload[:])
							return
						}
					}(ch, chReqs)
				}
			}(raw)
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return host, port, &recorded, &mu
}

func makeDummyLocalBinDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	buf := make([]byte, 1024*1024+16)
	copy(buf, []byte("\x7fELFdummy"))
	if err := os.WriteFile(filepath.Join(dir, "gittunnel-v2-linux-amd64"), buf, 0o755); err != nil {
		t.Fatalf("write dummy bin: %v", err)
	}
	return dir
}

func TestValidateRequest(t *testing.T) {
	if err := ValidateRequest(Request{}); err == nil {
		t.Fatal("expected error for empty host")
	}
	if err := ValidateRequest(Request{Host: "127.0.0.1"}); err == nil {
		t.Fatal("expected error for empty password")
	}
	// Deploy requires repo + token
	if err := ValidateRequest(Request{Host: "127.0.0.1", Password: "secret", Action: "deploy"}); err == nil {
		t.Fatal("expected error for deploy without repo")
	}
	// Check and Uninstall do NOT require repo/token
	if err := ValidateRequest(Request{Host: "127.0.0.1", Password: "secret", Action: "check"}); err != nil {
		t.Fatalf("check should not require repo/token: %v", err)
	}
	if err := ValidateRequest(Request{Host: "127.0.0.1", Password: "secret", Action: "uninstall"}); err != nil {
		t.Fatalf("uninstall should not require repo/token: %v", err)
	}
	if err := ValidateRequest(Request{Host: "127.0.0.1", Password: "secret", Action: "bogus"}); err == nil {
		t.Fatal("expected error for invalid action")
	}
}

func TestDeployCheckOnlyReadOnly(t *testing.T) {
	host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
		s := string(stdin)
		switch {
		case strings.Contains(s, "OS_PRETTY="):
			return "OS_ID=ubuntu\nOS_PRETTY=Ubuntu 24.04 LTS\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=active\nWARP_INST=0\nWARP_SVC=inactive\nWARP_PORT=0\nFREE_PORT=40001\n", 0
		case strings.Contains(s, "probe_url()"):
			return "D_GIT=000\nD_REG=000\n", 0
		default:
			t.Errorf("unexpected write/exec in check-only mode: cmd=%q stdin=%q", cmd, s)
			return "", 1
		}
	})

	var last Status
	err := Run(context.Background(), Request{
		Host:      host,
		Port:      port,
		User:      "root",
		Password:  "testpass",
		Action:    "check",
		GitServer: "example.test",
		Transport: "registry",
	}, func(ev Event) {
		if ev.Type == "status" {
			last = ev.Status
		}
	})
	if err != nil {
		t.Fatalf("check failed: %v", err)
	}
	if last.State != "success" || last.TotalSteps != 3 || last.StepTitle != "Диагностика завершена" {
		t.Fatalf("unexpected status: %+v", last)
	}
	if last.Report.Arch != "amd64" || !last.Report.V1SvcActive || last.Report.DirectOK || last.Report.FreeProxyPort != 40001 {
		t.Fatalf("unexpected report: %+v", last.Report)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*recorded) != 2 {
		t.Fatalf("expected exactly 2 read-only SSH calls, got %d", len(*recorded))
	}
}

func TestDeployDirectNoWarp(t *testing.T) {
	var savedEnvScript string
	uploadedSize := 0
	host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
		if strings.HasPrefix(cmd, "cat > '/tmp/gittunnel-v2.upload'") {
			uploadedSize = len(stdin)
			return "", 0
		}
		s := string(stdin)
		switch {
		case strings.Contains(s, "OS_PRETTY="):
			return "OS_ID=debian\nOS_PRETTY=Debian 12\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=2048\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=active\nWARP_INST=0\nWARP_SVC=inactive\nWARP_PORT=0\nFREE_PORT=40000\n", 0
		case strings.Contains(s, "probe_url()"):
			return "D_GIT=200\nD_REG=401\n", 0
		case strings.Contains(s, "mv -f '/tmp/gittunnel-v2.upload' /usr/local/bin/gittunnel-v2"):
			return "", 0
		case strings.Contains(s, "/etc/systemd/system/gittunnel-v2.service"):
			savedEnvScript = s
			return "SVC_STATE=active\n=== LOGS ===\n[server] ready | transport=oci-registry-h2\n", 0
		default:
			t.Errorf("unexpected script in direct deploy: %q", s)
			return "", 1
		}
	})

	var last Status
	err := Run(context.Background(), Request{
		Host:           host,
		Port:           port,
		User:           "root",
		Password:       "testpass",
		Action:         "deploy",
		AutoWarp:       true,
		ForceReinstall: true,
		LocalBinDir:    makeDummyLocalBinDir(t),
		Transport:      "registry",
		GitServer:      "example.test",
		Repo:           "demo/tunnel.git",
		Token:          "tok-123",
		PSK:            "psk-456",
		Branch:         "gt2",
	}, func(ev Event) {
		if ev.Type == "status" {
			last = ev.Status
		}
	})
	if err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	if last.State != "success" || last.StepTitle != "Установка завершена" || !last.Report.DirectOK || !last.Report.V2SvcActive || last.Report.UsingWarpProxy != "" {
		t.Fatalf("unexpected final status: %+v", last)
	}
	if uploadedSize <= 1024*1024 {
		t.Fatalf("expected binary upload > 1MB, got %d", uploadedSize)
	}
	if strings.Contains(savedEnvScript, "HTTPS_PROXY=") {
		t.Fatalf("direct deploy must NOT set HTTPS_PROXY: %s", savedEnvScript)
	}
	if !strings.Contains(savedEnvScript, "GITTUNNEL_TOKEN=tok-123") || !strings.Contains(savedEnvScript, "GITTUNNEL_PSK=psk-456") {
		t.Fatalf("missing token/psk in env script: %s", savedEnvScript)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, ex := range *recorded {
		if strings.Contains(ex.Stdin, "cloudflare-warp") || strings.Contains(ex.Stdin, "mode proxy") || strings.Contains(ex.Stdin, "warp-cli --accept-tos connect") {
			t.Fatalf("WARP must NOT be installed or configured when direct traffic passes: %+v", ex)
		}
	}
}

func TestDeployBlockedDirectReusesExistingWarp(t *testing.T) {
	var savedEnvScript string
	host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
		if strings.HasPrefix(cmd, "cat > '/tmp/gittunnel-v2.upload'") {
			return "", 0
		}
		s := string(stdin)
		switch {
		case strings.Contains(s, "OS_PRETTY="):
			return "OS_ID=ubuntu\nOS_PRETTY=Ubuntu 22.04\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1500\nV2_BIN=1\nV2_SVC=inactive\nV1_SVC=active\nWARP_INST=1\nWARP_SVC=active\nWARP_PORT=40000\nFREE_PORT=40001\n", 0
		case strings.Contains(s, "probe_url()"):
			return "D_GIT=000\nD_REG=000\nW_GIT=200\nW_REG=401\n", 0
		case strings.Contains(s, "/etc/systemd/system/gittunnel-v2.service"):
			savedEnvScript = s
			return "SVC_STATE=active\n=== LOGS ===\n[server] ready\n", 0
		default:
			t.Errorf("unexpected script: %q", s)
			return "", 1
		}
	})

	var last Status
	err := Run(context.Background(), Request{
		Host:           host,
		Port:           port,
		User:           "root",
		Password:       "testpass",
		Action:         "deploy",
		AutoWarp:       true,
		ForceReinstall: false, // keep existing binary
		Transport:      "registry",
		GitServer:      "example.test",
		Repo:           "demo/tunnel.git",
		Token:          "tok-123",
	}, func(ev Event) {
		if ev.Type == "status" {
			last = ev.Status
		}
	})
	if err != nil {
		t.Fatalf("deploy reusing WARP failed: %v", err)
	}
	if last.Report.UsingWarpProxy != "socks5://127.0.0.1:40000" {
		t.Fatalf("expected reused WARP socks5://127.0.0.1:40000, got %q", last.Report.UsingWarpProxy)
	}
	if !strings.Contains(savedEnvScript, "HTTPS_PROXY=socks5://127.0.0.1:40000") {
		t.Fatalf("expected HTTPS_PROXY in env script: %s", savedEnvScript)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, ex := range *recorded {
		if strings.Contains(ex.Stdin, "apt-get install") {
			t.Fatalf("must NOT reinstall WARP when already working: %+v", ex)
		}
	}
}

func TestDeployBlockedDirectInstallsProxyOnlyWarp(t *testing.T) {
	var warpInstalled, warpConfiguredProxy bool
	var savedEnvScript string
	probeCalls := 0

	host, port, _, _ := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
		if strings.HasPrefix(cmd, "cat > '/tmp/gittunnel-v2.upload'") {
			return "", 0
		}
		s := string(stdin)
		switch {
		case strings.Contains(s, "OS_PRETTY="):
			return "OS_ID=debian\nOS_PRETTY=Debian 12\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=inactive\nWARP_INST=0\nWARP_SVC=inactive\nWARP_PORT=0\nFREE_PORT=40002\n", 0
		case strings.Contains(s, "probe_url()"):
			probeCalls++
			if probeCalls == 1 {
				return "D_GIT=000\nD_REG=000\n", 0
			}
			// Second probe checks new WARP proxy on 40002!
			if !strings.Contains(s, "127.0.0.1:40002") {
				t.Errorf("expected probe on free port 40002, got: %s", s)
			}
			return "D_GIT=000\nD_REG=000\nW_GIT=200\nW_REG=401\n", 0
		case strings.Contains(s, "apt-get install -y -qq cloudflare-warp"):
			warpInstalled = true
			return "", 0
		case strings.Contains(s, "warp-cli --accept-tos mode proxy"):
			if !strings.Contains(s, "proxy port 40002") {
				t.Errorf("expected WARP proxy port 40002, got: %s", s)
			}
			warpConfiguredProxy = true
			return "WARP_STATUS=Status update: Connected\n", 0
		case strings.Contains(s, "mv -f '/tmp/gittunnel-v2.upload' /usr/local/bin/gittunnel-v2"):
			return "", 0
		case strings.Contains(s, "/etc/systemd/system/gittunnel-v2.service"):
			savedEnvScript = s
			return "SVC_STATE=active\n=== LOGS ===\n[server] ready\n", 0
		default:
			t.Errorf("unexpected script: %q", s)
			return "", 1
		}
	})

	var last Status
	err := Run(context.Background(), Request{
		Host:           host,
		Port:           port,
		User:           "root",
		Password:       "testpass",
		Action:         "deploy",
		AutoWarp:       true,
		ForceReinstall: true,
		LocalBinDir:    makeDummyLocalBinDir(t),
		Transport:      "registry",
		GitServer:      "example.test",
		Repo:           "demo/tunnel.git",
		Token:          "tok-123",
	}, func(ev Event) {
		if ev.Type == "status" {
			last = ev.Status
		}
	})
	if err != nil {
		t.Fatalf("deploy with auto-warp failed: %v", err)
	}
	if !warpInstalled || !warpConfiguredProxy {
		t.Fatalf("expected proxy-only WARP install & config (installed=%v, configured=%v)", warpInstalled, warpConfiguredProxy)
	}
	if last.Report.UsingWarpProxy != "socks5://127.0.0.1:40002" {
		t.Fatalf("expected socks5://127.0.0.1:40002, got %q", last.Report.UsingWarpProxy)
	}
	if !strings.Contains(savedEnvScript, "HTTPS_PROXY=socks5://127.0.0.1:40002") {
		t.Fatalf("expected HTTPS_PROXY=socks5://127.0.0.1:40002 in env: %s", savedEnvScript)
	}
}

func TestDeployRefusesFullTunnelWarp(t *testing.T) {
	host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
		s := string(stdin)
		switch {
		case strings.Contains(s, "OS_PRETTY="):
			return "OS_ID=ubuntu\nOS_PRETTY=Ubuntu 24.04\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=inactive\nWARP_INST=1\nWARP_SVC=active\nWARP_PORT=0\nFREE_PORT=40000\n", 0
		case strings.Contains(s, "probe_url()"):
			return "D_GIT=000\nD_REG=000\n", 0
		case strings.Contains(s, "warp-cli --accept-tos settings"):
			return "Mode: Warp\n", 0
		default:
			t.Errorf("must NOT modify full-tunnel WARP, got: %q", s)
			return "", 1
		}
	})

	err := Run(context.Background(), Request{
		Host:      host,
		Port:      port,
		User:      "root",
		Password:  "testpass",
		Action:    "deploy",
		AutoWarp:  true,
		Transport: "registry",
		GitServer: "example.test",
		Repo:      "demo/tunnel.git",
		Token:     "tok-123",
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "полнотуннельном") {
		t.Fatalf("expected full-tunnel safety refusal error, got: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, ex := range *recorded {
		if strings.Contains(ex.Stdin, "mode proxy") {
			t.Fatalf("must NOT alter full-tunnel WARP mode: %+v", ex)
		}
	}
}

func TestUninstallNonDestructivePreservesV1AndWarp(t *testing.T) {
	var rmScript string
	host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
		s := string(stdin)
		switch {
		case strings.Contains(s, "OS_PRETTY="):
			return "OS_ID=ubuntu\nOS_PRETTY=Ubuntu 24.04\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=1\nV2_SVC=active\nV1_SVC=active\nWARP_INST=1\nWARP_SVC=active\nWARP_PORT=40000\nFREE_PORT=40001\n", 0
		case strings.Contains(s, "rm -f /etc/systemd/system/gittunnel-v2.service"):
			rmScript = s
			return "FOUND=1\nSTILL_ACTIVE=no\nLEFTOVER=no\n", 0
		default:
			t.Errorf("unexpected script during safe uninstall: %q", s)
			return "", 1
		}
	})

	var last Status
	err := Run(context.Background(), Request{
		Host:       host,
		Port:       port,
		User:       "root",
		Password:   "testpass",
		Action:     "uninstall",
		RemoveWarp: false,
	}, func(ev Event) {
		if ev.Type == "status" {
			last = ev.Status
		}
	})
	if err != nil {
		t.Fatalf("uninstall failed: %v", err)
	}
	if last.State != "success" || last.StepTitle != "Удаление завершено" || last.Report.V2SvcActive || last.Report.V2BinExists || !last.Report.V1SvcActive || !last.Report.WarpInstalled {
		t.Fatalf("unexpected status after uninstall: %+v", last)
	}
	if strings.Contains(rmScript, "/etc/systemd/system/gittunnel.service") || strings.Contains(rmScript, "/etc/gittunnel.env") {
		t.Fatalf("uninstall MUST NEVER touch V1 files: %s", rmScript)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, ex := range *recorded {
		if strings.Contains(ex.Stdin, "cloudflare-warp") {
			t.Fatalf("WARP must NOT be removed when RemoveWarp=false: %+v", ex)
		}
	}
}

func TestUninstallWithRemoveWarpProxyOnlyAndFullTunnelGuard(t *testing.T) {
	t.Run("removes proxy-mode WARP cleanly", func(t *testing.T) {
		warpRemoved := false
		host, port, _, _ := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
			s := string(stdin)
			switch {
			case strings.Contains(s, "OS_PRETTY="):
				return "OS_ID=debian\nOS_PRETTY=Debian 12\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=1\nV2_SVC=active\nV1_SVC=inactive\nWARP_INST=1\nWARP_SVC=active\nWARP_PORT=40000\nFREE_PORT=40001\n", 0
			case strings.Contains(s, "rm -f /etc/systemd/system/gittunnel-v2.service"):
				return "FOUND=1\nSTILL_ACTIVE=no\nLEFTOVER=no\n", 0
			case strings.Contains(s, "warp-cli --accept-tos settings"):
				return "Mode: WarpProxy\nProxy port: 40000\n", 0
			case strings.Contains(s, "apt-get remove -y -qq cloudflare-warp"):
				warpRemoved = true
				return "WARP_LEFT=0\n", 0
			default:
				t.Errorf("unexpected script: %q", s)
				return "", 1
			}
		})

		var last Status
		err := Run(context.Background(), Request{
			Host:       host,
			Port:       port,
			User:       "root",
			Password:   "testpass",
			Action:     "uninstall",
			RemoveWarp: true,
		}, func(ev Event) {
			if ev.Type == "status" {
				last = ev.Status
			}
		})
		if err != nil {
			t.Fatalf("uninstall+warp failed: %v", err)
		}
		if !warpRemoved || last.Report.WarpInstalled || last.Report.WarpActive {
			t.Fatalf("expected proxy WARP removed, got warpRemoved=%v report=%+v", warpRemoved, last.Report)
		}
	})

	t.Run("preserves full-tunnel WARP even if RemoveWarp=true", func(t *testing.T) {
		host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
			s := string(stdin)
			switch {
			case strings.Contains(s, "OS_PRETTY="):
				return "OS_ID=debian\nOS_PRETTY=Debian 12\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=1\nV2_SVC=active\nV1_SVC=inactive\nWARP_INST=1\nWARP_SVC=active\nWARP_PORT=0\nFREE_PORT=40000\n", 0
			case strings.Contains(s, "rm -f /etc/systemd/system/gittunnel-v2.service"):
				return "FOUND=1\nSTILL_ACTIVE=no\nLEFTOVER=no\n", 0
			case strings.Contains(s, "warp-cli --accept-tos settings"):
				return "Mode: Warp\n", 0
			default:
				t.Errorf("must NOT uninstall full-tunnel WARP: %q", s)
				return "", 1
			}
		})

		var last Status
		err := Run(context.Background(), Request{
			Host:       host,
			Port:       port,
			User:       "root",
			Password:   "testpass",
			Action:     "uninstall",
			RemoveWarp: true,
		}, func(ev Event) {
			if ev.Type == "status" {
				last = ev.Status
			}
		})
		if err != nil {
			t.Fatalf("uninstall with full-tunnel guard failed: %v", err)
		}
		if !strings.Contains(last.Summary, "полнотуннельный") {
			t.Fatalf("expected summary to mention preserved full-tunnel WARP: %q", last.Summary)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, ex := range *recorded {
			if strings.Contains(ex.Stdin, "apt-get remove") {
				t.Fatalf("must NOT remove full-tunnel WARP package: %+v", ex)
			}
		}
	})
}

func TestDeploySkipChecksModes(t *testing.T) {
	t.Run("skips probe and succeeds with activating service while VPN is on", func(t *testing.T) {
		host, port, recorded, mu := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
			if strings.HasPrefix(cmd, "cat > '/tmp/gittunnel-v2.upload'") {
				return "", 0
			}
			s := string(stdin)
			switch {
			case strings.Contains(s, "OS_PRETTY="):
				return "OS_ID=ubuntu\nOS_PRETTY=Ubuntu 24.04\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=inactive\nWARP_INST=0\nWARP_SVC=inactive\nWARP_PORT=0\nFREE_PORT=40000\n", 0
			case strings.Contains(s, "probe_url()"):
				t.Errorf("SkipChecks must NOT probe Mos.Hub: %s", s)
				return "", 1
			case strings.Contains(s, "mv -f '/tmp/gittunnel-v2.upload' /usr/local/bin/gittunnel-v2"):
				return "", 0
			case strings.Contains(s, "/etc/systemd/system/gittunnel-v2.service"):
				return "SVC_STATE=activating\nSVC_ENABLED=enabled\nFILES_OK=1\n=== LOGS ===\nretrying connection...\n", 0
			default:
				t.Errorf("unexpected script: %q", s)
				return "", 1
			}
		})

		var last Status
		err := Run(context.Background(), Request{
			Host:           host,
			Port:           port,
			User:           "root",
			Password:       "testpass",
			Action:         "deploy",
			AutoWarp:       false,
			ForceReinstall: true,
			SkipChecks:     true,
			LocalBinDir:    makeDummyLocalBinDir(t),
			Transport:      "registry",
			GitServer:      "example.test",
			Repo:           "demo/tunnel.git",
			Token:          "tok-123",
		}, func(ev Event) {
			if ev.Type == "status" {
				last = ev.Status
			}
		})
		if err != nil {
			t.Fatalf("skip-checks deploy failed: %v", err)
		}
		if last.State != "success" || !last.Report.V2BinExists || !strings.Contains(last.Summary, "автозапуск") {
			t.Fatalf("unexpected status: %+v", last)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, ex := range *recorded {
			if strings.Contains(ex.Stdin, "probe_url()") {
				t.Fatalf("probe_url must not run in SkipChecks mode")
			}
		}
	})

	t.Run("continues cleanly when full-tunnel WARP already active", func(t *testing.T) {
		var savedEnv string
		host, port, _, _ := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
			if strings.HasPrefix(cmd, "cat > '/tmp/gittunnel-v2.upload'") {
				return "", 0
			}
			s := string(stdin)
			switch {
			case strings.Contains(s, "OS_PRETTY="):
				return "OS_ID=debian\nOS_PRETTY=Debian 12\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=inactive\nWARP_INST=1\nWARP_SVC=active\nWARP_PORT=0\nFREE_PORT=40000\n", 0
			case strings.Contains(s, "warp-cli --accept-tos settings"):
				return "Mode: Warp\n", 0
			case strings.Contains(s, "mv -f '/tmp/gittunnel-v2.upload' /usr/local/bin/gittunnel-v2"):
				return "", 0
			case strings.Contains(s, "/etc/systemd/system/gittunnel-v2.service"):
				savedEnv = s
				return "SVC_STATE=activating\nSVC_ENABLED=enabled\nFILES_OK=1\n=== LOGS ===\n", 0
			default:
				t.Errorf("unexpected script: %q", s)
				return "", 1
			}
		})

		err := Run(context.Background(), Request{
			Host:           host,
			Port:           port,
			User:           "root",
			Password:       "testpass",
			Action:         "deploy",
			AutoWarp:       true,
			ForceReinstall: true,
			SkipChecks:     true,
			LocalBinDir:    makeDummyLocalBinDir(t),
			Transport:      "registry",
			GitServer:      "example.test",
			Repo:           "demo/tunnel.git",
			Token:          "tok-123",
		}, nil)
		if err != nil {
			t.Fatalf("expected clean install without touching full-tunnel WARP, got: %v", err)
		}
		if strings.Contains(savedEnv, "HTTPS_PROXY=") {
			t.Fatalf("should not set HTTPS_PROXY when full-tunnel WARP was left untouched: %s", savedEnv)
		}
	})

	t.Run("installs proxy-only WARP without Mos.Hub probe", func(t *testing.T) {
		var savedEnv string
		host, port, _, _ := startMockSSHServer(t, "root", "testpass", func(cmd string, stdin []byte) (string, uint32) {
			if strings.HasPrefix(cmd, "cat > '/tmp/gittunnel-v2.upload'") {
				return "", 0
			}
			s := string(stdin)
			switch {
			case strings.Contains(s, "OS_PRETTY="):
				return "OS_ID=debian\nOS_PRETTY=Debian 12\nARCH=amd64\nPKG_MGR=apt\nHAS_SYSTEMD=1\nMEM_FREE_MB=1024\nV2_BIN=0\nV2_SVC=inactive\nV1_SVC=inactive\nWARP_INST=0\nWARP_SVC=inactive\nWARP_PORT=0\nFREE_PORT=40003\n", 0
			case strings.Contains(s, "probe_url()"):
				t.Errorf("SkipChecks must NOT probe Mos.Hub after WARP install")
				return "", 1
			case strings.Contains(s, "apt-get install -y -qq cloudflare-warp"):
				return "", 0
			case strings.Contains(s, "warp-cli --accept-tos mode proxy"):
				return "WARP_STATUS=Connected\n", 0
			case strings.Contains(s, "mv -f '/tmp/gittunnel-v2.upload' /usr/local/bin/gittunnel-v2"):
				return "", 0
			case strings.Contains(s, "/etc/systemd/system/gittunnel-v2.service"):
				savedEnv = s
				return "SVC_STATE=activating\nSVC_ENABLED=enabled\nFILES_OK=1\n=== LOGS ===\n", 0
			default:
				t.Errorf("unexpected script: %q", s)
				return "", 1
			}
		})

		var last Status
		err := Run(context.Background(), Request{
			Host:           host,
			Port:           port,
			User:           "root",
			Password:       "testpass",
			Action:         "deploy",
			AutoWarp:       true,
			ForceReinstall: true,
			SkipChecks:     true,
			LocalBinDir:    makeDummyLocalBinDir(t),
			Transport:      "registry",
			GitServer:      "example.test",
			Repo:           "demo/tunnel.git",
			Token:          "tok-123",
		}, func(ev Event) {
			if ev.Type == "status" {
				last = ev.Status
			}
		})
		if err != nil {
			t.Fatalf("skip-checks + auto-warp failed: %v", err)
		}
		if last.Report.UsingWarpProxy != "socks5://127.0.0.1:40003" || !strings.Contains(savedEnv, "HTTPS_PROXY=socks5://127.0.0.1:40003") {
			t.Fatalf("expected WARP proxy 40003 wired into env, got report=%+v env=%s", last.Report, savedEnv)
		}
	})
}
