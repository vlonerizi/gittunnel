package transport

import (
	"context"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	androidDNSOnce sync.Once
	pinnedHostMap  map[string]string // lowercase hostname -> IP

	rootCAsOnce sync.Once
	rootCAsPool *x509.CertPool
)

// loadSystemOrAndroidRootCAs returns a CertPool populated from both OS defaults
// and Android's system/user CA directories (/apex/com.android.conscrypt/cacerts
// on Android 14+, /system/etc/security/cacerts on Android 8-13).
func loadSystemOrAndroidRootCAs() *x509.CertPool {
	rootCAsOnce.Do(func() {
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		androidDirs := []string{
			"/apex/com.android.conscrypt/cacerts",
			"/system/etc/security/cacerts",
			"/data/misc/user/0/cacerts-added",
		}
		loaded := 0
		for _, dir := range androidDirs {
			entries, err := os.ReadDir(dir)
			if err != nil {
				continue
			}
			for _, e := range entries {
				if e.IsDir() {
					continue
				}
				raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
				if err != nil {
					continue
				}
				if pool.AppendCertsFromPEM(raw) {
					loaded++
				}
			}
		}
		if loaded > 0 || err == nil {
			rootCAsPool = pool
		}
	})
	return rootCAsPool
}

// InitAndroidDNS configures a custom pure-Go DNS resolver and optional pre-resolved host IP
// when running on Android (where /etc/resolv.conf does not exist and CGO=0 Go otherwise
// falls back to [::1]:53 -> connection refused!).
func InitAndroidDNS() {
	androidDNSOnce.Do(func() {
		// Parse optional GITTUNNEL_HOST_MAP="hub.mos.ru=94.79.51.147"
		if hm := strings.TrimSpace(os.Getenv("GITTUNNEL_HOST_MAP")); hm != "" {
			pinnedHostMap = make(map[string]string)
			for _, pair := range strings.Split(hm, ",") {
				k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
				if ok && k != "" && v != "" {
					pinnedHostMap[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
				}
			}
		}

		// Configure fallback DNS servers if GITTUNNEL_DNS is provided (or if /etc/resolv.conf is absent).
		dnsEnv := strings.TrimSpace(os.Getenv("GITTUNNEL_DNS"))
		if dnsEnv == "" {
			if _, err := os.Stat("/etc/resolv.conf"); err == nil {
				return
			}
			// Android without GITTUNNEL_DNS env: fallback to Yandex + Google + Cloudflare DNS
			dnsEnv = "77.88.8.8,8.8.8.8,1.1.1.1"
		}

		var servers []string
		for _, s := range strings.Split(dnsEnv, ",") {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if !strings.Contains(s, ":") || (strings.Count(s, ":") > 1 && !strings.HasPrefix(s, "[")) {
				s = net.JoinHostPort(s, "53")
			}
			servers = append(servers, s)
		}
		if len(servers) == 0 {
			return
		}

		net.DefaultResolver = &net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				d := &net.Dialer{Timeout: 4 * time.Second}
				var lastErr error
				for _, srv := range servers {
					c, err := d.DialContext(ctx, "udp", srv)
					if err == nil {
						return c, nil
					}
					lastErr = err
				}
				return nil, lastErr
			},
		}
	})
}

func resolvePinnedAddr(addr string) string {
	InitAndroidDNS()
	if len(pinnedHostMap) == 0 {
		return addr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if ip, ok := pinnedHostMap[strings.ToLower(host)]; ok && ip != "" {
		return net.JoinHostPort(ip, port)
	}
	return addr
}
