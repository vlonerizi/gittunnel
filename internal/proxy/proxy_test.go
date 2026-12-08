package proxy

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/mux"
	"gittunnel/internal/transport"
)

func TestDualSOCKS5AndHTTPConnectEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}
	bare := filepath.Join(t.TempDir(), "repo.git")
	if out, err := exec.Command("git", "init", "--bare", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v (%s)", err, out)
	}

	// Upstream target HTTP + HTTPS test server.
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Test", "ok")
		_, _ = fmt.Fprintf(w, "hello:%s", r.URL.Path)
	}))
	defer targetSrv.Close()

	targetTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "tls-ok:%s", r.URL.Path)
	}))
	defer targetTLS.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	enc, _ := codec.New("proxy-test-key")
	srvTr := transport.NewLocalTransport(bare)
	cliTr := transport.NewLocalTransport(bare)
	defer srvTr.Close()
	defer cliTr.Close()

	srvMux, err := mux.New(ctx, srvTr, enc, mux.Config{
		Server:       true,
		BranchPrefix: "px",
		TxLanes:      2,
		FlushDelay:   5 * time.Millisecond,
		PollActive:   15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srvMux.Close()

	cliMux, err := mux.New(ctx, cliTr, enc, mux.Config{
		Server:       false,
		BranchPrefix: "px",
		TxLanes:      2,
		FlushDelay:   5 * time.Millisecond,
		PollActive:   15 * time.Millisecond,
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
	px := NewServer(cliMux)
	go px.Serve(ln)

	// 1. Test plain HTTP proxy through the listener.
	proxyURL, _ := url.Parse("http://" + ln.Addr().String())
	httpClient := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
		Timeout:   10 * time.Second,
	}
	resp, err := httpClient.Get(targetSrv.URL + "/youtube-page")
	if err != nil {
		t.Fatalf("HTTP proxy GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "hello:/youtube-page" {
		t.Fatalf("HTTP proxy body = %q", string(body))
	}

	// 2. Test HTTPS CONNECT tunnel through the SAME listener.
	tlsClient := targetTLS.Client()
	tlsTr := tlsClient.Transport.(*http.Transport).Clone()
	tlsTr.Proxy = http.ProxyURL(proxyURL)
	tlsClient.Transport = tlsTr
	tlsClient.Timeout = 10 * time.Second

	resp2, err := tlsClient.Get(targetTLS.URL + "/video-chunk")
	if err != nil {
		t.Fatalf("HTTPS CONNECT failed: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if string(body2) != "tls-ok:/video-chunk" {
		t.Fatalf("HTTPS CONNECT body = %q", string(body2))
	}

	// 3. Test SOCKS5 CONNECT through the SAME listener.
	u, _ := url.Parse(targetSrv.URL)
	host, portStr, _ := net.SplitHostPort(u.Host)
	var port uint16
	_, _ = fmt.Sscanf(portStr, "%d", &port)

	c, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Greeting: ver=5, nmethods=1, no-auth=0
	_, _ = c.Write([]byte{0x05, 0x01, 0x00})
	var authRep [2]byte
	if _, err := io.ReadFull(c, authRep[:]); err != nil || authRep != [2]byte{0x05, 0x00} {
		t.Fatalf("socks5 auth reply: %v %x", err, authRep)
	}
	// CONNECT domain
	reqBuf := []byte{0x05, 0x01, 0x00, 0x03, byte(len(host))}
	reqBuf = append(reqBuf, []byte(host)...)
	var pb [2]byte
	binary.BigEndian.PutUint16(pb[:], port)
	reqBuf = append(reqBuf, pb[:]...)
	_, _ = c.Write(reqBuf)

	var connRep [10]byte
	if _, err := io.ReadFull(c, connRep[:]); err != nil || connRep[1] != 0x00 {
		t.Fatalf("socks5 connect reply: %v %x", err, connRep)
	}
	_, _ = fmt.Fprintf(c, "GET /socks5-ok HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", u.Host)
	sResp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatalf("socks5 http ReadResponse: %v", err)
	}
	sBody, _ := io.ReadAll(sResp.Body)
	sResp.Body.Close()
	if string(sBody) != "hello:/socks5-ok" {
		t.Fatalf("socks5 body = %q", string(sBody))
	}
}
