package proxy

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gittunnel/internal/mux"
)

// Server accepts both SOCKS5 and HTTP/HTTPS CONNECT proxy connections on a single port
// and tunnels them through a mux.Mux.
type Server struct {
	mux *mux.Mux
}

func NewServer(m *mux.Mux) *Server {
	return &Server{mux: m}
}

// Serve accepts connections from ln until ln is closed.
func (s *Server) Serve(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go s.HandleConn(c)
	}
}

// HandleConn auto-detects SOCKS5 (0x05) vs HTTP/HTTPS CONNECT and bridges the stream.
func (s *Server) HandleConn(local net.Conn) {
	defer local.Close()
	if tc, ok := local.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(30 * time.Second)
	}

	br := bufio.NewReaderSize(local, 32*1024)
	_ = local.SetDeadline(time.Now().Add(15 * time.Second))
	first, err := br.Peek(1)
	if err != nil {
		return
	}

	if first[0] == 0x05 {
		s.handleSOCKS5(local, br)
		return
	}
	s.handleHTTP(local, br)
}

func (s *Server) handleSOCKS5(local net.Conn, br *bufio.Reader) {
	target, err := socks5Handshake(local, br)
	if err != nil {
		log.Printf("[socks5] %v", err)
		return
	}
	_ = local.SetDeadline(time.Time{})

	// Optimistic 0-RTT open: immediately reply success so the browser writes TLS ClientHello
	// right away and both OPEN + ClientHello coalesce into the very same Git commit!
	stream := s.mux.Open(target)
	if err := socks5Reply(local, 0x00); err != nil {
		stream.Reset()
		stream.SendDone()
		stream.RecvDone()
		return
	}
	bridge(local, br, stream)
}

func (s *Server) handleHTTP(local net.Conn, br *bufio.Reader) {
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	_ = local.SetDeadline(time.Time{})

	if req.Method == http.MethodConnect {
		target := req.Host
		if !hasPort(target) {
			target = net.JoinHostPort(target, "443")
		}
		stream := s.mux.Open(target)
		if _, err := io.WriteString(local, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			stream.Reset()
			stream.SendDone()
			stream.RecvDone()
			return
		}
		bridge(local, br, stream)
		return
	}

	// Plain HTTP proxy request (e.g. GET http://example.com/path HTTP/1.1)
	target := req.Host
	if target == "" {
		target = req.URL.Host
	}
	if target == "" {
		_, _ = io.WriteString(local, "HTTP/1.1 400 Bad Request\r\n\r\n")
		return
	}
	if !hasPort(target) {
		target = net.JoinHostPort(target, "80")
	}

	// Rewrite proxy-form URL to origin-form before forwarding.
	req.RequestURI = ""
	req.URL.Scheme = ""
	req.URL.Host = ""
	req.Header.Del("Proxy-Connection")
	req.Header.Del("Proxy-Authenticate")
	req.Header.Del("Proxy-Authorization")

	stream := s.mux.Open(target)
	if err := req.Write(stream); err != nil {
		stream.Reset()
		stream.SendDone()
		stream.RecvDone()
		return
	}
	bridge(local, br, stream)
}

func bridge(local net.Conn, br *bufio.Reader, stream *mux.Stream) {
	var reader io.Reader = local
	if br.Buffered() > 0 {
		reader = br
	}

	done := make(chan struct{}, 2)
	go func() { // local app -> peer
		_, err := mux.CopyStream(stream, reader)
		if err != nil {
			stream.SendDone()
		} else {
			stream.SendDone()
		}
		done <- struct{}{}
	}()
	go func() { // peer -> local app
		_, err := mux.CopyStream(local, stream)
		if err != nil && !errors.Is(err, mux.ErrStreamReset) {
			// Local browser closed/aborted early (e.g. YouTube seek/tab close):
			// send high-priority RST immediately so the server stops downloading!
			stream.Reset()
		}
		mux.CloseWrite(local)
		stream.RecvDone()
		done <- struct{}{}
	}()
	<-done
	<-done
}

func hasPort(hostport string) bool {
	if strings.HasPrefix(hostport, "[") {
		return strings.Contains(hostport, "]:")
	}
	return strings.Contains(hostport, ":")
}

func socks5Handshake(c net.Conn, r *bufio.Reader) (string, error) {
	var g [2]byte
	if _, err := io.ReadFull(r, g[:]); err != nil {
		return "", err
	}
	if g[0] != 0x05 {
		return "", fmt.Errorf("not socks5: version %d", g[0])
	}
	methods := make([]byte, int(g[1]))
	if _, err := io.ReadFull(r, methods); err != nil {
		return "", err
	}
	noAuth := false
	for _, m := range methods {
		if m == 0x00 {
			noAuth = true
			break
		}
	}
	if !noAuth {
		_, _ = c.Write([]byte{0x05, 0xFF})
		return "", errors.New("client requires auth")
	}
	if _, err := c.Write([]byte{0x05, 0x00}); err != nil {
		return "", err
	}

	var req [4]byte
	if _, err := io.ReadFull(r, req[:]); err != nil {
		return "", err
	}
	if req[0] != 0x05 {
		return "", errors.New("bad request version")
	}
	if req[1] != 0x01 {
		_ = socks5Reply(c, 0x07) // command not supported (UDP ASSOCIATE / BIND -> browsers fall back to TCP)
		return "", fmt.Errorf("unsupported socks5 cmd 0x%02x", req[1])
	}

	var host string
	switch req[3] {
	case 0x01: // IPv4
		var b [4]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return "", err
		}
		host = net.IP(b[:]).String()
	case 0x03: // Domain
		l, err := r.ReadByte()
		if err != nil {
			return "", err
		}
		b := make([]byte, int(l))
		if _, err := io.ReadFull(r, b); err != nil {
			return "", err
		}
		host = string(b)
	case 0x04: // IPv6
		var b [16]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return "", err
		}
		host = net.IP(b[:]).String()
	default:
		_ = socks5Reply(c, 0x08)
		return "", errors.New("bad address type")
	}

	var p [2]byte
	if _, err := io.ReadFull(r, p[:]); err != nil {
		return "", err
	}
	return net.JoinHostPort(host, strconv.Itoa(int(binary.BigEndian.Uint16(p[:])))), nil
}

func socks5Reply(c net.Conn, code byte) error {
	_, err := c.Write([]byte{0x05, code, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	return err
}
