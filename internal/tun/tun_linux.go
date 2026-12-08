//go:build linux

package tun

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"gvisor.dev/gvisor/pkg/buffer"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/link/channel"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv6"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
	"gvisor.dev/gvisor/pkg/waiter"

	"gittunnel/internal/mux"
)

const (
	tunMTU     = 1500
	nicID      = 1
	dnsForward = "1.1.1.1:53"
)

// StartFromUnixSocket connects to Android VpnService's abstract LocalServerSocket,
// receives the TUN ParcelFileDescriptor via SCM_RIGHTS, and runs a pure-Go gVisor
// TCP/IP + UDP-to-TCP DNS netstack tunneling all Android apps through m.
func StartFromUnixSocket(ctx context.Context, sockName string, m *mux.Mux) (func() error, error) {
	tunFile, err := receiveFD(sockName)
	if err != nil {
		return nil, fmt.Errorf("receive tun fd from %q: %w", sockName, err)
	}

	closeFn, err := startStack(ctx, tunFile, m)
	if err != nil {
		_ = tunFile.Close()
		return nil, err
	}
	return closeFn, nil
}

func receiveFD(sockName string) (*os.File, error) {
	addrName := sockName
	if strings.HasPrefix(addrName, "@") {
		addrName = "\x00" + strings.TrimPrefix(addrName, "@")
	} else if !strings.HasPrefix(addrName, "/") && !strings.HasPrefix(addrName, "\x00") {
		addrName = "\x00" + addrName
	}

	var conn *net.UnixConn
	var err error
	for attempt := 0; attempt < 25; attempt++ {
		conn, err = net.DialUnix("unix", nil, &net.UnixAddr{Name: addrName, Net: "unix"})
		if err == nil {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))

	buf := make([]byte, 16)
	oob := make([]byte, syscall.CmsgSpace(4))
	_, oobn, _, _, err := conn.ReadMsgUnix(buf, oob)
	if err != nil {
		return nil, err
	}
	msgs, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, err
	}
	for _, msg := range msgs {
		fds, err := syscall.ParseUnixRights(&msg)
		if err == nil && len(fds) > 0 {
			return os.NewFile(uintptr(fds[0]), "android-tun"), nil
		}
	}
	return nil, errors.New("no file descriptor received over unix socket")
}

func startStack(parentCtx context.Context, tunFile *os.File, m *mux.Mux) (func() error, error) {
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol, ipv6.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol},
	})

	ep := channel.New(2048, tunMTU, "")
	if tcperr := s.CreateNIC(nicID, ep); tcperr != nil {
		return nil, fmt.Errorf("gvisor CreateNIC: %v", tcperr)
	}
	if tcperr := s.SetPromiscuousMode(nicID, true); tcperr != nil {
		return nil, fmt.Errorf("gvisor Promiscuous: %v", tcperr)
	}
	if tcperr := s.SetSpoofing(nicID, true); tcperr != nil {
		return nil, fmt.Errorf("gvisor Spoofing: %v", tcperr)
	}

	// Route all IPv4 and IPv6 traffic through NIC 1.
	s.SetRouteTable([]tcpip.Route{
		{Destination: header.IPv4EmptySubnet, NIC: nicID},
		{Destination: header.IPv6EmptySubnet, NIC: nicID},
	})

	// Enable TCP SACK & auto-moderated receive buffer for smooth Speedtest & YouTube on mobile.
	sack := tcpip.TCPSACKEnabled(true)
	_ = s.SetTransportProtocolOption(tcp.ProtocolNumber, &sack)
	modRecv := tcpip.TCPModerateReceiveBufferOption(true)
	_ = s.SetTransportProtocolOption(tcp.ProtocolNumber, &modRecv)

	// TCP Forwarder: terminate every Android app TCP stream in gVisor and bridge to mux!
	tcpFwd := tcp.NewForwarder(s, 2*1024*1024, 2048, func(r *tcp.ForwarderRequest) {
		id := r.ID()
		var wq waiter.Queue
		tcpEP, tcperr := r.CreateEndpoint(&wq)
		if tcperr != nil {
			r.Complete(true)
			return
		}
		r.Complete(false)

		target := net.JoinHostPort(id.LocalAddress.String(), fmt.Sprintf("%d", id.LocalPort))
		conn := gonet.NewTCPConn(&wq, tcpEP)
		go bridgeTCP(conn, target, m)
	})
	s.SetTransportProtocolHandler(tcp.ProtocolNumber, tcpFwd.HandlePacket)

	// UDP Forwarder: convert UDP port 53 DNS queries into TCP DNS over the encrypted tunnel!
	// Non-DNS UDP (like QUIC 443) is silently ignored so Chrome/YouTube fall back to TCP cleanly.
	udpFwd := udp.NewForwarder(s, func(r *udp.ForwarderRequest) bool {
		id := r.ID()
		if id.LocalPort != 53 {
			return false
		}
		var wq waiter.Queue
		udpEP, tcperr := r.CreateEndpoint(&wq)
		if tcperr != nil {
			return false
		}
		uconn := gonet.NewUDPConn(&wq, udpEP)
		go handleUDPDNS(uconn, m)
		return true
	})
	s.SetTransportProtocolHandler(udp.ProtocolNumber, udpFwd.HandlePacket)

	ctx, cancel := context.WithCancel(parentCtx)
	var closeOnce sync.Once
	var wg sync.WaitGroup

	// Pump 1: Android TUN fd -> gVisor stack
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, tunMTU+64)
		for {
			n, err := tunFile.Read(buf)
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("[tun] read stopped: %v", err)
				}
				return
			}
			if n < 20 {
				continue
			}
			var proto tcpip.NetworkProtocolNumber
			switch buf[0] >> 4 {
			case 4:
				proto = ipv4.ProtocolNumber
			case 6:
				proto = ipv6.ProtocolNumber
			default:
				continue
			}
			pktData := make([]byte, n)
			copy(pktData, buf[:n])
			pkt := stack.NewPacketBuffer(stack.PacketBufferOptions{
				Payload: buffer.MakeWithData(pktData),
			})
			ep.InjectInbound(proto, pkt)
			pkt.DecRef()
		}
	}()

	// Pump 2: gVisor stack -> Android TUN fd
	wg.Add(1)
	go func() {
		defer wg.Done()
		var outBuf []byte
		for {
			pkt := ep.ReadContext(ctx)
			if pkt == nil {
				return
			}
			view := pkt.ToView()
			outBuf = outBuf[:0]
			outBuf = append(outBuf, view.AsSlice()...)
			view.Release()
			pkt.DecRef()
			if len(outBuf) > 0 {
				if _, err := tunFile.Write(outBuf); err != nil {
					if ctx.Err() == nil {
						log.Printf("[tun] write stopped: %v", err)
					}
					return
				}
			}
		}
	}()

	log.Printf("[tun] gVisor netstack active (MTU=%d, TCP + DNS-over-TCP)", tunMTU)

	closeFn := func() error {
		closeOnce.Do(func() {
			cancel()
			ep.Close()
			_ = tunFile.Close()
			s.Close()
			wg.Wait()
		})
		return nil
	}
	return closeFn, nil
}

func bridgeTCP(local *gonet.TCPConn, target string, m *mux.Mux) {
	defer local.Close()
	stream := m.Open(target)

	done := make(chan struct{}, 2)
	go func() {
		_, _ = mux.CopyStream(stream, local)
		stream.SendDone()
		done <- struct{}{}
	}()
	go func() {
		_, err := mux.CopyStream(local, stream)
		if err != nil && !errors.Is(err, mux.ErrStreamReset) {
			stream.Reset()
		}
		_ = local.CloseWrite()
		stream.RecvDone()
		done <- struct{}{}
	}()
	<-done
	<-done
}

// handleUDPDNS forwards UDP port 53 DNS queries as RFC 1035 TCP DNS over the encrypted tunnel
// so Android apps resolve blocked/foreign domains with zero DNS leaks!
func handleUDPDNS(uconn *gonet.UDPConn, m *mux.Mux) {
	defer uconn.Close()
	_ = uconn.SetDeadline(time.Now().Add(8 * time.Second))

	buf := make([]byte, 4096)
	n, err := uconn.Read(buf)
	if err != nil || n < 12 {
		return
	}
	query := buf[:n]

	// Open a lightweight TCP DNS stream to 1.1.1.1:53 through our remote VPS.
	stream := m.Open(dnsForward)
	defer func() {
		stream.SendDone()
		stream.RecvDone()
	}()

	tcpReq := make([]byte, 2+len(query))
	binary.BigEndian.PutUint16(tcpReq[0:2], uint16(len(query)))
	copy(tcpReq[2:], query)

	if _, err := stream.Write(tcpReq); err != nil {
		stream.Reset()
		return
	}
	_ = stream.CloseWrite()

	var lenBuf [2]byte
	if _, err := io.ReadFull(stream, lenBuf[:]); err != nil {
		return
	}
	respLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if respLen == 0 || respLen > 4096 {
		return
	}
	resp := make([]byte, respLen)
	if _, err := io.ReadFull(stream, resp); err != nil {
		return
	}
	_, _ = uconn.Write(resp)
}
