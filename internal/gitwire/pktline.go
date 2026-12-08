package gitwire

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ZeroSHA is the all-zero 40-hex-character SHA-1 used by Git for absent refs.
const ZeroSHA = "0000000000000000000000000000000000000000"

// PktKind classifies a Git pkt-line packet.
type PktKind int

const (
	PktData PktKind = iota
	PktFlush
	PktDelim
	PktResponseEnd
)

// AppendPkt appends a single Git pkt-line frame to dst.
func AppendPkt(dst []byte, payload []byte) []byte {
	n := len(payload) + 4
	var hdr [4]byte
	const hexDigits = "0123456789abcdef"
	hdr[0] = hexDigits[(n>>12)&0xf]
	hdr[1] = hexDigits[(n>>8)&0xf]
	hdr[2] = hexDigits[(n>>4)&0xf]
	hdr[3] = hexDigits[n&0xf]
	dst = append(dst, hdr[:]...)
	dst = append(dst, payload...)
	return dst
}

// AppendPktString appends a string as a Git pkt-line frame.
func AppendPktString(dst []byte, s string) []byte {
	return AppendPkt(dst, []byte(s))
}

// WritePkt writes a single Git pkt-line frame to w.
func WritePkt(w io.Writer, payload []byte) error {
	buf := AppendPkt(make([]byte, 0, len(payload)+4), payload)
	_, err := w.Write(buf)
	return err
}

// WritePktString writes s as a single Git pkt-line frame to w.
func WritePktString(w io.Writer, s string) error {
	return WritePkt(w, []byte(s))
}

// WriteFlush writes a flush-pkt ("0000").
func WriteFlush(w io.Writer) error {
	_, err := w.Write([]byte("0000"))
	return err
}

// WriteDelim writes a delim-pkt ("0001") used in Git protocol v2.
func WriteDelim(w io.Writer) error {
	_, err := w.Write([]byte("0001"))
	return err
}

// ReadPkt reads one pkt-line frame from r.
func ReadPkt(r io.Reader) ([]byte, PktKind, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, PktData, err
	}
	n, err := strconv.ParseInt(string(hdr[:]), 16, 32)
	if err != nil {
		return nil, PktData, fmt.Errorf("gitwire: invalid pkt-line header %q: %w", string(hdr[:]), err)
	}
	switch n {
	case 0:
		return nil, PktFlush, nil
	case 1:
		return nil, PktDelim, nil
	case 2:
		return nil, PktResponseEnd, nil
	}
	if n < 4 || n > 65536 {
		return nil, PktData, fmt.Errorf("gitwire: invalid pkt-line length %d", n)
	}
	payload := make([]byte, n-4)
	if n > 4 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, PktData, err
		}
	}
	return payload, PktData, nil
}

// RefAdvertisement holds parsed refs and capabilities from a Git server.
type RefAdvertisement struct {
	Version int               // 1 or 2
	Refs    map[string]string // refname -> 40-char hex sha
	Caps    map[string]string // capability name -> value ("" if boolean)
}

// ParseRefAdvertisement reads a Git v0/v1 or v2 capability/ref advertisement
// until the terminating flush packet. Handles Smart HTTP "# service=..." preamble.
func ParseRefAdvertisement(r io.Reader) (*RefAdvertisement, error) {
	ad := &RefAdvertisement{
		Version: 1,
		Refs:    make(map[string]string),
		Caps:    make(map[string]string),
	}

	first := true
	sawServiceHeader := false
	for {
		pkt, kind, err := ReadPkt(r)
		if err != nil {
			if errors.Is(err, io.EOF) && !first {
				return ad, nil
			}
			return nil, err
		}
		if kind == PktFlush {
			// In Smart HTTP, the "# service=git-..." line is followed by a flush
			// packet before the actual ref advertisement begins.
			if sawServiceHeader && first {
				sawServiceHeader = false
				continue
			}
			return ad, nil
		}
		if kind != PktData {
			continue
		}
		line := strings.TrimRight(string(pkt), "\r\n")
		if len(line) == 0 {
			continue
		}
		if strings.HasPrefix(line, "# ") {
			sawServiceHeader = true
			continue
		}

		if first {
			first = false
			if line == "version 2" {
				ad.Version = 2
				continue
			}
		}

		if ad.Version == 2 {
			k, v, _ := strings.Cut(line, "=")
			ad.Caps[k] = v
			continue
		}

		// Protocol v0/v1: first ref line may contain NUL-separated capabilities.
		refPart := line
		if idx := strings.IndexByte(line, 0); idx >= 0 {
			refPart = line[:idx]
			capStr := strings.TrimSpace(line[idx+1:])
			for _, field := range strings.Fields(capStr) {
				k, v, _ := strings.Cut(field, "=")
				ad.Caps[k] = v
			}
		}
		sha, refName, ok := strings.Cut(refPart, " ")
		if !ok || len(sha) != 40 {
			continue
		}
		if refName == "capabilities^{}" {
			continue
		}
		ad.Refs[refName] = sha
	}
}

// ParseLsRefsResponse parses the output of a Git protocol v2 `ls-refs` command.
func ParseLsRefsResponse(r io.Reader) (map[string]string, error) {
	refs := make(map[string]string)
	for {
		pkt, kind, err := ReadPkt(r)
		if err != nil {
			return nil, err
		}
		if kind == PktFlush || kind == PktResponseEnd {
			return refs, nil
		}
		if kind != PktData {
			continue
		}
		line := strings.TrimRight(string(pkt), "\r\n")
		fields := strings.Fields(line)
		if len(fields) >= 2 && len(fields[0]) == 40 {
			refs[fields[1]] = fields[0]
		}
	}
}

// ParseReportStatus parses the server response after `git-receive-pack`.
// It handles both plain report-status and side-band-64k wrapped responses.
func ParseReportStatus(r io.Reader) (bool, map[string]string, error) {
	unpackOK := false
	refErrs := make(map[string]string)
	var sbBuf bytes.Buffer
	usedSideband := false

	for {
		pkt, kind, err := ReadPkt(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return unpackOK, refErrs, err
		}
		if kind == PktFlush || kind == PktResponseEnd {
			break
		}
		if kind != PktData || len(pkt) == 0 {
			continue
		}
		// Detect sideband framing (band 1 = status payload, 2 = progress, 3 = fatal).
		if pkt[0] == 1 || pkt[0] == 2 || pkt[0] == 3 {
			usedSideband = true
			switch pkt[0] {
			case 1:
				sbBuf.Write(pkt[1:])
			case 3:
				return false, refErrs, fmt.Errorf("remote error: %s", strings.TrimSpace(string(pkt[1:])))
			}
			continue
		}
		parseReportLine(string(pkt), &unpackOK, refErrs)
	}

	if usedSideband && sbBuf.Len() > 0 {
		for {
			pkt, kind, err := ReadPkt(&sbBuf)
			if err != nil || kind == PktFlush {
				break
			}
			if kind == PktData {
				parseReportLine(string(pkt), &unpackOK, refErrs)
			}
		}
	}

	return unpackOK, refErrs, nil
}

func parseReportLine(raw string, unpackOK *bool, refErrs map[string]string) {
	line := strings.TrimRight(raw, "\r\n")
	switch {
	case line == "unpack ok":
		*unpackOK = true
	case strings.HasPrefix(line, "unpack "):
		*unpackOK = false
		refErrs["__unpack__"] = strings.TrimPrefix(line, "unpack ")
	case strings.HasPrefix(line, "ok "):
		// Ref updated cleanly.
	case strings.HasPrefix(line, "ng "):
		rest := strings.TrimPrefix(line, "ng ")
		ref, reason, _ := strings.Cut(rest, " ")
		refErrs[ref] = reason
	}
}

// ReadUploadPackV1 reads the server's response to a Git protocol v1 `upload-pack`
// fetch request (handling both side-band-64k/side-band and raw non-sideband packfiles).
func ReadUploadPackV1(r *bufio.Reader) ([]byte, error) {
	var pack bytes.Buffer
	for {
		// Check if the stream transitioned directly to a raw non-sideband PACK stream.
		if pack.Len() == 0 {
			if peek, err := r.Peek(4); err == nil && string(peek) == "PACK" {
				return io.ReadAll(r)
			}
		}
		pkt, kind, err := ReadPkt(r)
		if err != nil {
			if errors.Is(err, io.EOF) && pack.Len() > 0 {
				return pack.Bytes(), nil
			}
			return nil, err
		}
		if kind == PktFlush {
			if pack.Len() > 0 {
				return pack.Bytes(), nil
			}
			continue
		}
		if kind != PktData || len(pkt) == 0 {
			continue
		}
		// Before packfile data starts, server may send NAK / ACK lines.
		switch pkt[0] {
		case 1:
			pack.Write(pkt[1:])
		case 2:
			// Progress message - ignore.
		case 3:
			return nil, fmt.Errorf("upload-pack error: %s", strings.TrimSpace(string(pkt[1:])))
		default:
			line := strings.TrimSpace(string(pkt))
			if line == "NAK" || strings.HasPrefix(line, "ACK ") || strings.HasPrefix(line, "shallow ") {
				continue
			}
			if strings.HasPrefix(line, "ERR ") {
				return nil, fmt.Errorf("upload-pack: %s", line)
			}
		}
	}
}

// ReadUploadPackV2 reads the server's response to a Git protocol v2 `fetch`
// command and returns the raw packfile bytes.
func ReadUploadPackV2(r *bufio.Reader) ([]byte, error) {
	var pack bytes.Buffer
	inPack := false
	for {
		pkt, kind, err := ReadPkt(r)
		if err != nil {
			if errors.Is(err, io.EOF) && pack.Len() > 0 {
				return pack.Bytes(), nil
			}
			return nil, err
		}
		if kind == PktFlush || kind == PktResponseEnd {
			return pack.Bytes(), nil
		}
		if kind == PktDelim {
			continue
		}
		if kind != PktData || len(pkt) == 0 {
			continue
		}
		if !inPack {
			line := strings.TrimSpace(string(pkt))
			if line == "packfile" {
				inPack = true
				continue
			}
			if strings.HasPrefix(line, "ERR ") {
				return nil, fmt.Errorf("fetch v2: %s", line)
			}
			continue
		}
		switch pkt[0] {
		case 1:
			pack.Write(pkt[1:])
		case 2:
			// Progress - ignore.
		case 3:
			return nil, fmt.Errorf("fetch v2 sideband error: %s", strings.TrimSpace(string(pkt[1:])))
		}
	}
}

// HexToSHA parses a 40-char hex SHA-1 string into [20]byte.
func HexToSHA(s string) ([20]byte, error) {
	var out [20]byte
	if len(s) != 40 {
		return out, fmt.Errorf("invalid sha length %d", len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, err
	}
	copy(out[:], b)
	return out, nil
}

// SHAToHex formats a 20-byte SHA-1 as lowercase hex.
func SHAToHex(sha [20]byte) string {
	return hex.EncodeToString(sha[:])
}

// IsZeroSHA reports whether sha is all zeroes.
func IsZeroSHA(sha [20]byte) bool {
	var z [20]byte
	return sha == z
}
