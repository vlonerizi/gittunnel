package mux

import (
	"encoding/binary"
	"errors"
	"fmt"

	codec "gittunnel/internal/crypto"
)

const (
	batchMagic = "GT02"

	flagEncrypted  uint8 = 1 << 0
	flagCompressed uint8 = 1 << 1

	FrameOpen uint8 = 1
	FrameData uint8 = 2
	FrameFin  uint8 = 3
	FrameRst  uint8 = 4
	FrameWin  uint8 = 5
	FramePing uint8 = 6
	FrameNack uint8 = 7

	frameHeaderSize = 17 // type(1) + streamID(8) + seq(4) + length(4)
)

// EncodeNackPayload encodes a (plane, missingSeq) NACK retransmit request into 9 bytes.
func EncodeNackPayload(plane uint8, missingSeq uint64) []byte {
	b := make([]byte, 9)
	b[0] = plane
	binary.BigEndian.PutUint64(b[1:9], missingSeq)
	return b
}

// DecodeNackPayload decodes a 9-byte FrameNack payload.
func DecodeNackPayload(b []byte) (plane uint8, missingSeq uint64, ok bool) {
	if len(b) != 9 {
		return 0, 0, false
	}
	return b[0], binary.BigEndian.Uint64(b[1:9]), true
}

// LaneAck informs a peer of the highest BatchSeq received on one of its TX lanes.
type LaneAck struct {
	LaneID   uint8
	BatchSeq uint64
}

// Frame is a single multiplexed stream frame.
type Frame struct {
	Type      uint8
	StreamID  uint64
	StreamSeq uint32
	Payload   []byte
}

// Batch is the decoded content of a single Git commit blob.
type Batch struct {
	LaneID   uint8
	Epoch    uint64
	BatchSeq uint64
	PeerAcks []LaneAck
	Frames   []Frame
}

func encodeFrames(frames []Frame) []byte {
	total := 0
	for _, f := range frames {
		total += frameHeaderSize + len(f.Payload)
	}
	buf := make([]byte, total)
	off := 0
	for _, f := range frames {
		buf[off] = f.Type
		binary.BigEndian.PutUint64(buf[off+1:off+9], f.StreamID)
		binary.BigEndian.PutUint32(buf[off+9:off+13], f.StreamSeq)
		binary.BigEndian.PutUint32(buf[off+13:off+17], uint32(len(f.Payload)))
		off += frameHeaderSize
		copy(buf[off:], f.Payload)
		off += len(f.Payload)
	}
	return buf
}

func decodeFrames(raw []byte) ([]Frame, error) {
	var frames []Frame
	off := 0
	for off < len(raw) {
		if off+frameHeaderSize > len(raw) {
			return nil, errors.New("mux: truncated frame header")
		}
		typ := raw[off]
		sid := binary.BigEndian.Uint64(raw[off+1 : off+9])
		seq := binary.BigEndian.Uint32(raw[off+9 : off+13])
		plen := int(binary.BigEndian.Uint32(raw[off+13 : off+17]))
		off += frameHeaderSize
		if off+plen > len(raw) {
			return nil, errors.New("mux: truncated frame payload")
		}
		var payload []byte
		if plen > 0 {
			payload = make([]byte, plen)
			copy(payload, raw[off:off+plen])
			off += plen
		}
		frames = append(frames, Frame{
			Type:      typ,
			StreamID:  sid,
			StreamSeq: seq,
			Payload:   payload,
		})
	}
	return frames, nil
}

// EncodeBatch serializes a Batch into a compact binary blob (optionally compressed & AEAD encrypted).
// Returns the raw blob bytes and whether the blob is already incompressible (compressed or encrypted).
func EncodeBatch(b *Batch, c *codec.Codec) (blob []byte, alreadyPacked bool, err error) {
	plain := encodeFrames(b.Frames)

	ackCount := len(b.PeerAcks)
	if ackCount > 64 {
		ackCount = 64
	}
	hdrLen := 25 + ackCount*9 + 4
	hdr := make([]byte, hdrLen)
	copy(hdr[0:4], batchMagic)
	hdr[5] = b.LaneID
	binary.BigEndian.PutUint64(hdr[8:16], b.Epoch)
	binary.BigEndian.PutUint64(hdr[16:24], b.BatchSeq)
	hdr[24] = uint8(ackCount)
	pos := 25
	for i := 0; i < ackCount; i++ {
		hdr[pos] = b.PeerAcks[i].LaneID
		binary.BigEndian.PutUint64(hdr[pos+1:pos+9], b.PeerAcks[i].BatchSeq)
		pos += 9
	}

	// Build AAD with placeholder flags/length? Better: encode first so flags & length are final in AAD!
	// Wait: AEAD needs AAD before sealing, and flags depends on compression (which runs before AEAD).
	// So we run compression + AEAD inside codec.Encode with AAD = hdr[0 : hdrLen-4] (fixed metadata
	// excluding the flags/length bytes, OR compute flags cleanly!). Let's pass fixed metadata AAD:
	// magic + laneID + epoch + batchSeq + acks (bytes 0..pos, excluding hdr[4] flags byte? Even simpler:
	// set AAD = hdr[5:pos], which binds LaneID, Epoch, BatchSeq, and all PeerAcks!).
	aad := hdr[5:pos]
	payload, compressed, encrypted, err := c.Encode(plain, aad)
	if err != nil {
		return nil, false, err
	}

	var flags uint8
	if encrypted {
		flags |= flagEncrypted
	}
	if compressed {
		flags |= flagCompressed
	}
	hdr[4] = flags
	binary.BigEndian.PutUint32(hdr[pos:pos+4], uint32(len(payload)))

	out := make([]byte, hdrLen+len(payload))
	copy(out, hdr)
	copy(out[hdrLen:], payload)
	return out, compressed || encrypted, nil
}

// DecodeBatch parses, authenticates, decrypts, and decompresses a Git blob into a Batch.
func DecodeBatch(blob []byte, c *codec.Codec) (*Batch, error) {
	if len(blob) < 29 {
		return nil, fmt.Errorf("mux: batch too short (%d bytes)", len(blob))
	}
	if string(blob[0:4]) != batchMagic {
		return nil, fmt.Errorf("mux: bad batch magic %q", string(blob[0:4]))
	}
	flags := blob[4]
	laneID := blob[5]
	epoch := binary.BigEndian.Uint64(blob[8:16])
	batchSeq := binary.BigEndian.Uint64(blob[16:24])
	ackCount := int(blob[24])
	pos := 25
	if pos+ackCount*9+4 > len(blob) {
		return nil, errors.New("mux: truncated batch acks")
	}
	var acks []LaneAck
	if ackCount > 0 {
		acks = make([]LaneAck, ackCount)
		for i := 0; i < ackCount; i++ {
			acks[i] = LaneAck{
				LaneID:   blob[pos],
				BatchSeq: binary.BigEndian.Uint64(blob[pos+1 : pos+9]),
			}
			pos += 9
		}
	}
	aad := blob[5:pos]
	payloadLen := int(binary.BigEndian.Uint32(blob[pos : pos+4]))
	pos += 4
	if pos+payloadLen > len(blob) {
		return nil, fmt.Errorf("mux: truncated batch payload (want %d have %d)", payloadLen, len(blob)-pos)
	}

	raw, err := c.Decode(blob[pos:pos+payloadLen], aad, flags&flagCompressed != 0, flags&flagEncrypted != 0)
	if err != nil {
		return nil, err
	}
	frames, err := decodeFrames(raw)
	if err != nil {
		return nil, err
	}
	return &Batch{
		LaneID:   laneID,
		Epoch:    epoch,
		BatchSeq: batchSeq,
		PeerAcks: acks,
		Frames:   frames,
	}, nil
}
