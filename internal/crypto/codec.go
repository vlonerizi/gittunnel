package codec

import (
	"bytes"
	"compress/flate"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"sync"

	"golang.org/x/crypto/chacha20poly1305"
)

// Codec provides optional ChaCha20-Poly1305 AEAD encryption and adaptive fast compression.
type Codec struct {
	aead cipher.AEAD
}

// New creates a Codec. If psk is empty, encryption is disabled (plaintext binary frames).
func New(psk string) (*Codec, error) {
	if psk == "" {
		return &Codec{}, nil
	}
	key := sha256.Sum256([]byte("gittunnel-v2-key:" + psk))
	aead, err := chacha20poly1305.New(key[:])
	if err != nil {
		return nil, err
	}
	return &Codec{aead: aead}, nil
}

// Encrypted reports whether PSK encryption is active.
func (c *Codec) Encrypted() bool {
	return c != nil && c.aead != nil
}

var flateWriterPool = sync.Pool{
	New: func() any {
		w, _ := flate.NewWriter(io.Discard, flate.BestSpeed)
		return w
	},
}

// LooksCompressible quickly inspects a sample of data to decide whether running
// deflate is worthwhile. Encrypted streams (TLS / YouTube video / QUIC / already
// compressed media) exhibit near-uniform byte distributions and skip deflate in
// microseconds to maximize throughput.
func LooksCompressible(data []byte) bool {
	n := len(data)
	if n < 64 {
		return false
	}
	// Sample up to 2048 bytes (prefix + middle)
	var freq [256]uint16
	sampleLen := n
	if sampleLen > 2048 {
		sampleLen = 2048
	}
	for i := 0; i < sampleLen; i++ {
		freq[data[i]]++
	}
	// Count distinct byte values and max frequency.
	// Uniform random/encrypted 2048-byte samples hit ~255-256 distinct bytes with max freq ~15-22.
	// Text/HTML/JS/JSON/HTTP/structured data has far fewer distinct bytes or strong skew.
	distinct := 0
	var maxFreq uint16
	for _, f := range freq {
		if f > 0 {
			distinct++
			if f > maxFreq {
				maxFreq = f
			}
		}
	}
	if sampleLen >= 512 && distinct >= 245 && int(maxFreq) < sampleLen/48 {
		return false
	}
	return true
}

// Encode optionally compresses (when beneficial) and optionally AEAD-encrypts payload.
// Returns encoded payload, whether compressed, whether encrypted.
func (c *Codec) Encode(plain, aad []byte) (out []byte, compressed bool, encrypted bool, err error) {
	body := plain

	if LooksCompressible(plain) {
		var buf bytes.Buffer
		buf.Grow(len(plain) / 2)
		fw := flateWriterPool.Get().(*flate.Writer)
		fw.Reset(&buf)
		_, werr := fw.Write(plain)
		cerr := fw.Close()
		flateWriterPool.Put(fw)
		if werr == nil && cerr == nil && buf.Len() < len(plain)-(len(plain)/20) {
			body = buf.Bytes()
			compressed = true
		}
	}

	if c != nil && c.aead != nil {
		nonce := make([]byte, chacha20poly1305.NonceSize)
		if _, err := rand.Read(nonce); err != nil {
			return nil, false, false, err
		}
		sealed := make([]byte, len(nonce), len(nonce)+len(body)+c.aead.Overhead())
		copy(sealed, nonce)
		sealed = c.aead.Seal(sealed, nonce, body, aad)
		return sealed, compressed, true, nil
	}

	return body, compressed, false, nil
}

// Decode decrypts (if encrypted) and decompresses (if compressed) payload.
func (c *Codec) Decode(data, aad []byte, compressed, encrypted bool) ([]byte, error) {
	body := data
	if encrypted {
		if c == nil || c.aead == nil {
			return nil, errors.New("codec: received encrypted batch but no -psk configured")
		}
		if len(body) < chacha20poly1305.NonceSize+c.aead.Overhead() {
			return nil, errors.New("codec: truncated encrypted payload")
		}
		nonce := body[:chacha20poly1305.NonceSize]
		ct := body[chacha20poly1305.NonceSize:]
		plain, err := c.aead.Open(nil, nonce, ct, aad)
		if err != nil {
			return nil, errors.New("codec: authentication failed (wrong -psk?)")
		}
		body = plain
	} else if c != nil && c.aead != nil {
		return nil, errors.New("codec: received unencrypted batch while -psk is enabled")
	}

	if compressed {
		fr := flate.NewReader(bytes.NewReader(body))
		plain, err := io.ReadAll(fr)
		_ = fr.Close()
		if err != nil {
			return nil, err
		}
		return plain, nil
	}

	return body, nil
}
