package codec

import (
	"bytes"
	"crypto/rand"
	"testing"
)

func TestCodecPlainAndEncryptedAdaptiveCompression(t *testing.T) {
	text := bytes.Repeat([]byte(`{"videoId":"dQw4w9WgXcQ","quality":"2160p60","status":"OK"}`), 200)
	video := make([]byte, 128*1024)
	_, _ = rand.Read(video)
	aad := []byte("lane0-seq42")

	// 1. Plaintext mode: text should compress, high-entropy video should skip deflate.
	plainCodec, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	encText, compText, encryptedText, err := plainCodec.Encode(text, aad)
	if err != nil || !compText || encryptedText {
		t.Fatalf("text encode: comp=%v enc=%v err=%v", compText, encryptedText, err)
	}
	if len(encText) >= len(text)/2 {
		t.Fatalf("expected strong compression on JSON text, got %d vs %d", len(encText), len(text))
	}
	decText, err := plainCodec.Decode(encText, aad, compText, encryptedText)
	if err != nil || !bytes.Equal(decText, text) {
		t.Fatalf("text decode failed: %v", err)
	}

	encVid, compVid, encryptedVid, err := plainCodec.Encode(video, aad)
	if err != nil || compVid || encryptedVid {
		t.Fatalf("video encode should skip compression: comp=%v enc=%v err=%v", compVid, encryptedVid, err)
	}
	if !bytes.Equal(encVid, video) {
		t.Fatal("incompressible plaintext should pass through untouched")
	}

	// 2. PSK ChaCha20-Poly1305 AEAD mode
	aeadCodec, err := New("my-secret-psk")
	if err != nil {
		t.Fatal(err)
	}
	ct, comp, encFlag, err := aeadCodec.Encode(text, aad)
	if err != nil || !comp || !encFlag {
		t.Fatalf("aead encode: comp=%v enc=%v err=%v", comp, encFlag, err)
	}
	if bytes.Contains(ct, []byte("youtube")) || bytes.Contains(ct, []byte("2160p60")) {
		t.Fatal("ciphertext leaked plaintext!")
	}
	pt, err := aeadCodec.Decode(ct, aad, comp, encFlag)
	if err != nil || !bytes.Equal(pt, text) {
		t.Fatalf("aead decode failed: %v", err)
	}

	// Wrong AAD or wrong PSK must fail authentication!
	if _, err := aeadCodec.Decode(ct, []byte("wrong-aad"), comp, encFlag); err == nil {
		t.Fatal("expected AAD tamper failure")
	}
	wrongCodec, _ := New("wrong-psk")
	if _, err := wrongCodec.Decode(ct, aad, comp, encFlag); err == nil {
		t.Fatal("expected wrong PSK failure")
	}
}
