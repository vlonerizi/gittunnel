package clientengine

import "testing"

func TestShareURIRoundTrip(t *testing.T) {
	orig := DefaultProfile()
	orig.UserAndRepo = "demo/repo.git"
	orig.Token = "glpat-example-token"
	orig.PSK = "example-psk-123"
	orig.PollMs = 45
	orig.Branch = "yt"

	uri, err := orig.EncodeShareURI()
	if err != nil {
		t.Fatalf("EncodeShareURI: %v", err)
	}
	got, err := DecodeShareURI(uri)
	if err != nil {
		t.Fatalf("DecodeShareURI: %v", err)
	}
	if got.Transport != orig.Transport ||
		got.GitServer != orig.GitServer ||
		got.UserAndRepo != orig.UserAndRepo ||
		got.Token != orig.Token ||
		got.PSK != orig.PSK ||
		got.Branch != orig.Branch ||
		got.PollMs != orig.PollMs {
		t.Fatalf("profile mismatch:\ngot:  %+v\nwant: %+v", got, orig)
	}
}
