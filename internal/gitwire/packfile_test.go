package gitwire

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestBuildAndDecodePackRoundTrip(t *testing.T) {
	sizes := []int{0, 1, 17, 4096, 65536, 512 * 1024}
	for _, compress := range []bool{false, true} {
		for _, sz := range sizes {
			payload := make([]byte, sz)
			if sz > 0 {
				if compress {
					for i := range payload {
						payload[i] = byte('A' + (i % 13))
					}
				} else {
					_, _ = rand.Read(payload)
				}
			}
			csha, pack, err := BuildBatchCommit([20]byte{}, false, payload, "", "test", 1700000000, compress)
			if err != nil {
				t.Fatalf("BuildBatchCommit(compress=%v, sz=%d): %v", compress, sz, err)
			}
			blobs, err := ExtractBatchBlobs(pack, [][20]byte{csha}, nil)
			if err != nil {
				t.Fatalf("ExtractBatchBlobs(compress=%v, sz=%d): %v", compress, sz, err)
			}
			if len(blobs) != 1 {
				t.Fatalf("expected 1 blob, got %d", len(blobs))
			}
			if !bytes.Equal(blobs[0].Data, payload) {
				t.Fatalf("payload mismatch for compress=%v sz=%d", compress, sz)
			}
		}
	}
}

func TestRealGitReceiveAndUploadPackWithDeltas(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not installed")
	}

	tmp := t.TempDir()
	bare := filepath.Join(tmp, "repo.git")
	if out, err := exec.Command("git", "init", "--bare", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v (%s)", err, out)
	}

	push := func(oldSHA, newSHA [20]byte, ref string, pack []byte) {
		t.Helper()
		cmd := exec.Command("git", "receive-pack", bare)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}

		// Read ref advertisement
		if _, err := ParseRefAdvertisement(stdout); err != nil {
			t.Fatalf("receive-pack ref ad: %v", err)
		}

		var req bytes.Buffer
		oldHex := ZeroSHA
		if !IsZeroSHA(oldSHA) {
			oldHex = SHAToHex(oldSHA)
		}
		req.Write(AppendPktString(nil, fmt.Sprintf("%s %s %s\x00report-status\n", oldHex, SHAToHex(newSHA), ref)))
		req.WriteString("0000")
		req.Write(pack)
		if _, err := stdin.Write(req.Bytes()); err != nil {
			t.Fatal(err)
		}
		stdin.Close()

		unpackOK, refErrs, err := ParseReportStatus(stdout)
		if err != nil {
			t.Fatalf("ParseReportStatus: %v", err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatalf("git receive-pack wait: %v", err)
		}
		if !unpackOK || len(refErrs) > 0 {
			t.Fatalf("push failed: unpackOK=%v refErrs=%v", unpackOK, refErrs)
		}
	}

	// Push 5 similar commits so git gc creates OFS_DELTA/REF_DELTA objects!
	baseData := bytes.Repeat([]byte("hello-gittunnel-delta-test-"), 2000)
	var parent [20]byte
	var commits [][20]byte
	var payloads [][]byte
	ref := "refs/heads/gt-s2c-0"

	for i := 0; i < 5; i++ {
		p := append([]byte(nil), baseData...)
		p = append(p, []byte(fmt.Sprintf("-seq-%d", i))...)
		csha, pack, err := BuildBatchCommit(parent, !IsZeroSHA(parent), p, "", fmt.Sprintf("c%d", i), time.Now().Unix()+int64(i), i%2 == 0)
		if err != nil {
			t.Fatal(err)
		}
		push(parent, csha, ref, pack)
		parent = csha
		commits = append(commits, csha)
		payloads = append(payloads, p)
	}

	// Verify git fsck --full accepts every single object we constructed!
	if out, err := exec.Command("git", "--git-dir="+bare, "fsck", "--full").CombinedOutput(); err != nil {
		t.Fatalf("git fsck failed: %v (%s)", err, out)
	}

	// Trigger aggressive delta repacking on the bare repo so upload-pack sends deltas!
	if out, err := exec.Command("git", "--git-dir="+bare, "gc", "--aggressive", "--prune=now").CombinedOutput(); err != nil {
		t.Fatalf("git gc failed: %v (%s)", err, out)
	}

	// Fetch commits[1..4] using real git upload-pack with `have commits[0]` (protocol v2)!
	cmd := exec.Command("git", "upload-pack", bare)
	cmd.Env = append(os.Environ(), "GIT_PROTOCOL=version=2")
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(stdout)
	ad, err := ParseRefAdvertisement(br)
	if err != nil {
		t.Fatalf("upload-pack caps: %v", err)
	}
	if ad.Version != 2 {
		t.Fatalf("expected protocol v2, got %d", ad.Version)
	}

	var fetchReq bytes.Buffer
	fetchReq.Write(AppendPktString(nil, "command=fetch\n"))
	fetchReq.WriteString("0001")
	fetchReq.Write(AppendPktString(nil, "ofs-delta\n"))
	fetchReq.Write(AppendPktString(nil, "want "+SHAToHex(commits[4])+"\n"))
	fetchReq.Write(AppendPktString(nil, "have "+SHAToHex(commits[0])+"\n"))
	fetchReq.Write(AppendPktString(nil, "done\n"))
	fetchReq.WriteString("0000")
	_, _ = stdin.Write(fetchReq.Bytes())
	stdin.Close()

	packData, err := ReadUploadPackV2(br)
	if err != nil {
		t.Fatalf("ReadUploadPackV2: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("upload-pack wait: %v", err)
	}

	stop := map[[20]byte]bool{commits[0]: true}
	blobs, err := ExtractBatchBlobs(packData, [][20]byte{commits[4]}, stop)
	if err != nil {
		t.Fatalf("ExtractBatchBlobs: %v", err)
	}
	if len(blobs) != 4 {
		t.Fatalf("expected 4 blobs (commits 1..4), got %d", len(blobs))
	}
	for i := 0; i < 4; i++ {
		if !bytes.Equal(blobs[i].Data, payloads[i+1]) {
			t.Fatalf("blob %d payload mismatch", i)
		}
	}

	// Test orphan force-push reset!
	orphanPayload := make([]byte, 128*1024)
	_, _ = rand.Read(orphanPayload)
	orphanSHA, orphanPack, err := BuildBatchCommit([20]byte{}, false, orphanPayload, "", "orphan", time.Now().Unix()+100, false)
	if err != nil {
		t.Fatal(err)
	}
	push(commits[4], orphanSHA, ref, orphanPack)

	if out, err := exec.Command("git", "--git-dir="+bare, "fsck", "--full").CombinedOutput(); err != nil {
		t.Fatalf("git fsck after orphan failed: %v (%s)", err, out)
	}
}
