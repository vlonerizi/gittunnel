package transport

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"

	"gittunnel/internal/gitwire"
)

// LocalTransport speaks Git wire protocol directly to a local bare Git repository
// via `git upload-pack` and `git receive-pack`. Used for local testing, benchmarks,
// and offline verification against real Git.
type LocalTransport struct {
	RepoDir string
}

func NewLocalTransport(repoDir string) *LocalTransport {
	return &LocalTransport{RepoDir: repoDir}
}

func (t *LocalTransport) Name() string {
	return fmt.Sprintf("local(%s)", t.RepoDir)
}

func (t *LocalTransport) LsRefs(ctx context.Context, prefix string) (map[string]string, error) {
	cmd := exec.CommandContext(ctx, "git", "upload-pack", t.RepoDir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	ad, err := gitwire.ParseRefAdvertisement(stdout)
	_ = gitwire.WriteFlush(stdin)
	_ = stdin.Close()
	_ = cmd.Wait()
	if err != nil {
		return nil, err
	}
	return filterRefs(ad.Refs, prefix), nil
}

func (t *LocalTransport) PollAndFetch(ctx context.Context, prefix string, known map[string][20]byte) (map[string][20]byte, []gitwire.ExtractedBlob, error) {
	cmd := exec.CommandContext(ctx, "git", "upload-pack", t.RepoDir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}

	br := bufio.NewReaderSize(stdout, 64*1024)
	ad, err := gitwire.ParseRefAdvertisement(br)
	if err != nil {
		_ = stdin.Close()
		_ = cmd.Wait()
		return nil, nil, err
	}

	wants, haves, stopAt, updated := diffRefs(ad.Refs, prefix, known)
	if len(wants) == 0 {
		_ = gitwire.WriteFlush(stdin)
		_ = stdin.Close()
		_ = cmd.Wait()
		return nil, nil, nil
	}

	var req bytes.Buffer
	caps := buildUploadCaps(ad.Caps)
	for i, w := range wants {
		if i == 0 {
			req.Write(gitwire.AppendPktString(nil, fmt.Sprintf("want %s %s\n", gitwire.SHAToHex(w), caps)))
		} else {
			req.Write(gitwire.AppendPktString(nil, fmt.Sprintf("want %s\n", gitwire.SHAToHex(w))))
		}
	}
	req.WriteString("0000")
	for _, h := range haves {
		req.Write(gitwire.AppendPktString(nil, fmt.Sprintf("have %s\n", gitwire.SHAToHex(h))))
	}
	req.Write(gitwire.AppendPktString(nil, "done\n"))

	_, _ = stdin.Write(req.Bytes())
	_ = stdin.Close()

	packData, err := gitwire.ReadUploadPackV1(br)
	_ = cmd.Wait()
	if err != nil {
		return nil, nil, err
	}
	if len(packData) == 0 {
		return updated, nil, nil
	}
	blobs, err := gitwire.ExtractBatchBlobs(packData, wants, stopAt)
	if err != nil {
		return nil, nil, err
	}
	return updated, blobs, nil
}

func (t *LocalTransport) PushCommit(ctx context.Context, ref string, oldSHA, newSHA [20]byte, pack []byte) (*PushResult, error) {
	cmd := exec.CommandContext(ctx, "git", "receive-pack", t.RepoDir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}

	oldHex := gitwire.ZeroSHA
	if !gitwire.IsZeroSHA(oldSHA) {
		oldHex = gitwire.SHAToHex(oldSHA)
	}
	cmdLine := fmt.Sprintf("%s %s %s\x00report-status\n", oldHex, gitwire.SHAToHex(newSHA), ref)
	var wire bytes.Buffer
	wire.Grow(len(cmdLine) + 12 + len(pack))
	wire.Write(gitwire.AppendPktString(nil, cmdLine))
	wire.WriteString("0000")
	wire.Write(pack)

	writeErrCh := make(chan error, 1)
	go func() {
		_, werr := stdin.Write(wire.Bytes())
		_ = stdin.Close()
		writeErrCh <- werr
	}()

	br := bufio.NewReaderSize(stdout, 16*1024)
	ad, adErr := gitwire.ParseRefAdvertisement(br)
	var unpackOK bool
	var refErrs map[string]string
	var repErr error
	if adErr == nil {
		unpackOK, refErrs, repErr = gitwire.ParseReportStatus(br)
	}
	<-writeErrCh
	waitErr := cmd.Wait()

	if adErr != nil {
		return nil, fmt.Errorf("local receive-pack ref-ad: %w (%s)", adErr, strings.TrimSpace(stderr.String()))
	}
	if repErr != nil {
		return nil, fmt.Errorf("local receive-pack status: %w (%s)", repErr, strings.TrimSpace(stderr.String()))
	}
	res := &PushResult{Ref: ref, NewSHA: newSHA, Refs: ad.Refs}
	if reason, bad := refErrs[ref]; bad {
		res.NonFF, res.StaleOld = classifyRefRejection(reason)
		return res, fmt.Errorf("push %s rejected: %s", ref, reason)
	}
	if !unpackOK {
		return res, fmt.Errorf("push %s unpack failed: %v (%v)", ref, refErrs, waitErr)
	}
	return res, nil
}

func (t *LocalTransport) Close() error { return nil }
