package transport

import (
	"context"
	"strings"

	"gittunnel/internal/gitwire"
)

// PushResult describes the outcome of a single ref push.
type PushResult struct {
	Ref      string
	NewSHA   [20]byte
	NonFF    bool              // server rejected non-fast-forward update (disable orphan reset)
	StaleOld bool              // our cached oldSHA did not match the server's current ref SHA
	Refs     map[string]string // optional latest ref map learned from the server
}

// Transport abstracts low-latency Git wire communication (Persistent SSH, Smart HTTP/2, or local Git).
type Transport interface {
	Name() string
	// LsRefs returns all remote refs matching prefix (empty prefix = all refs).
	LsRefs(ctx context.Context, prefix string) (map[string]string, error)
	// PushCommit pushes a packfile updating ref from oldSHA to newSHA.
	PushCommit(ctx context.Context, ref string, oldSHA, newSHA [20]byte, pack []byte) (*PushResult, error)
	// PollAndFetch checks refs matching prefix against known (ref -> sha).
	// If any ref changed, it fetches all new commits in one round-trip and returns
	// the updated ref tips along with extracted batch blobs in chronological order.
	PollAndFetch(ctx context.Context, prefix string, known map[string][20]byte) (updated map[string][20]byte, blobs []gitwire.ExtractedBlob, err error)
	Close() error
}

// classifyRefRejection inspects a git-receive-pack `ng <ref> <reason>` string.
func classifyRefRejection(reason string) (nonFF bool, staleOld bool) {
	low := strings.ToLower(reason)
	if strings.Contains(low, "non-fast-forward") || strings.Contains(low, "force") || strings.Contains(low, "protected") {
		nonFF = true
	}
	if strings.Contains(low, "lock") || strings.Contains(low, "cannot lock") ||
		strings.Contains(low, "reference") || strings.Contains(low, "stale") ||
		strings.Contains(low, "fetch first") || strings.Contains(low, "old") ||
		strings.Contains(low, "mismatch") || strings.Contains(low, "failed to update") {
		staleOld = true
	}
	// If non-fast-forward happened on a normal parent push, it can ALSO mean stale oldSHA.
	if nonFF {
		staleOld = true
	}
	return nonFF, staleOld
}

// filterRefs returns only refs starting with prefix.
func filterRefs(refs map[string]string, prefix string) map[string]string {
	if prefix == "" {
		return refs
	}
	out := make(map[string]string)
	for k, v := range refs {
		if strings.HasPrefix(k, prefix) {
			out[k] = v
		}
	}
	return out
}

// diffRefs compares remote refs (matching prefix) against knownSHAs and computes
// want tips, have SHAs, stopAt set, and the updated ref map.
func diffRefs(remote map[string]string, prefix string, known map[string][20]byte) (
	wants [][20]byte,
	haves [][20]byte,
	stopAt map[[20]byte]bool,
	updated map[string][20]byte,
) {
	updated = make(map[string][20]byte)
	stopAt = make(map[[20]byte]bool)
	haveSeen := make(map[[20]byte]bool)
	wantSeen := make(map[[20]byte]bool)

	for ref, shaHex := range remote {
		if prefix != "" && !strings.HasPrefix(ref, prefix) {
			continue
		}
		tip, err := gitwire.HexToSHA(shaHex)
		if err != nil || gitwire.IsZeroSHA(tip) {
			continue
		}
		prev, ok := known[ref]
		if ok && prev == tip {
			continue
		}
		updated[ref] = tip
		if !wantSeen[tip] {
			wantSeen[tip] = true
			wants = append(wants, tip)
		}
		if ok && !gitwire.IsZeroSHA(prev) {
			stopAt[prev] = true
			if !haveSeen[prev] {
				haveSeen[prev] = true
				haves = append(haves, prev)
			}
		}
	}
	// Also pass all other known tips as haves so git-upload-pack doesn't re-send shared objects.
	for _, prev := range known {
		if !gitwire.IsZeroSHA(prev) && !haveSeen[prev] {
			haveSeen[prev] = true
			haves = append(haves, prev)
			stopAt[prev] = true
		}
	}
	return wants, haves, stopAt, updated
}
