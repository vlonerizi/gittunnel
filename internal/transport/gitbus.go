package transport

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	codec "gittunnel/internal/crypto"
	"gittunnel/internal/gitwire"
)

type gitLaneState struct {
	mu          sync.Mutex
	id          uint8
	ref         string
	headSHA     [20]byte
	allowOrphan bool
}

// GitBlobBus adapts any low-level Git Transport (SSH, Smart HTTPS, Local) to BlobBus.
type GitBlobBus struct {
	tr       Transport
	author   string
	rxPrefix string

	lanes []*gitLaneState

	rxMu      sync.Mutex
	knownPeer map[string][20]byte
}

// NewGitBlobBus initializes lane ref baselines via a single LsRefs call so old
// commits from earlier sessions are skipped cleanly.
func NewGitBlobBus(ctx context.Context, tr Transport, branchPrefix string, server bool, txLanes int, allowOrphan bool, author string) (*GitBlobBus, error) {
	if branchPrefix == "" {
		branchPrefix = "gt"
	}
	if txLanes <= 0 {
		txLanes = 1
	}
	if author == "" {
		author = "gittunnel <gittunnel@example.com>"
	}

	txDir, rxDir := "c2s", "s2c"
	if server {
		txDir, rxDir = "s2c", "c2s"
	}
	txPrefix := fmt.Sprintf("refs/heads/%s-%s-", branchPrefix, txDir)
	rxPrefix := fmt.Sprintf("refs/heads/%s-%s-", branchPrefix, rxDir)
	allPrefix := fmt.Sprintf("refs/heads/%s-", branchPrefix)

	initRefs, err := tr.LsRefs(ctx, allPrefix)
	if err != nil {
		return nil, fmt.Errorf("git bus init ls-refs: %w", err)
	}

	lanes := make([]*gitLaneState, txLanes)
	for i := 0; i < txLanes; i++ {
		ref := fmt.Sprintf("%s%d", txPrefix, i)
		var head [20]byte
		if hexSHA, ok := initRefs[ref]; ok {
			if sha, err := gitwire.HexToSHA(hexSHA); err == nil {
				head = sha
			}
		}
		lanes[i] = &gitLaneState{
			id:          uint8(i),
			ref:         ref,
			headSHA:     head,
			allowOrphan: allowOrphan,
		}
	}

	knownPeer := make(map[string][20]byte)
	for ref, hexSHA := range initRefs {
		if len(ref) >= len(rxPrefix) && ref[:len(rxPrefix)] == rxPrefix {
			if sha, err := gitwire.HexToSHA(hexSHA); err == nil {
				knownPeer[ref] = sha
			}
		}
	}

	return &GitBlobBus{
		tr:        tr,
		author:    author,
		rxPrefix:  rxPrefix,
		lanes:     lanes,
		knownPeer: knownPeer,
	}, nil
}

func (b *GitBlobBus) Name() string { return b.tr.Name() }
func (b *GitBlobBus) IsGit() bool  { return true }

// Send packs blob into a minimal 3-object Git packfile and pushes it to laneID's ref.
// Handles non-fast-forward rejection and stale headSHA refresh automatically.
func (b *GitBlobBus) Send(ctx context.Context, laneID uint8, batchSeq uint64, blob []byte, alreadyPacked bool, orphanHint bool) (bool, error) {
	if int(laneID) >= len(b.lanes) {
		return false, fmt.Errorf("git bus: invalid lane %d", laneID)
	}
	lane := b.lanes[laneID]
	lane.mu.Lock()
	defer lane.mu.Unlock()

	doOrphan := orphanHint && lane.allowOrphan
	compressPack := !alreadyPacked && codec.LooksCompressible(blob)

	for syncTry := 0; syncTry < 3; syncTry++ {
		hasParent := !doOrphan && !gitwire.IsZeroSHA(lane.headSHA)
		csha, pack, err := gitwire.BuildBatchCommit(
			lane.headSHA,
			hasParent,
			blob,
			b.author,
			fmt.Sprintf("%d:%d", lane.id, batchSeq),
			time.Now().Unix(),
			compressPack,
		)
		if err != nil {
			return false, err
		}

		res, perr := b.tr.PushCommit(ctx, lane.ref, lane.headSHA, csha, pack)
		if perr == nil {
			lane.headSHA = csha
			return doOrphan, nil
		}

		if res != nil {
			if doOrphan && res.NonFF {
				log.Printf("[gitbus] lane %d: remote forbids force-push, switching to fast-forward only", lane.id)
				lane.allowOrphan = false
				doOrphan = false
				if res.Refs != nil {
					if h, ok := res.Refs[lane.ref]; ok {
						if sha, err := gitwire.HexToSHA(h); err == nil {
							lane.headSHA = sha
						}
					}
				}
				continue
			}
			if res.StaleOld {
				if res.Refs != nil {
					if h, ok := res.Refs[lane.ref]; ok {
						if sha, err := gitwire.HexToSHA(h); err == nil {
							lane.headSHA = sha
						}
					} else {
						lane.headSHA = [20]byte{}
					}
				} else if refs, lerr := b.tr.LsRefs(ctx, lane.ref); lerr == nil {
					if h, ok := refs[lane.ref]; ok {
						if sha, err := gitwire.HexToSHA(h); err == nil {
							lane.headSHA = sha
						}
					} else {
						lane.headSHA = [20]byte{}
					}
				}
				doOrphan = false
				continue
			}
		}

		return false, perr
	}
	return false, fmt.Errorf("git bus: push %s failed after ref sync retries", lane.ref)
}

func (b *GitBlobBus) Poll(ctx context.Context) ([][]byte, error) {
	b.rxMu.Lock()
	snapshot := make(map[string][20]byte, len(b.knownPeer))
	for k, v := range b.knownPeer {
		snapshot[k] = v
	}
	b.rxMu.Unlock()

	updated, extracted, err := b.tr.PollAndFetch(ctx, b.rxPrefix, snapshot)
	if err != nil {
		return nil, err
	}
	if len(updated) == 0 {
		return nil, nil
	}

	b.rxMu.Lock()
	for ref, sha := range updated {
		b.knownPeer[ref] = sha
	}
	b.rxMu.Unlock()

	out := make([][]byte, 0, len(extracted))
	for _, eb := range extracted {
		out = append(out, eb.Data)
	}
	return out, nil
}

func (b *GitBlobBus) Close() error {
	return b.tr.Close()
}
