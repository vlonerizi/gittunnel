package transport

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"gittunnel/internal/gitwire"
)

func initBareRepo(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}
	bare := filepath.Join(t.TempDir(), "repo.git")
	if out, err := exec.Command("git", "init", "--bare", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v (%s)", err, out)
	}
	return bare
}

func runTransportSuite(t *testing.T, tr Transport) {
	t.Helper()
	ctx := context.Background()

	// 1. Empty repo LsRefs should return empty map without error.
	refs, err := tr.LsRefs(ctx, "refs/heads/gt-")
	if err != nil {
		t.Fatalf("initial LsRefs: %v", err)
	}
	if len(refs) != 0 {
		t.Fatalf("expected 0 refs on empty repo, got %v", refs)
	}

	// 2. Push commit 1 (initial) and commit 2 (chained) on lane 0, plus commit 1 on lane 1.
	p1 := []byte("lane0-batch1-hello-world")
	c1, pack1, err := gitwire.BuildBatchCommit([20]byte{}, false, p1, "", "b1", time.Now().Unix(), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.PushCommit(ctx, "refs/heads/gt-s2c-0", [20]byte{}, c1, pack1); err != nil {
		t.Fatalf("PushCommit c1: %v", err)
	}

	p2 := make([]byte, 256*1024)
	_, _ = rand.Read(p2)
	c2, pack2, err := gitwire.BuildBatchCommit(c1, true, p2, "", "b2", time.Now().Unix()+1, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.PushCommit(ctx, "refs/heads/gt-s2c-0", c1, c2, pack2); err != nil {
		t.Fatalf("PushCommit c2: %v", err)
	}

	p3 := []byte("lane1-batch1-parallel")
	c3, pack3, err := gitwire.BuildBatchCommit([20]byte{}, false, p3, "", "b3", time.Now().Unix()+2, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.PushCommit(ctx, "refs/heads/gt-s2c-1", [20]byte{}, c3, pack3); err != nil {
		t.Fatalf("PushCommit c3: %v", err)
	}

	// 3. PollAndFetch with empty known map should fetch all 3 commits across both lanes!
	known := make(map[string][20]byte)
	updated, blobs, err := tr.PollAndFetch(ctx, "refs/heads/gt-s2c-", known)
	if err != nil {
		t.Fatalf("PollAndFetch #1: %v", err)
	}
	if len(updated) != 2 {
		t.Fatalf("expected 2 updated refs, got %d", len(updated))
	}
	if len(blobs) != 3 {
		t.Fatalf("expected 3 blobs, got %d", len(blobs))
	}
	for ref, sha := range updated {
		known[ref] = sha
	}

	// Verify payloads are present
	foundP1, foundP2, foundP3 := false, false, false
	for _, b := range blobs {
		if bytes.Equal(b.Data, p1) {
			foundP1 = true
		}
		if bytes.Equal(b.Data, p2) {
			foundP2 = true
		}
		if bytes.Equal(b.Data, p3) {
			foundP3 = true
		}
	}
	if !foundP1 || !foundP2 || !foundP3 {
		t.Fatalf("missing expected blobs: p1=%v p2=%v p3=%v", foundP1, foundP2, foundP3)
	}

	// 4. Second PollAndFetch with updated known map should return nothing!
	updated2, blobs2, err := tr.PollAndFetch(ctx, "refs/heads/gt-s2c-", known)
	if err != nil {
		t.Fatalf("PollAndFetch #2 (no change): %v", err)
	}
	if len(updated2) != 0 || len(blobs2) != 0 {
		t.Fatalf("expected no changes, got updated=%d blobs=%d", len(updated2), len(blobs2))
	}

	// 5. Incremental push + fetch (should only download the 1 new commit!)
	p4 := []byte("lane0-incremental-batch")
	c4, pack4, err := gitwire.BuildBatchCommit(c2, true, p4, "", "b4", time.Now().Unix()+3, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.PushCommit(ctx, "refs/heads/gt-s2c-0", c2, c4, pack4); err != nil {
		t.Fatalf("PushCommit c4: %v", err)
	}

	updated3, blobs3, err := tr.PollAndFetch(ctx, "refs/heads/gt-s2c-", known)
	if err != nil {
		t.Fatalf("PollAndFetch #3: %v", err)
	}
	if len(updated3) != 1 || len(blobs3) != 1 || !bytes.Equal(blobs3[0].Data, p4) {
		t.Fatalf("incremental fetch mismatch: updated=%d blobs=%d", len(updated3), len(blobs3))
	}
	for ref, sha := range updated3 {
		known[ref] = sha
	}

	// 6. Orphan force-push reset + fetch!
	p5 := []byte("lane0-orphan-reset")
	c5, pack5, err := gitwire.BuildBatchCommit([20]byte{}, false, p5, "", "orphan", time.Now().Unix()+4, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.PushCommit(ctx, "refs/heads/gt-s2c-0", c4, c5, pack5); err != nil {
		t.Fatalf("PushCommit orphan c5: %v", err)
	}
	updated4, blobs4, err := tr.PollAndFetch(ctx, "refs/heads/gt-s2c-", known)
	if err != nil {
		t.Fatalf("PollAndFetch #4 (orphan): %v", err)
	}
	if len(updated4) != 1 || len(blobs4) != 1 || !bytes.Equal(blobs4[0].Data, p5) {
		t.Fatalf("orphan fetch mismatch: updated=%d blobs=%d", len(updated4), len(blobs4))
	}
}

func TestLocalTransport(t *testing.T) {
	bare := initBareRepo(t)
	tr := NewLocalTransport(bare)
	defer tr.Close()
	runTransportSuite(t, tr)
}

func TestSmartHTTPSTransport(t *testing.T) {
	bare := initBareRepo(t)

	// Embedded Git Smart HTTP/2 server using real `git upload-pack --stateless-rpc`
	// and `git receive-pack --stateless-rpc`.
	const wantUser, wantToken = "oauth2", "glpat-secret-token"
	mux := http.NewServeMux()
	mux.HandleFunc("/user/repo.git/info/refs", func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != wantUser || p != wantToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		svc := r.URL.Query().Get("service")
		var sub string
		switch svc {
		case "git-upload-pack":
			sub = "upload-pack"
		case "git-receive-pack":
			sub = "receive-pack"
		default:
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", fmt.Sprintf("application/x-%s-advertisement", svc))
		_, _ = w.Write(gitwire.AppendPktString(nil, fmt.Sprintf("# service=%s\n", svc)))
		_, _ = w.Write([]byte("0000"))
		cmd := exec.Command("git", sub, "--stateless-rpc", "--advertise-refs", bare)
		cmd.Stdout = w
		_ = cmd.Run()
	})
	mux.HandleFunc("/user/repo.git/git-upload-pack", func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != wantUser || p != wantToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		cmd := exec.Command("git", "upload-pack", "--stateless-rpc", bare)
		cmd.Stdin = r.Body
		cmd.Stdout = w
		_ = cmd.Run()
	})
	mux.HandleFunc("/user/repo.git/git-receive-pack", func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != wantUser || p != wantToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/x-git-receive-pack-result")
		cmd := exec.Command("git", "receive-pack", "--stateless-rpc", bare)
		cmd.Stdin = r.Body
		cmd.Stdout = w
		_ = cmd.Run()
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	tr, err := NewHTTPSTransport(HTTPSConfig{
		BaseURL:     srv.URL + "/user/repo.git",
		Username:    wantUser,
		Token:       wantToken,
		InsecureTLS: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()

	runTransportSuite(t, tr)
}

func TestSSHTransport(t *testing.T) {
	bare := initBareRepo(t)

	// Generate client & server Ed25519 keys in memory.
	clientPub, clientPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientSSHPub, err := ssh.NewPublicKey(clientPub)
	if err != nil {
		t.Fatal(err)
	}
	pemBlock, err := ssh.MarshalPrivateKey(clientPriv, "")
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(t.TempDir(), "id_ed25519")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(pemBlock), 0600); err != nil {
		t.Fatal(err)
	}

	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostPriv)
	if err != nil {
		t.Fatal(err)
	}

	srvCfg := &ssh.ServerConfig{
		PublicKeyCallback: func(c ssh.ConnMetadata, pub ssh.PublicKey) (*ssh.Permissions, error) {
			if bytes.Equal(pub.Marshal(), clientSSHPub.Marshal()) {
				return &ssh.Permissions{}, nil
			}
			return nil, fmt.Errorf("unauthorized")
		},
	}
	srvCfg.AddHostKey(hostSigner)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	// Embedded SSH server executing real git-upload-pack / git-receive-pack.
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, chans, reqs, err := ssh.NewServerConn(c, srvCfg)
				if err != nil {
					return
				}
				go func() {
					for req := range reqs {
						if req.WantReply {
							_ = req.Reply(true, nil)
						}
					}
				}()
				for newChan := range chans {
					if newChan.ChannelType() != "session" {
						_ = newChan.Reject(ssh.UnknownChannelType, "unknown")
						continue
					}
					ch, chReqs, err := newChan.Accept()
					if err != nil {
						continue
					}
					go func(channel ssh.Channel, requests <-chan *ssh.Request) {
						defer channel.Close()
						for req := range requests {
							if req.Type != "exec" || len(req.Payload) < 4 {
								if req.WantReply {
									_ = req.Reply(false, nil)
								}
								continue
							}
							cmdLine := string(req.Payload[4:])
							var gitSub string
							switch {
							case strings.HasPrefix(cmdLine, "git-upload-pack "):
								gitSub = "upload-pack"
							case strings.HasPrefix(cmdLine, "git-receive-pack "):
								gitSub = "receive-pack"
							default:
								_ = req.Reply(false, nil)
								return
							}
							_ = req.Reply(true, nil)
							cmd := exec.Command("git", gitSub, bare)
							stdin, _ := cmd.StdinPipe()
							stdout, _ := cmd.StdoutPipe()
							cmd.Stderr = channel.Stderr()
							if err := cmd.Start(); err != nil {
								return
							}
							go func() {
								_, _ = io.Copy(stdin, channel)
								_ = stdin.Close()
							}()
							_, _ = io.Copy(channel, stdout)
							err := cmd.Wait()
							code := uint32(0)
							if err != nil {
								code = 1
							}
							_, _ = channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{code}))
							return
						}
					}(ch, chReqs)
				}
			}(conn)
		}
	}()

	tr, err := NewSSHTransport(SSHConfig{
		Host:            ln.Addr().String(),
		User:            "git",
		Repo:            "user/repo.git",
		KeyFile:         keyPath,
		PoolSize:        2,
		InsecureHostKey: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()

	runTransportSuite(t, tr)
}
