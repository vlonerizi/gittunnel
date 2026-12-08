package gitwire

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
)

// Git packfile object type constants.
const (
	ObjCommit   byte = 1
	ObjTree     byte = 2
	ObjBlob     byte = 3
	ObjTag      byte = 4
	ObjOfsDelta byte = 6
	ObjRefDelta byte = 7
)

const blobEntryName = "b"

// Object represents a decoded Git object.
type Object struct {
	Type byte
	SHA  [20]byte
	Data []byte
}

func objTypeName(t byte) (string, error) {
	switch t {
	case ObjCommit:
		return "commit", nil
	case ObjTree:
		return "tree", nil
	case ObjBlob:
		return "blob", nil
	case ObjTag:
		return "tag", nil
	default:
		return "", fmt.Errorf("gitwire: unknown object type %d", t)
	}
}

// HashObject computes the Git SHA-1 ID for an object of type objType ("blob", "tree", "commit", "tag").
func HashObject(objType string, data []byte) [20]byte {
	h := sha1.New()
	fmt.Fprintf(h, "%s %d\x00", objType, len(data))
	h.Write(data)
	var out [20]byte
	copy(out[:], h.Sum(nil))
	return out
}

var (
	zlibNoCompPool = sync.Pool{
		New: func() any {
			w, _ := zlib.NewWriterLevel(io.Discard, zlib.NoCompression)
			return w
		},
	}
	zlibFastPool = sync.Pool{
		New: func() any {
			w, _ := zlib.NewWriterLevel(io.Discard, zlib.BestSpeed)
			return w
		},
	}
)

func writePackObject(dst *bytes.Buffer, objType byte, data []byte, compress bool) error {
	size := uint64(len(data))
	b := (objType << 4) | byte(size&0x0f)
	size >>= 4
	for size > 0 {
		dst.WriteByte(b | 0x80)
		b = byte(size & 0x7f)
		size >>= 7
	}
	dst.WriteByte(b)

	var zw *zlib.Writer
	if compress {
		zw = zlibFastPool.Get().(*zlib.Writer)
		defer zlibFastPool.Put(zw)
	} else {
		zw = zlibNoCompPool.Get().(*zlib.Writer)
		defer zlibNoCompPool.Put(zw)
	}
	zw.Reset(dst)
	if _, err := zw.Write(data); err != nil {
		return err
	}
	return zw.Close()
}

// BuildBatchCommit builds a minimal 3-object Git Packfile v2 (commit + tree + single blob "b")
// entirely in memory with zero disk I/O.
//
// When compressBlob is false, the blob is stored using zlib.NoCompression (RFC-1950 valid stored
// blocks at memcpy speed), eliminating wasted CPU on already-encrypted TLS/YouTube streams.
func BuildBatchCommit(
	parentSHA [20]byte,
	hasParent bool,
	blobData []byte,
	author string,
	message string,
	unixSec int64,
	compressBlob bool,
) ([20]byte, []byte, error) {
	if author == "" {
		author = "gittunnel <gittunnel@example.com>"
	}
	if message == "" {
		message = "batch"
	}

	blobSHA := HashObject("blob", blobData)

	// Minimal 1-entry Git tree: "100644 b\0<20-byte-sha>"
	treeBuf := make([]byte, 0, 9+len(blobEntryName)+20)
	treeBuf = append(treeBuf, "100644 "...)
	treeBuf = append(treeBuf, blobEntryName...)
	treeBuf = append(treeBuf, 0)
	treeBuf = append(treeBuf, blobSHA[:]...)
	treeSHA := HashObject("tree", treeBuf)

	// Minimal Git commit object
	var commitBuf bytes.Buffer
	commitBuf.Grow(256)
	fmt.Fprintf(&commitBuf, "tree %s\n", SHAToHex(treeSHA))
	if hasParent && !IsZeroSHA(parentSHA) {
		fmt.Fprintf(&commitBuf, "parent %s\n", SHAToHex(parentSHA))
	}
	fmt.Fprintf(&commitBuf, "author %s %d +0000\n", author, unixSec)
	fmt.Fprintf(&commitBuf, "committer %s %d +0000\n\n%s\n", author, unixSec, message)
	commitBytes := commitBuf.Bytes()
	commitSHA := HashObject("commit", commitBytes)

	// Packfile v2: 12-byte header + 3 objects + 20-byte SHA-1 trailer.
	var pack bytes.Buffer
	pack.Grow(len(blobData) + 512)
	pack.WriteString("PACK")
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], 2) // version 2
	binary.BigEndian.PutUint32(hdr[4:8], 3) // 3 objects: commit, tree, blob
	pack.Write(hdr[:])

	if err := writePackObject(&pack, ObjCommit, commitBytes, true); err != nil {
		return [20]byte{}, nil, err
	}
	if err := writePackObject(&pack, ObjTree, treeBuf, true); err != nil {
		return [20]byte{}, nil, err
	}
	if err := writePackObject(&pack, ObjBlob, blobData, compressBlob); err != nil {
		return [20]byte{}, nil, err
	}

	sum := sha1.Sum(pack.Bytes())
	pack.Write(sum[:])

	return commitSHA, pack.Bytes(), nil
}

type pendingRefDelta struct {
	baseSHA [20]byte
	delta   []byte
	offset  int64
}

// DecodePack decodes a complete self-contained Git Packfile v2/v3 into a map keyed by object SHA-1.
// Supports COMMIT, TREE, BLOB, TAG, OFS_DELTA, and REF_DELTA (including chained deltas).
func DecodePack(pack []byte) (map[[20]byte]*Object, error) {
	if len(pack) < 32 {
		return nil, fmt.Errorf("gitwire: pack too short (%d bytes)", len(pack))
	}
	if string(pack[0:4]) != "PACK" {
		return nil, fmt.Errorf("gitwire: bad pack magic %q", string(pack[0:4]))
	}
	ver := binary.BigEndian.Uint32(pack[4:8])
	if ver != 2 && ver != 3 {
		return nil, fmt.Errorf("gitwire: unsupported pack version %d", ver)
	}
	numObjs := binary.BigEndian.Uint32(pack[8:12])

	// Verify trailing 20-byte SHA-1 checksum.
	body := pack[:len(pack)-20]
	wantSum := pack[len(pack)-20:]
	gotSum := sha1.Sum(body)
	if !bytes.Equal(gotSum[:], wantSum) {
		return nil, errors.New("gitwire: packfile SHA-1 checksum mismatch")
	}

	r := bytes.NewReader(body[12:])
	objsBySHA := make(map[[20]byte]*Object, numObjs)
	objsByOff := make(map[int64]*Object, numObjs)
	var refDeltas []pendingRefDelta

	for i := uint32(0); i < numObjs; i++ {
		objOff := 12 + (int64(len(body)-12) - int64(r.Len()))

		b, err := r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("gitwire: object %d header: %w", i, err)
		}
		objType := (b >> 4) & 0x07
		expectedSize := uint64(b & 0x0f)
		shift := uint(4)
		for b&0x80 != 0 {
			b, err = r.ReadByte()
			if err != nil {
				return nil, fmt.Errorf("gitwire: object %d size: %w", i, err)
			}
			expectedSize |= uint64(b&0x7f) << shift
			shift += 7
		}

		var ofsBase int64
		var refBase [20]byte
		switch objType {
		case ObjOfsDelta:
			b, err = r.ReadByte()
			if err != nil {
				return nil, fmt.Errorf("gitwire: ofs-delta offset: %w", err)
			}
			rel := int64(b & 0x7f)
			for b&0x80 != 0 {
				b, err = r.ReadByte()
				if err != nil {
					return nil, fmt.Errorf("gitwire: ofs-delta offset cont: %w", err)
				}
				rel = ((rel + 1) << 7) | int64(b&0x7f)
			}
			ofsBase = objOff - rel
		case ObjRefDelta:
			if _, err := io.ReadFull(r, refBase[:]); err != nil {
				return nil, fmt.Errorf("gitwire: ref-delta base sha: %w", err)
			}
		}

		zr, err := zlib.NewReader(r)
		if err != nil {
			return nil, fmt.Errorf("gitwire: object %d zlib init: %w", i, err)
		}
		raw, err := io.ReadAll(zr)
		closeErr := zr.Close()
		if err != nil {
			return nil, fmt.Errorf("gitwire: object %d inflate: %w", i, err)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("gitwire: object %d zlib close: %w", i, closeErr)
		}
		if uint64(len(raw)) != expectedSize {
			return nil, fmt.Errorf("gitwire: object %d size mismatch got %d want %d", i, len(raw), expectedSize)
		}

		switch objType {
		case ObjCommit, ObjTree, ObjBlob, ObjTag:
			tname, _ := objTypeName(objType)
			sha := HashObject(tname, raw)
			o := &Object{Type: objType, SHA: sha, Data: raw}
			objsBySHA[sha] = o
			objsByOff[objOff] = o
		case ObjOfsDelta:
			base, ok := objsByOff[ofsBase]
			if !ok {
				return nil, fmt.Errorf("gitwire: missing ofs-delta base at offset %d", ofsBase)
			}
			patched, err := applyDelta(base.Data, raw)
			if err != nil {
				return nil, fmt.Errorf("gitwire: apply ofs-delta: %w", err)
			}
			tname, err := objTypeName(base.Type)
			if err != nil {
				return nil, err
			}
			sha := HashObject(tname, patched)
			o := &Object{Type: base.Type, SHA: sha, Data: patched}
			objsBySHA[sha] = o
			objsByOff[objOff] = o
		case ObjRefDelta:
			if base, ok := objsBySHA[refBase]; ok {
				patched, err := applyDelta(base.Data, raw)
				if err != nil {
					return nil, fmt.Errorf("gitwire: apply ref-delta: %w", err)
				}
				tname, err := objTypeName(base.Type)
				if err != nil {
					return nil, err
				}
				sha := HashObject(tname, patched)
				o := &Object{Type: base.Type, SHA: sha, Data: patched}
				objsBySHA[sha] = o
				objsByOff[objOff] = o
			} else {
				refDeltas = append(refDeltas, pendingRefDelta{baseSHA: refBase, delta: raw, offset: objOff})
			}
		default:
			return nil, fmt.Errorf("gitwire: unsupported pack object type %d", objType)
		}
	}

	// Resolve any out-of-order / chained REF_DELTA objects.
	for len(refDeltas) > 0 {
		progressed := false
		remaining := refDeltas[:0]
		for _, d := range refDeltas {
			base, ok := objsBySHA[d.baseSHA]
			if !ok {
				remaining = append(remaining, d)
				continue
			}
			patched, err := applyDelta(base.Data, d.delta)
			if err != nil {
				return nil, fmt.Errorf("gitwire: apply deferred ref-delta: %w", err)
			}
			tname, err := objTypeName(base.Type)
			if err != nil {
				return nil, err
			}
			sha := HashObject(tname, patched)
			o := &Object{Type: base.Type, SHA: sha, Data: patched}
			objsBySHA[sha] = o
			objsByOff[d.offset] = o
			progressed = true
		}
		refDeltas = remaining
		if !progressed {
			return nil, fmt.Errorf("gitwire: %d unresolved ref-delta objects (thin pack?)", len(refDeltas))
		}
	}

	return objsBySHA, nil
}

func readDeltaSize(delta []byte, pos *int) (uint64, error) {
	var val uint64
	var shift uint
	for {
		if *pos >= len(delta) {
			return 0, io.ErrUnexpectedEOF
		}
		b := delta[*pos]
		*pos++
		val |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			return val, nil
		}
		shift += 7
	}
}

func applyDelta(base, delta []byte) ([]byte, error) {
	pos := 0
	srcSize, err := readDeltaSize(delta, &pos)
	if err != nil {
		return nil, err
	}
	if uint64(len(base)) != srcSize {
		return nil, fmt.Errorf("delta base size mismatch: got %d want %d", len(base), srcSize)
	}
	dstSize, err := readDeltaSize(delta, &pos)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, dstSize)

	for pos < len(delta) {
		cmd := delta[pos]
		pos++
		if cmd&0x80 != 0 {
			var cpOff, cpSize uint32
			if cmd&0x01 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpOff |= uint32(delta[pos])
				pos++
			}
			if cmd&0x02 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpOff |= uint32(delta[pos]) << 8
				pos++
			}
			if cmd&0x04 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpOff |= uint32(delta[pos]) << 16
				pos++
			}
			if cmd&0x08 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpOff |= uint32(delta[pos]) << 24
				pos++
			}
			if cmd&0x10 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpSize |= uint32(delta[pos])
				pos++
			}
			if cmd&0x20 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpSize |= uint32(delta[pos]) << 8
				pos++
			}
			if cmd&0x40 != 0 {
				if pos >= len(delta) {
					return nil, io.ErrUnexpectedEOF
				}
				cpSize |= uint32(delta[pos]) << 16
				pos++
			}
			if cpSize == 0 {
				cpSize = 0x10000
			}
			end := uint64(cpOff) + uint64(cpSize)
			if end > uint64(len(base)) {
				return nil, fmt.Errorf("delta copy out of range: %d..%d > %d", cpOff, end, len(base))
			}
			out = append(out, base[cpOff:end]...)
		} else if cmd > 0 {
			n := int(cmd)
			if pos+n > len(delta) {
				return nil, io.ErrUnexpectedEOF
			}
			out = append(out, delta[pos:pos+n]...)
			pos += n
		} else {
			return nil, errors.New("delta reserved opcode 0")
		}
	}
	if uint64(len(out)) != dstSize {
		return nil, fmt.Errorf("delta result size mismatch: got %d want %d", len(out), dstSize)
	}
	return out, nil
}

// ParseCommit extracts the tree SHA and parent SHAs from a raw Git commit object.
func ParseCommit(data []byte) ([20]byte, [][20]byte, error) {
	var tree [20]byte
	var parents [][20]byte
	hasTree := false

	headerEnd := bytes.Index(data, []byte("\n\n"))
	hdr := data
	if headerEnd >= 0 {
		hdr = data[:headerEnd]
	}
	for _, line := range strings.Split(string(hdr), "\n") {
		if strings.HasPrefix(line, "tree ") {
			sha, err := HexToSHA(strings.TrimSpace(line[5:]))
			if err != nil {
				return tree, nil, err
			}
			tree = sha
			hasTree = true
		} else if strings.HasPrefix(line, "parent ") {
			sha, err := HexToSHA(strings.TrimSpace(line[7:]))
			if err != nil {
				return tree, nil, err
			}
			parents = append(parents, sha)
		}
	}
	if !hasTree {
		return tree, nil, errors.New("gitwire: commit missing tree header")
	}
	return tree, parents, nil
}

// ExtractTreeBlob finds a named blob entry (or first entry if targetName is "") in a Git tree object.
func ExtractTreeBlob(treeData []byte, targetName string) ([20]byte, bool) {
	var first [20]byte
	haveFirst := false
	pos := 0
	for pos < len(treeData) {
		sp := bytes.IndexByte(treeData[pos:], ' ')
		if sp < 0 {
			break
		}
		// Validate octal mode loosely
		if _, err := strconv.ParseUint(string(treeData[pos:pos+sp]), 8, 32); err != nil {
			break
		}
		pos += sp + 1
		nul := bytes.IndexByte(treeData[pos:], 0)
		if nul < 0 || pos+nul+1+20 > len(treeData) {
			break
		}
		name := string(treeData[pos : pos+nul])
		pos += nul + 1
		var sha [20]byte
		copy(sha[:], treeData[pos:pos+20])
		pos += 20

		if !haveFirst {
			first = sha
			haveFirst = true
		}
		if name == targetName {
			return sha, true
		}
	}
	if targetName == "" && haveFirst {
		return first, true
	}
	return [20]byte{}, false
}

// ExtractedBlob pairs a commit SHA with the batch blob data stored in its tree.
type ExtractedBlob struct {
	CommitSHA [20]byte
	Data      []byte
}

// ExtractBatchBlobs decodes packData and walks parent chains from each tip in tips
// down to (and excluding) any SHA in stopAt, returning blobs in chronological (oldest-first) order.
func ExtractBatchBlobs(packData []byte, tips [][20]byte, stopAt map[[20]byte]bool) ([]ExtractedBlob, error) {
	objs, err := DecodePack(packData)
	if err != nil {
		return nil, err
	}

	seen := make(map[[20]byte]bool)
	var out []ExtractedBlob

	for _, tip := range tips {
		var chain [][20]byte
		cur := tip
		for !IsZeroSHA(cur) {
			if stopAt[cur] || seen[cur] {
				break
			}
			obj, ok := objs[cur]
			if !ok || obj.Type != ObjCommit {
				break
			}
			seen[cur] = true
			chain = append(chain, cur)
			_, parents, err := ParseCommit(obj.Data)
			if err != nil || len(parents) == 0 {
				break
			}
			cur = parents[0]
		}

		// Reverse chain to chronological order (oldest commit first).
		for i := len(chain) - 1; i >= 0; i-- {
			csha := chain[i]
			cobj := objs[csha]
			treeSHA, _, err := ParseCommit(cobj.Data)
			if err != nil {
				continue
			}
			tobj, ok := objs[treeSHA]
			if !ok || tobj.Type != ObjTree {
				continue
			}
			blobSHA, ok := ExtractTreeBlob(tobj.Data, blobEntryName)
			if !ok {
				blobSHA, ok = ExtractTreeBlob(tobj.Data, "")
			}
			if !ok {
				continue
			}
			bobj, ok := objs[blobSHA]
			if !ok || bobj.Type != ObjBlob {
				continue
			}
			out = append(out, ExtractedBlob{CommitSHA: csha, Data: bobj.Data})
		}
	}

	return out, nil
}
