package ordered

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/rclone/rclone/fs"
	bolt "go.etcd.io/bbolt"
)

var ErrNoCheckpoint = errors.New("no completed ordered checkpoint")

func internalBase(root string) string {
	return strings.TrimSuffix(root, "namespace/root") + ".rclone-ordered"
}
func mutable(root, key string) bool { return key == root || key == header(root) }
func (f *Fs) internal(key string) bool {
	for _, root := range f.roots {
		base := internalBase(root)
		if key == base || strings.HasPrefix(key, base+"/") {
			return true
		}
	}
	return false
}
func versionKey(v volume, r record) string {
	kind := "header"
	if r.Key == v.Root {
		kind = "root"
	}
	return fmt.Sprintf("%s/%s/versions/%s/%020d-%s", internalBase(v.Root), v.Stream, kind, r.Seq, r.Blob)
}
func completionKey(v volume) string {
	return fmt.Sprintf("%s/%s/commits/%020d.json", internalBase(v.Root), v.Stream, v.Active)
}

type HeadReference struct {
	Logical string `json:"logical"`
	Object  string `json:"object"`
	Size    int64  `json:"size"`
	MD5     string `json:"md5"`
}
type Checkpoint struct {
	Version  int           `json:"version"`
	Stream   string        `json:"stream"`
	Sequence uint64        `json:"sequence"`
	Root     HeadReference `json:"root"`
	Header   HeadReference `json:"header"`
}

func checkpoint(v volume) Checkpoint {
	ref := func(r record) HeadReference { return HeadReference{r.Key, versionKey(v, r), r.Size, r.Hash} }
	return Checkpoint{2, v.Stream, v.Active, ref(v.FrozenRoot), ref(v.FrozenHeader)}
}

// A persisted journal owns its stream. A missing journal must never restart a
// writer on an old stream and reuse sequence numbers while requests may be late.
func (f *Fs) initializeStreams() error {
	for _, root := range f.roots {
		v, e := f.state(root)
		if e != nil {
			return e
		}
		if v.Initialized {
			continue
		}
		entries, err := f.remote.List(f.ctx, internalBase(root))
		exists := err == nil && len(entries) > 0
		if err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
			return err
		}
		if err == nil && !exists {
			siblings, listErr := f.remote.List(f.ctx, filepath.ToSlash(filepath.Dir(internalBase(root))))
			if listErr != nil && !errors.Is(listErr, fs.ErrorDirNotFound) {
				return listErr
			}
			for _, sibling := range siblings {
				if sibling.Remote() == internalBase(root) {
					exists = true
				}
			}
		}
		if exists {
			return errors.New("ordered backup already exists: preserve its original journal, or export and restore into a fresh backend directory")
		}

		if e = f.db.Update(func(tx *bolt.Tx) error {
			v, _, e := get[volume](tx.Bucket(volumes), []byte(root))
			if e != nil {
				return e
			}
			v.Initialized = true
			return set(tx.Bucket(volumes), []byte(root), v)
		}); e != nil {
			return e
		}
	}
	return nil
}

// Existing canonical heads are read only during the first legacy bootstrap.
// Cache their exact bytes durably so header-only edits can checkpoint a root too.
func (f *Fs) cacheHead(root, key string) error {
	for attempts := 0; attempts < 16; attempts++ {
		obj, e := f.NewObject(f.ctx, key)
		if e != nil {
			return e
		}
		old := obj.(*object).r
		if old.Blob != "" {
			return nil
		}
		in, e := obj.Open(f.ctx)
		if e != nil {
			return e
		}
		cached, e := f.spool(f.ctx, in, old.Size, old.Time)
		_ = in.Close()
		if e != nil {
			return e
		}
		cached.Key = key
		cached.Volume = root
		cached.Root = key == root
		cached.Seq = old.Seq
		installed := false
		e = f.db.Update(func(tx *bolt.Tx) error {
			current, ok, e := get[record](tx.Bucket(heads), []byte(key))
			if e != nil {
				return e
			}
			if ok && current.Seq == old.Seq && current.Blob == "" {
				installed = true
				return set(tx.Bucket(heads), []byte(key), cached)
			}
			return nil
		})
		if !installed {
			_ = os.Remove(filepath.Join(f.dir, "blobs", cached.Blob))
		}
		if e != nil {
			return e
		}
		if installed {
			return nil
		}
	}
	return errors.New("mutable heads changed repeatedly during bootstrap")
}

// LatestCheckpoint never trusts a mutable latest pointer or modification time.
// A malformed greatest receipt fails closed: falling back could select a tree
// whose objects were already reclaimed after a newer checkpoint.
func LatestCheckpoint(ctx context.Context, remote fs.Fs, root string) (Checkpoint, error) {
	var none Checkpoint
	if _, e := validateRoots([]string{root}); e != nil {
		return none, e
	}
	streams, e := remote.List(ctx, internalBase(root))
	if errors.Is(e, fs.ErrorDirNotFound) {
		return none, ErrNoCheckpoint
	}
	if e != nil {
		return none, e
	}
	if len(streams) == 0 {
		return none, ErrNoCheckpoint
	}
	if len(streams) != 1 {
		return none, fmt.Errorf("ordered backup must contain exactly one stream; found %d", len(streams))
	}
	stream := strings.TrimPrefix(streams[0].Remote(), internalBase(root)+"/")
	id, e := hex.DecodeString(stream)
	if e != nil || len(id) != 16 || len(stream) != 32 {
		return none, errors.New("invalid ordered stream identity")
	}
	entries, e := remote.List(ctx, internalBase(root)+"/"+stream+"/commits")
	if errors.Is(e, fs.ErrorDirNotFound) {
		return none, ErrNoCheckpoint
	}
	if e != nil {
		return none, e
	}
	var selected fs.Object
	var greatest uint64
	for _, entry := range entries {
		o, ok := entry.(fs.Object)
		if !ok {
			return none, errors.New("unexpected directory in ordered completion receipts")
		}
		name := filepath.Base(o.Remote())
		if strings.HasPrefix(name, ".ordered-upload-") {
			continue
		}
		if len(name) != 25 || !strings.HasSuffix(name, ".json") {
			return none, errors.New("invalid ordered completion name")
		}
		seq, e := strconv.ParseUint(name[:20], 10, 64)
		if e != nil || seq == 0 {
			return none, errors.New("invalid ordered completion sequence")
		}
		if seq == greatest && selected != nil {
			return none, errors.New("duplicate ordered completion sequence")
		}
		if selected == nil || seq > greatest {
			greatest = seq
			selected = o
		}
	}
	if selected == nil {
		return none, ErrNoCheckpoint
	}
	return decodeCheckpoint(ctx, selected, root, stream, greatest)
}

func decodeCheckpoint(ctx context.Context, selected fs.Object, root, stream string, greatest uint64) (Checkpoint, error) {
	var none Checkpoint
	body, e := readBounded(ctx, selected, 32*1024)
	if e != nil {
		return none, e
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	var c Checkpoint
	if e = decoder.Decode(&c); e != nil {
		return none, e
	}
	if e = decoder.Decode(new(any)); e != io.EOF {
		return none, errors.New("trailing completion data")
	}
	if c.Version != 2 || c.Stream != stream || c.Sequence != greatest {
		return none, errors.New("completion identity mismatch")
	}
	for _, ref := range []HeadReference{c.Root, c.Header} {
		kind := "header"
		limit := int64(4 * 1024 * 1024)
		if ref.Logical == root {
			kind = "root"
			limit = 64 * 1024
		} else if ref.Logical != header(root) {
			return none, errors.New("completion logical head mismatch")
		}
		prefix := internalBase(root) + "/" + stream + "/versions/" + kind + "/"
		if !clean(ref.Object) || !strings.HasPrefix(ref.Object, prefix) || strings.Contains(strings.TrimPrefix(ref.Object, prefix), "/") || ref.Size < 0 || ref.Size > limit {
			return none, errors.New("invalid completion head reference")
		}
		digest, e := hex.DecodeString(ref.MD5)
		if e != nil || len(digest) != md5.Size {
			return none, errors.New("invalid completion head checksum")
		}
	}
	if c.Root.Logical != root || c.Header.Logical != header(root) {
		return none, errors.New("completion head roles mismatch")
	}
	return c, nil
}
func readBounded(ctx context.Context, o fs.Object, limit int64) ([]byte, error) {
	if o.Size() < 0 || o.Size() > limit {
		return nil, errors.New("ordered metadata exceeds size limit")
	}
	in, e := o.Open(ctx)
	if e != nil {
		return nil, e
	}
	defer in.Close()
	data, e := io.ReadAll(io.LimitReader(in, limit+1))
	if e != nil {
		return nil, e
	}
	if int64(len(data)) != o.Size() || int64(len(data)) > limit {
		return nil, errors.New("ordered metadata size mismatch")
	}
	return data, nil
}
func ReadHead(ctx context.Context, remote fs.Fs, ref HeadReference) ([]byte, error) {
	o, e := remote.NewObject(ctx, ref.Object)
	if e != nil {
		return nil, e
	}
	data, e := readBounded(ctx, o, ref.Size)
	if e != nil {
		return nil, e
	}
	sum := md5.Sum(data)
	if int64(len(data)) != ref.Size || hex.EncodeToString(sum[:]) != ref.MD5 {
		return nil, errors.New("ordered head checksum mismatch")
	}
	return data, nil
}

// ExportHeads writes only to a new local directory. Immutable volume data must
// be copied separately while the publisher is stopped; old receipts are not snapshots.
func ExportHeads(ctx context.Context, remote fs.Fs, root, output string) (Checkpoint, error) {
	c, e := LatestCheckpoint(ctx, remote, root)
	if e != nil {
		return c, e
	}
	r, e := ReadHead(ctx, remote, c.Root)
	if e != nil {
		return c, e
	}
	h, e := ReadHead(ctx, remote, c.Header)
	if e != nil {
		return c, e
	}
	latest, e := LatestCheckpoint(ctx, remote, root)
	if e != nil {
		return c, e
	}
	if latest.Sequence != c.Sequence {
		return c, errors.New("checkpoint changed while exporting; stop publication first")
	}
	if e = os.Mkdir(output, 0700); e != nil {
		return c, e
	}
	for _, item := range []struct {
		key  string
		data []byte
	}{{c.Root.Logical, r}, {c.Header.Logical, h}} {
		target := filepath.Join(output, filepath.FromSlash(item.key))
		if e = os.MkdirAll(filepath.Dir(target), 0700); e != nil {
			return c, e
		}
		out, e := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return c, e
		}
		_, e = out.Write(item.data)
		if e == nil {
			e = out.Sync()
		}
		closeErr := out.Close()
		if e != nil {
			return c, e
		}
		if closeErr != nil {
			return c, closeErr
		}
	}
	return c, nil
}
