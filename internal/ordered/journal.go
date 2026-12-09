// Package ordered provides a durable local overlay and ordered remote replication.
package ordered

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
	bolt "go.etcd.io/bbolt"
)

var heads = []byte("heads")
var jobs = []byte("jobs")
var volumes = []byte("volumes")
var dirs = []byte("dirs")
var settings = []byte("settings")
var scans = []byte("scans")
var providerDirs = []byte("provider-directories")
var providerObjects = []byte("provider-objects")
var retentionJobs = []byte("retention-jobs")

type record struct {
	RemoteID                  string
	Seq                       uint64
	Key, Volume, Blob, Hash   string
	Size                      int64
	Time                      time.Time
	Root, Temp, Deleted, Done bool
	Requires                  uint64 // a checkpoint must cover both the accepted head and this key's PUT
}

type volume struct {
	RootSent, HeaderSent     string
	Root                     string
	Stream                   string
	Initialized              bool
	Latest, Committed        uint64
	Active, Barrier          uint64
	Phase                    string
	FrozenRoot, FrozenHeader record
	FrozenAt                 time.Time
	RetentionNext            time.Time
	RetentionChecked         time.Time
	RetentionError           string
	RetentionRetryAt         time.Time
	RetentionFailures        uint32
}

type identity struct {
	Version int
	Remote  string
	Roots   []string
}

func seqKey(n uint64) []byte { p := make([]byte, 8); binary.BigEndian.PutUint64(p, n); return p }
func get[T any](b *bolt.Bucket, key []byte) (v T, ok bool, err error) {
	p := b.Get(key)
	if p == nil {
		return v, false, nil
	}
	err = json.Unmarshal(p, &v)
	return v, true, err
}
func set[T any](b *bolt.Bucket, key []byte, v T) error {
	p, e := json.Marshal(v)
	if e != nil {
		return e
	}
	return b.Put(key, p)
}

func clean(s string) bool {
	if s == "" || strings.HasPrefix(s, "/") || strings.HasSuffix(s, "/") || strings.Contains(s, "\x00") {
		return false
	}
	for _, p := range strings.Split(s, "/") {
		if p == "" || p == "." || p == ".." {
			return false
		}
	}
	return true
}
func (f *Fs) domain(key string) (string, bool) {
	for _, root := range f.roots {
		if strings.HasPrefix(key, strings.TrimSuffix(root, "namespace/root")) {
			return root, true
		}
	}
	return "", false
}
func temporary(key string) bool {
	p := strings.LastIndexByte(key, '/')
	return strings.HasPrefix(key[p+1:], ".rclone_temp_")
}
func header(root string) string { return strings.TrimSuffix(root, "namespace/root") + "header" }

func openJournal(remote fs.Fs, dir string, roots []string) (*bolt.DB, error) {
	if entries, e := os.ReadDir(dir); e == nil && len(entries) > 0 {
		if _, e = os.Stat(filepath.Join(dir, "queue.db")); errors.Is(e, os.ErrNotExist) {
			return nil, errors.New("ordered queue must use a new empty directory, not an existing VFS cache")
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "blobs"), 0700); err != nil {
		return nil, err
	}
	info, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("ordered queue directory must be private (0700)")
	}
	db, err := bolt.Open(filepath.Join(dir, "queue.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(remote.Name() + "\x00" + remote.Root()))
	want := identity{2, hex.EncodeToString(digest[:]), roots}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, n := range [][]byte{heads, jobs, volumes, dirs, settings, scans, providerDirs, providerObjects, retentionJobs} {
			if _, e := tx.CreateBucketIfNotExists(n); e != nil {
				return e
			}
		}
		old, ok, e := get[identity](tx.Bucket(settings), []byte("identity"))
		if e != nil {
			return e
		}
		if ok {
			a, _ := json.Marshal(old)
			b, _ := json.Marshal(want)
			if string(a) != string(b) {
				return errors.New("queue belongs to another remote, root set or schema")
			}
		} else if e = set(tx.Bucket(settings), []byte("identity"), want); e != nil {
			return e
		}
		for _, root := range roots {
			v, ok, e := get[volume](tx.Bucket(volumes), []byte(root))
			if e != nil {
				return e
			}
			if !ok {
				v.Root = root
			}
			if v.Stream == "" {
				id := make([]byte, 16)
				if _, e = rand.Read(id); e != nil {
					return e
				}
				v.Stream = hex.EncodeToString(id)
			}

			if e = set(tx.Bucket(volumes), []byte(root), v); e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	for _, p := range []string{dir, filepath.Dir(dir)} {
		d, e := os.Open(p)
		if e != nil {
			_ = db.Close()
			return nil, e
		}
		e = d.Sync()
		_ = d.Close()
		if e != nil {
			_ = db.Close()
			return nil, e
		}
	}
	return db, nil
}

// cleanBlobs runs before accepting requests. Temporary S3 PUTs never published
// by a successful conditional rename and files without a DB reference are orphans.
func (f *Fs) cleanBlobs() error {
	live := map[string]bool{}
	err := f.db.Update(func(tx *bolt.Tx) error {
		c := tx.Bucket(heads).Cursor()
		for k, p := c.First(); k != nil; k, p = c.Next() {
			var r record
			if e := json.Unmarshal(p, &r); e != nil {
				return e
			}
			if r.Temp {
				if e := c.Delete(); e != nil {
					return e
				}
			} else if r.Blob != "" {
				live[r.Blob] = true
			}
		}
		if err := tx.Bucket(volumes).ForEach(func(_, p []byte) error {
			var v volume
			if e := json.Unmarshal(p, &v); e != nil {
				return e
			}
			if v.Active != 0 {
				for _, r := range []record{v.FrozenRoot, v.FrozenHeader} {
					if r.Blob != "" {
						live[r.Blob] = true
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		return tx.Bucket(jobs).ForEach(func(_, p []byte) error {
			var r record
			if e := json.Unmarshal(p, &r); e != nil {
				return e
			}
			if r.Blob != "" {
				live[r.Blob] = true
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	files, err := os.ReadDir(filepath.Join(f.dir, "blobs"))
	if err != nil {
		return err
	}
	for _, p := range files {
		if !live[p.Name()] {
			if err := os.Remove(filepath.Join(f.dir, "blobs", p.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

type contextReader struct {
	context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if e := r.Err(); e != nil {
		return 0, e
	}
	return r.Reader.Read(p)
}

func (f *Fs) spool(ctx context.Context, in io.Reader, size int64, mod time.Time) (record, error) {
	var r record
	id := make([]byte, 16)
	if _, e := rand.Read(id); e != nil {
		return r, e
	}
	r.Blob = hex.EncodeToString(id)
	r.Time = mod
	p := filepath.Join(f.dir, "blobs", r.Blob)
	out, e := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return r, e
	}
	ok := false
	defer func() {
		_ = out.Close()
		if !ok {
			_ = os.Remove(p)
		}
	}()
	h := md5.New()
	r.Size, e = io.Copy(io.MultiWriter(out, h), contextReader{ctx, in})
	if e != nil {
		return r, e
	}
	if size >= 0 && r.Size != size {
		return r, io.ErrUnexpectedEOF
	}
	r.Hash = hex.EncodeToString(h.Sum(nil))
	if e = out.Sync(); e != nil {
		return r, e
	}
	if e = out.Close(); e != nil {
		return r, e
	}
	d, e := os.Open(filepath.Dir(p))
	if e != nil {
		return r, e
	}
	e = d.Sync()
	_ = d.Close()
	if e != nil {
		return r, e
	}
	ok = true
	return r, nil
}

func validateRoots(roots []string) ([]string, error) {
	roots = append([]string(nil), roots...)
	sort.Strings(roots)
	if len(roots) == 0 {
		return nil, errors.New("ordered mode requires at least one --ordered-root")
	}
	for i, r := range roots {
		if !clean(r) || !strings.HasSuffix(r, "/namespace/root") {
			return nil, fmt.Errorf("invalid ordered root %q: expected bucket/prefix/namespace/root", r)
		}
		for _, p := range roots[:i] {
			if strings.HasPrefix(r, strings.TrimSuffix(p, "namespace/root")) {
				return nil, errors.New("ordered volume prefixes overlap")
			}
		}
	}
	return roots, nil
}
