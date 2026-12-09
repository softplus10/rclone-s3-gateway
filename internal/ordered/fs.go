package ordered

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	bolt "go.etcd.io/bbolt"
)

type Fs struct {
	remote    fs.Fs
	dir       string
	roots     []string
	db        *bolt.DB
	features  *fs.Features
	delay     time.Duration
	ctx       context.Context
	cancel    context.CancelFunc
	wake      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	lookupMu  sync.Mutex
	lookups   map[string]*sync.Mutex
}

func Open(ctx context.Context, remote fs.Fs, dir string, roots []string, delay time.Duration) (*Fs, error) {
	if check, ok := remote.(interface{ ValidateOrderedWriteback() error }); ok {
		if e := check.ValidateOrderedWriteback(); e != nil {
			return nil, e
		}
	}
	roots, e := validateRoots(roots)
	if e != nil {
		return nil, e
	}
	if delay < 0 {
		return nil, errors.New("negative ordered writeback interval")
	}
	if !remote.Hashes().Contains(hash.MD5) {
		return nil, errors.New("ordered mode requires backend MD5 verification")
	}
	dir, e = filepath.Abs(dir)
	if e != nil {
		return nil, e
	}
	db, e := openJournal(remote, dir, roots)
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(ctx)
	f := &Fs{remote: remote, dir: dir, roots: roots, db: db, delay: delay, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), lookups: map[string]*sync.Mutex{}}
	f.features = (&fs.Features{CanHaveEmptyDirectories: true, PartialUploads: true, Overlay: true, NoMultiThreading: true}).Fill(ctx, f)
	if e = f.initializeStreams(); e == nil {
		e = f.cleanBlobs()
	}
	if e != nil {
		cancel()
		_ = db.Close()
		return nil, e
	}
	register(f)
	for _, root := range roots {
		f.wg.Add(1)
		go f.run(root)
	}
	return f, nil
}
func (f *Fs) Close() error {
	var err error
	f.closeOnce.Do(func() { f.cancel(); f.wg.Wait(); unregister(f); err = f.db.Close() })
	return err
}
func (f *Fs) notify() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}
func (f *Fs) Name() string             { return f.remote.Name() + "-ordered" }
func (f *Fs) Root() string             { return f.remote.Root() }
func (f *Fs) String() string           { return "ordered overlay: " + f.remote.String() }
func (f *Fs) Precision() time.Duration { return time.Nanosecond }
func (f *Fs) Hashes() hash.Set         { return hash.NewHashSet(hash.MD5) }
func (f *Fs) Features() *fs.Features   { return f.features }

func (f *Fs) head(key string) (record, bool, error) {
	var r record
	var ok bool
	e := f.db.View(func(tx *bolt.Tx) error { var e error; r, ok, e = get[record](tx.Bucket(heads), []byte(key)); return e })
	return r, ok, e
}
func (f *Fs) NewObject(ctx context.Context, key string) (fs.Object, error) {
	if !clean(key) || f.internal(key) {
		return nil, fs.ErrorObjectNotFound
	}
	r, ok, e := f.head(key)
	if e != nil {
		return nil, e
	}
	if ok {
		if r.Deleted {
			return nil, fs.ErrorObjectNotFound
		}
		return &object{f, r, nil}, nil
	}
	if temporary(key) {
		return nil, fs.ErrorObjectNotFound
	}
	dir := path.Dir(key)
	if dir == "." {
		dir = ""
	}
	if e = f.baseline(ctx, dir); e != nil {
		return nil, e
	}
	r, ok, e = f.head(key)
	if e != nil {
		return nil, e
	}
	if !ok || r.Deleted {
		return nil, fs.ErrorObjectNotFound
	}
	return &object{f, r, nil}, nil
}

// The single-gateway contract makes remote baseline metadata immutable except
// for operations already recorded by this journal. Persist directory indexes so
// new UUIDs do not cause a Drive lookup for every foreground PUT. No DB/queue
// lock is held during remote I/O; independent directories remain usable.
func (f *Fs) baseline(ctx context.Context, dir string) error {
	f.lookupMu.Lock()
	mu := f.lookups[dir]
	if mu == nil {
		mu = &sync.Mutex{}
		f.lookups[dir] = mu
	}
	f.lookupMu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	loaded := false
	if e := f.db.View(func(tx *bolt.Tx) error { loaded = tx.Bucket(scans).Get([]byte("/"+dir)) != nil; return nil }); e != nil {
		return e
	}
	if loaded {
		return nil
	}
	es, e := f.remote.List(ctx, dir)
	exists := e == nil
	if e != nil && !errors.Is(e, fs.ErrorDirNotFound) {
		return e
	}
	return f.db.Update(func(tx *bolt.Tx) error {
		for _, entry := range es {
			if f.internal(entry.Remote()) {
				continue
			}
			key := []byte(entry.Remote())
			if o, ok := entry.(fs.Object); ok {
				if tx.Bucket(heads).Get(key) == nil {
					if e := set(tx.Bucket(heads), key, record{Key: o.Remote(), Size: o.Size(), Time: o.ModTime(ctx)}); e != nil {
						return e
					}
				}
			} else if tx.Bucket(dirs).Get(key) == nil {
				if e := tx.Bucket(dirs).Put(key, []byte{1}); e != nil {
					return e
				}
			}
		}
		if exists && dir != "" && tx.Bucket(dirs).Get([]byte(dir)) == nil {
			if e := tx.Bucket(dirs).Put([]byte(dir), []byte{1}); e != nil {
				return e
			}
		}
		return tx.Bucket(scans).Put([]byte("/"+dir), []byte{1})
	})
}

func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	key := src.Remote()
	if !clean(key) {
		return nil, errors.New("invalid ordered object path")
	}
	if !temporary(key) {
		return nil, errors.New("ordered S3 publication requires a temporary-object rename")
	}
	r, e := f.spool(ctx, in, src.Size(), src.ModTime(ctx))
	if e != nil {
		return nil, e
	}
	r.Key = key
	r.Temp = true
	if e = f.db.Update(func(tx *bolt.Tx) error { return set(tx.Bucket(heads), []byte(key), r) }); e != nil {
		return nil, e
	}
	return &object{f, r, nil}, nil
}
func (f *Fs) PutStream(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.Put(ctx, in, src, options...)
}

// AtomicReplace bypasses operations.Move's delete-destination-before-move.
// The S3 server holds its existing per-key CAS publication lock around this call.
func (f *Fs) AtomicReplace(ctx context.Context, src fs.Object, key string) (fs.Object, error) {
	return f.Move(ctx, src, key)
}
func (f *Fs) Move(ctx context.Context, src fs.Object, key string) (fs.Object, error) {
	o, ok := src.(*object)
	if !ok || o.f != f || !o.r.Temp || !clean(key) || temporary(key) {
		return nil, fs.ErrorCantMove
	}
	root, ok := f.domain(key)
	if !ok || f.internal(key) {
		return nil, errors.New("object is outside configured ordered volumes")
	}
	r := o.r
	r.Key = key
	r.Temp = false
	r.Root = key == root
	r.Volume = root
	if r.Root && r.Size > 64*1024 {
		return nil, errors.New("ordered root exceeds 64 KiB")
	}
	if key == header(root) && r.Size > 4*1024*1024 {
		return nil, errors.New("ordered header exceeds 4 MiB")
	}
	// Network lookup is outside the journal transaction. Non-head objects are
	// immutable; root and header use the S3 server's per-key CAS lock.
	if !mutable(root, key) {
		old, e := f.NewObject(ctx, key)
		if e == nil {
			h, e := old.Hash(ctx, hash.MD5)
			if e != nil {
				return nil, e
			}
			if h != r.Hash || old.Size() != r.Size {
				return nil, errors.New("ordered immutable object overwrite is forbidden")
			}
		} else if !errors.Is(e, fs.ErrorObjectNotFound) {
			return nil, e
		}
		if old, exists, e := f.head(key); e != nil {
			return nil, e
		} else if exists && old.Deleted {
			return nil, errors.New("ordered UUID reuse is forbidden")
		}
	}
	e := f.db.Update(func(tx *bolt.Tx) error {
		h := tx.Bucket(heads)
		current, exists, e := get[record](h, []byte(o.r.Key))
		if e != nil {
			return e
		}
		if !exists || current.Blob != r.Blob {
			return errors.New("temporary object changed")
		}
		old, exists, e := get[record](h, []byte(key))
		if e != nil {
			return e
		}
		if !mutable(root, key) && exists && (old.Deleted || (old.Hash != "" && old.Hash != r.Hash) || old.Size != r.Size) {
			return errors.New("concurrent immutable object replacement")
		}
		if !mutable(root, key) && exists {
			r = old
			return h.Delete([]byte(o.r.Key))
		}
		r.Seq, e = tx.Bucket(jobs).NextSequence()
		if e != nil {
			return e
		}
		if e = set(tx.Bucket(jobs), seqKey(r.Seq), r); e != nil {
			return e
		}
		if e = set(h, []byte(key), r); e != nil {
			return e
		}
		if e = h.Delete([]byte(o.r.Key)); e != nil {
			return e
		}
		if mutable(root, key) {
			v, _, e := get[volume](tx.Bucket(volumes), []byte(root))
			if e != nil {
				return e
			}
			v.Latest = r.Seq
			return set(tx.Bucket(volumes), []byte(root), v)
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	if r.Blob != o.r.Blob {
		_ = os.Remove(filepath.Join(f.dir, "blobs", o.r.Blob))
	}
	f.notify()
	return &object{f, r, nil}, nil
}

func (f *Fs) Mkdir(ctx context.Context, dir string) error {
	if dir == "" {
		return nil
	}
	if !clean(dir) || f.internal(dir) {
		return errors.New("invalid directory")
	}
	allowed := false
	for _, root := range f.roots {
		if strings.HasPrefix(root, dir+"/") || strings.HasPrefix(dir+"/", strings.TrimSuffix(root, "namespace/root")) {
			allowed = true
		}
	}
	if !allowed {
		return errors.New("directory is outside ordered volumes")
	}
	return f.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(dirs).Put([]byte(dir), []byte{1}) })
}
func (f *Fs) Rmdir(ctx context.Context, dir string) error {
	es, e := f.List(ctx, dir)
	if e != nil {
		return e
	}
	if len(es) > 0 {
		return errors.New("ordered directory is not empty")
	}
	return f.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(dirs).Put([]byte(dir), []byte{0}) })
}

func (f *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if f.internal(dir) {
		return nil, fs.ErrorDirNotFound
	}
	if e := f.baseline(ctx, dir); e != nil {
		return nil, e
	}
	byName := map[string]fs.DirEntry{}
	exists := dir == ""
	prefix := ""
	if dir != "" {
		prefix = dir + "/"
	}
	e := f.db.View(func(tx *bolt.Tx) error {
		if p := tx.Bucket(dirs).Get([]byte(dir)); len(p) > 0 {
			exists = p[0] == 1
		}
		for _, bucket := range [][]byte{heads, dirs} {
			c := tx.Bucket(bucket).Cursor()
			for k, p := c.Seek([]byte(prefix)); k != nil && strings.HasPrefix(string(k), prefix); {
				key := string(k)
				rest := strings.TrimPrefix(key, prefix)
				if i := strings.IndexByte(rest, '/'); i >= 0 {
					child := prefix + rest[:i]
					if _, ok := byName[child]; !ok {
						byName[child] = fs.NewDir(child, time.Time{})
					}
					exists = true
					k, p = c.Seek([]byte(child + "/\xff"))
					continue
				}
				if string(bucket) == string(heads) {
					var r record
					if e := json.Unmarshal(p, &r); e != nil {
						return e
					}
					if r.Deleted {
						delete(byName, key)
					} else {
						byName[key] = &object{f, r, nil}
						exists = true
					}
				} else if len(p) > 0 && p[0] == 0 {
					delete(byName, key)
				} else {
					byName[key] = fs.NewDir(key, time.Time{})
					exists = true
				}
				k, p = c.Next()
			}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	if !exists && len(byName) == 0 {
		return nil, fs.ErrorDirNotFound
	}
	out := make(fs.DirEntries, 0, len(byName))
	for _, entry := range byName {
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Remote() < out[j].Remote() })
	return out, nil
}

type object struct {
	f      *Fs
	r      record
	remote fs.Object
}

func (o *object) Fs() fs.Info                       { return o.f }
func (o *object) String() string                    { return o.r.Key }
func (o *object) Remote() string                    { return o.r.Key }
func (o *object) Size() int64                       { return o.r.Size }
func (o *object) ModTime(context.Context) time.Time { return o.r.Time }
func (o *object) Storable() bool                    { return true }
func (o *object) Hash(ctx context.Context, t hash.Type) (string, error) {
	if t != hash.MD5 {
		return "", hash.ErrUnsupported
	}
	if o.r.Hash != "" {
		return o.r.Hash, nil
	}
	remote := o.remote
	if remote == nil {
		var e error
		remote, e = o.f.remote.NewObject(ctx, o.r.Key)
		if e != nil {
			return "", e
		}
	}
	return remote.Hash(ctx, t)
}
func (o *object) SetModTime(ctx context.Context, t time.Time) error {
	o.r.Time = t
	return o.f.db.Update(func(tx *bolt.Tx) error {
		r, ok, e := get[record](tx.Bucket(heads), []byte(o.r.Key))
		if e != nil || !ok {
			return e
		}
		if r.Blob != o.r.Blob {
			return errors.New("object changed")
		}
		r.Time = t
		return set(tx.Bucket(heads), []byte(r.Key), r)
	})
}

type sectionCloser struct {
	io.Reader
	io.Closer
}

func (o *object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.r.Blob != "" {
		p, e := os.Open(filepath.Join(o.f.dir, "blobs", o.r.Blob))
		if e == nil {
			offset, limit := int64(0), o.r.Size
			for _, opt := range options {
				switch x := opt.(type) {
				case *fs.RangeOption:
					offset, limit = x.Decode(o.r.Size)
				case *fs.SeekOption:
					offset = x.Offset
					limit = o.r.Size - offset
				}
			}
			if offset < 0 || limit < 0 {
				_ = p.Close()
				return nil, errors.New("invalid range")
			}
			return sectionCloser{io.NewSectionReader(p, offset, limit), p}, nil
		}
		if !errors.Is(e, os.ErrNotExist) {
			return nil, e
		}
	}
	remote := o.remote
	if remote == nil {
		var e error
		key := o.r.Key
		if o.r.Blob != "" && mutable(o.r.Volume, key) {
			v, err := o.f.state(o.r.Volume)
			if err != nil {
				return nil, err
			}
			key = versionKey(v, o.r)
		}
		remote, e = o.f.remote.NewObject(ctx, key)
		if e != nil {
			return nil, e
		}
	}
	return remote.Open(ctx, options...)
}
func (o *object) Update(context.Context, io.Reader, fs.ObjectInfo, ...fs.OpenOption) error {
	return errors.New("ordered objects require conditional S3 replacement")
}
func (o *object) Remove(ctx context.Context) error {
	if o.r.Temp {
		e := o.f.db.Update(func(tx *bolt.Tx) error {
			r, ok, e := get[record](tx.Bucket(heads), []byte(o.r.Key))
			if e != nil || !ok {
				return e
			}
			if r.Blob != o.r.Blob {
				return errors.New("temporary object changed")
			}
			return tx.Bucket(heads).Delete([]byte(o.r.Key))
		})
		if e == nil {
			_ = os.Remove(filepath.Join(o.f.dir, "blobs", o.r.Blob))
		}
		return e
	}
	root, ok := o.f.domain(o.r.Key)
	if !ok || o.r.Key == root || o.r.Key == header(root) {
		return errors.New("ordered root/header deletion is forbidden")
	}
	e := o.f.db.Update(func(tx *bolt.Tx) error {
		v, _, e := get[volume](tx.Bucket(volumes), []byte(root))
		if e != nil {
			return e
		}
		if v.Latest == 0 {
			return errors.New("DELETE requires a locally accepted root checkpoint")
		}
		old, ok, e := get[record](tx.Bucket(heads), []byte(o.r.Key))
		if e != nil {
			return e
		}
		if ok && old.Deleted {
			return nil
		}
		if ok && old.Seq != o.r.Seq {
			return errors.New("object changed before DELETE")
		}
		// A PUT accepted after the latest head is still queued. Do not finish
		// its DELETE until a checkpoint has uploaded that PUT too, or it could
		// reappear remotely after the delete job has already been forgotten.
		r := record{Key: o.r.Key, Volume: root, Deleted: true, Requires: max(v.Latest, old.Seq), Time: time.Now()}
		r.Seq, e = tx.Bucket(jobs).NextSequence()
		if e != nil {
			return e
		}
		if e = set(tx.Bucket(jobs), seqKey(r.Seq), r); e != nil {
			return e
		}
		return set(tx.Bucket(heads), []byte(r.Key), r)
	})
	if e == nil {
		o.f.notify()
	}
	return e
}

var _ fs.Fs = (*Fs)(nil)
var _ fs.Object = (*object)(nil)
