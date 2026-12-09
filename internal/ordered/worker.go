package ordered

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/hash"
	fsobject "github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/lib/orderedpublication"
	bolt "go.etcd.io/bbolt"
)

func (f *Fs) run(root string) {
	defer f.wg.Done()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	due := time.Now().Add(f.delay)
	for {
		select {
		case <-f.ctx.Done():
			return
		case <-f.wake:
		case <-ticker.C:
		}
		if time.Now().Before(due) {
			continue
		}
		if err := f.advance(root); err != nil {
			if f.ctx.Err() != nil {
				return
			}
			fs.Errorf(f, "ordered checkpoint %s deferred: %v", root, err)
			due = time.Now().Add(time.Second)
		} else {
			due = time.Now().Add(f.delay)
		}
		// Reclaim expired metadata even if a new upload failed (for example,
		// because a backend folder is full). The frozen pair is still protected.
		if err := f.retain(root, time.Now()); err != nil && f.ctx.Err() == nil {
			fs.Errorf(f, "ordered six-month retention %s deferred: %v", root, err)
		}
	}
}

func (f *Fs) state(root string) (v volume, e error) {
	e = f.db.View(func(tx *bolt.Tx) error {
		var err error
		v, _, err = get[volume](tx.Bucket(volumes), []byte(root))
		return err
	})
	return
}
func (f *Fs) advance(root string) error {
	v, e := f.state(root)
	if e != nil {
		return e
	}
	if v.Active == 0 && v.Latest > v.Committed {
		for _, key := range []string{root, header(root)} {
			if e = f.cacheHead(root, key); errors.Is(e, fs.ErrorObjectNotFound) {
				return nil
			} else if e != nil {
				return e
			}
		}
		e = f.db.Update(func(tx *bolt.Tx) error {
			v, _, e = get[volume](tx.Bucket(volumes), []byte(root))
			if e != nil {
				return e
			}
			if v.Active != 0 || v.Latest <= v.Committed {
				return nil
			}
			r, ok, e := get[record](tx.Bucket(heads), []byte(root))
			if e != nil {
				return e
			}
			if !ok || r.Blob == "" {
				return errors.New("root is not durably cached")
			}
			h, ok, e := get[record](tx.Bucket(heads), []byte(header(root)))
			if e != nil {
				return e
			}
			if !ok || h.Blob == "" {
				return errors.New("header is not durably cached")
			}
			v.Active = v.Latest
			v.Barrier = v.Latest
			v.FrozenRoot = r
			v.FrozenHeader = h
			v.FrozenAt = time.Now()
			v.Phase = "data"
			return set(tx.Bucket(volumes), []byte(root), v)
		})
		if e != nil {
			return e
		}
	}
	if v.Active != 0 {
		for {
			batch, e := f.dataBatch(root, v.Barrier)
			if e != nil {
				return e
			}
			if len(batch) == 0 {
				break
			}
			if e = f.uploadBatch(batch); e != nil {
				return e
			}
		}
		phase := func(name string) error {
			return f.db.Update(func(tx *bolt.Tx) error {
				s, _, e := get[volume](tx.Bucket(volumes), []byte(root))
				if e != nil {
					return e
				}
				s.Phase = name
				return set(tx.Bucket(volumes), []byte(root), s)
			})
		}
		if e = phase("versions"); e != nil {
			return e
		}
		for _, original := range []record{v.FrozenRoot, v.FrozenHeader} {
			physical := original
			physical.Key = versionKey(v, original)
			physical.Root = false
			sent := v.HeaderSent
			if original.Key == root {
				sent = v.RootSent
			}
			if sent == physical.Key {
				continue
			}
			if e = f.upload(physical); e != nil {
				return e
			}
			e = f.db.Update(func(tx *bolt.Tx) error {
				s, _, e := get[volume](tx.Bucket(volumes), []byte(root))
				if e != nil {
					return e
				}
				if original.Key == root {
					s.RootSent = physical.Key
					v.RootSent = physical.Key
				} else {
					s.HeaderSent = physical.Key
					v.HeaderSent = physical.Key
				}
				return set(tx.Bucket(volumes), []byte(root), s)
			})
			if e != nil {
				return e
			}
		}
		if e = phase("commit"); e != nil {
			return e
		}
		payload, e := json.Marshal(checkpoint(v))
		if e != nil {
			return e
		}
		receipt, e := f.spool(f.ctx, bytes.NewReader(payload), int64(len(payload)), v.FrozenAt)
		if e != nil {
			return e
		}
		receipt.Key = completionKey(v)
		receipt.Volume = root
		e = f.upload(receipt)
		_ = os.Remove(filepath.Join(f.dir, "blobs", receipt.Blob))
		if e != nil {
			return e
		}
		obsolete := []record{v.FrozenRoot, v.FrozenHeader}
		e = f.db.Update(func(tx *bolt.Tx) error {
			s, _, e := get[volume](tx.Bucket(volumes), []byte(root))
			if e != nil {
				return e
			}
			s.Committed = v.Active
			s.Active = 0
			s.Barrier = 0
			s.Phase = ""
			s.FrozenRoot = record{}
			s.FrozenHeader = record{}
			if e = set(tx.Bucket(volumes), []byte(root), s); e != nil {
				return e
			}
			cursor := tx.Bucket(jobs).Cursor()
			for k, p := cursor.First(); k != nil && binarySeq(k) <= s.Committed; k, p = cursor.Next() {
				var r record
				if e = json.Unmarshal(p, &r); e != nil {
					return e
				}
				if r.Volume == root && mutable(root, r.Key) {
					obsolete = append(obsolete, r)
					if e = cursor.Delete(); e != nil {
						return e
					}
				}
			}
			return nil
		})
		if e != nil {
			return e
		}
		for _, r := range obsolete {
			f.evict(r)
		}
	}
	return f.deleteReady(root)
}

func (f *Fs) dataBatch(root string, barrier uint64) (out []record, err error) {
	err = f.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(jobs).Cursor()
		for k, p := c.First(); k != nil; k, p = c.Next() {
			if len(out) == 128 || binarySeq(k) > barrier {
				break
			}
			var r record
			if e := json.Unmarshal(p, &r); e != nil {
				return e
			}
			if r.Volume == root && !mutable(root, r.Key) && !r.Deleted {
				out = append(out, r)
			}
		}
		return nil
	})
	return
}
func binarySeq(k []byte) uint64 {
	var n uint64
	for _, x := range k {
		n = n<<8 | uint64(x)
	}
	return n
}
func (f *Fs) uploadBatch(rs []record) error {
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	errs := make(chan error, len(rs))
	for _, r := range rs {
		if f.ctx.Err() != nil {
			errs <- f.ctx.Err()
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(r record) {
			defer wg.Done()
			defer func() { <-sem }()
			if e := f.upload(r); e != nil {
				errs <- e
				return
			}
			if e := f.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(jobs).Delete(seqKey(r.Seq)) }); e != nil {
				errs <- e
				return
			}
			f.evict(r)
		}(r)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		return e
	}
	return nil
}
func (f *Fs) evict(r record) {
	if r.Blob == "" {
		return
	}
	h, ok, e := f.head(r.Key)
	if e != nil {
		return
	}
	if ok && h.Blob == r.Blob && (h.Root || r.Key == header(r.Volume)) {
		return
	}
	if e = os.Remove(filepath.Join(f.dir, "blobs", r.Blob)); e != nil && !errors.Is(e, os.ErrNotExist) {
		fs.Errorf(f, "evicting uploaded queue blob: %v", e)
	}
}
func (f *Fs) upload(r record) (result error) {
	in, e := os.Open(filepath.Join(f.dir, "blobs", r.Blob))
	if e != nil {
		return e
	}
	defer in.Close()
	hasher := md5.New()
	n, e := io.Copy(hasher, contextReader{f.ctx, in})
	if e != nil {
		return e
	}
	if n != r.Size || hex.EncodeToString(hasher.Sum(nil)) != r.Hash {
		return errors.New("queue blob checksum mismatch")
	}
	if _, e = in.Seek(0, io.SeekStart); e != nil {
		return e
	}
	ctx := orderedpublication.Directories(f.ctx, f.directoryID)
	r, e = f.providerID(r)
	if e != nil {
		return e
	}
	if r.RemoteID != "" {
		ctx = orderedpublication.CreateID(ctx, r.RemoteID)
	}
	transfer := accounting.Stats(ctx).NewTransfer(&object{f, r, nil}, f.remote)
	defer func() { transfer.Done(ctx, result) }()
	reader := transfer.Account(ctx, in)
	if f.remote.Features().IsLocal {
		return f.localUpload(r, reader)
	}
	src := fsobject.NewStaticObjectInfo(r.Key, r.Time, r.Size, true, map[hash.Type]string{hash.MD5: r.Hash}, f.remote)
	o, e := f.remote.Put(ctx, reader, src)
	if e != nil {
		return e
	}
	if o.Size() != r.Size {
		return errors.New("remote upload size mismatch")
	}
	h, e := o.Hash(f.ctx, hash.MD5)
	if e != nil {
		return e
	}
	if h != r.Hash {
		return errors.New("remote upload MD5 mismatch")
	}
	return nil
}

// Local test/backup destinations need atomic visibility too: the ordinary local
// backend truncates an existing destination during Update. Drive completes its
// binary upload through its provider before returning the final object.
func (f *Fs) localUpload(r record, in io.Reader) error {
	dst := filepath.Join(f.remote.Root(), filepath.FromSlash(r.Key))
	if e := os.MkdirAll(filepath.Dir(dst), 0700); e != nil {
		return e
	}
	out, e := os.CreateTemp(filepath.Dir(dst), ".ordered-upload-")
	if e != nil {
		return e
	}
	defer func() { _ = out.Close(); _ = os.Remove(out.Name()) }()
	n, e := io.Copy(out, contextReader{f.ctx, in})
	if e != nil {
		return e
	}
	if n != r.Size {
		return io.ErrUnexpectedEOF
	}
	if e = out.Sync(); e != nil {
		return e
	}
	if e = out.Close(); e != nil {
		return e
	}
	if e = os.Rename(out.Name(), dst); e != nil {
		return e
	}
	d, e := os.Open(filepath.Dir(dst))
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}
func (f *Fs) deleteReady(root string) error {
	v, e := f.state(root)
	if e != nil {
		return e
	}
	var rs []record
	e = f.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(jobs).ForEach(func(_, p []byte) error {
			var r record
			if e := json.Unmarshal(p, &r); e != nil {
				return e
			}
			if len(rs) < 128 && r.Volume == root && r.Deleted && r.Requires <= v.Committed {
				rs = append(rs, r)
			}
			return nil
		})
	})
	if e != nil {
		return e
	}
	for _, r := range rs {
		o, e := f.remote.NewObject(f.ctx, r.Key)
		if e == nil {
			e = o.Remove(f.ctx)
		}
		if e != nil && !errors.Is(e, fs.ErrorObjectNotFound) {
			return e
		}
		if e = f.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(jobs).Delete(seqKey(r.Seq)) }); e != nil {
			return e
		}
	}
	return nil
}
