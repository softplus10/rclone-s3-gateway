package ordered

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	if v.Phase == "root" && !v.HoldDeletes {
		if e = f.hold(root); e != nil {
			return e
		}
		v.HoldDeletes = true
	}
	if v.Active == 0 && v.Latest > v.Committed {
		// A newly formatted volume publishes its header last. Its initial empty
		// namespace must not become an advertised checkpoint without that header.
		h, e := f.NewObject(f.ctx, header(root))
		if errors.Is(e, fs.ErrorObjectNotFound) {
			return nil
		}
		if e != nil {
			return e
		}
		hSeq := uint64(0)
		if o, ok := h.(*object); ok {
			hSeq = o.r.Seq
		}
		e = f.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(volumes)
			v, _, e = get[volume](b, []byte(root))
			if e != nil {
				return e
			}
			if v.Active == 0 && v.Latest > v.Committed {
				v.Active = v.Latest
				v.Barrier = max(v.Latest, hSeq)
				v.Phase = "data"
			}
			return set(b, []byte(root), v)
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
		var checkpoint record
		e = f.db.Update(func(tx *bolt.Tx) error {
			var ok bool
			checkpoint, ok, e = get[record](tx.Bucket(jobs), seqKey(v.Active))
			if e != nil {
				return e
			}
			if !ok || !checkpoint.Root {
				return errors.New("checkpoint root payload missing")
			}
			fresh, _, err := get[volume](tx.Bucket(volumes), []byte(root))
			if err != nil {
				return err
			}
			fresh.Phase = "root"
			return set(tx.Bucket(volumes), []byte(root), fresh)
		})
		if e != nil {
			return e
		}
		// Persist the in-flight marker BEFORE the network call. On an error or
		// process crash its outcome can be unknown, even with a cancelled HTTP
		// request. Retaining all old objects keeps a late old root recoverable.
		if e = f.upload(checkpoint); e != nil {
			if orderedpublication.IsRejected(e) {
				if persist := f.db.Update(func(tx *bolt.Tx) error {
					s, _, err := get[volume](tx.Bucket(volumes), []byte(root))
					if err != nil {
						return err
					}
					s.Phase = "data"
					return set(tx.Bucket(volumes), []byte(root), s)
				}); persist != nil {
					return persist
				}
				return e
			}
			persist := f.db.Update(func(tx *bolt.Tx) error {
				s, _, err := get[volume](tx.Bucket(volumes), []byte(root))
				if err != nil {
					return err
				}
				s.HoldDeletes = true
				return set(tx.Bucket(volumes), []byte(root), s)
			})
			if persist != nil {
				return fmt.Errorf("root outcome uncertain: %v; persisting delete hold: %w", e, persist)
			}
			fs.Errorf(f, "ordered DELETE hold for %s: root outcome uncertain; uploads can continue, offline reconciliation required before reclaim", root)
			return e
		}
		var obsolete []record
		e = f.db.Update(func(tx *bolt.Tx) error {
			s, _, err := get[volume](tx.Bucket(volumes), []byte(root))
			if err != nil {
				return err
			}
			s.Committed = v.Active
			s.Active = 0
			s.Barrier = 0
			s.Phase = "" // preserve concurrently appended Latest and delete hold
			if err = set(tx.Bucket(volumes), []byte(root), s); err != nil {
				return err
			}
			c := tx.Bucket(jobs).Cursor()
			for k, p := c.First(); k != nil; k, p = c.Next() {
				var r record
				if err = json.Unmarshal(p, &r); err != nil {
					return err
				}
				if r.Seq > s.Committed {
					break
				}
				if r.Volume == root && r.Root {
					obsolete = append(obsolete, r)
					if err = c.Delete(); err != nil {
						return err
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
			if r.Volume == root && !r.Root && !r.Deleted {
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
func (f *Fs) hold(root string) error {
	return f.db.Update(func(tx *bolt.Tx) error {
		v, _, e := get[volume](tx.Bucket(volumes), []byte(root))
		if e != nil {
			return e
		}
		v.HoldDeletes = true
		return set(tx.Bucket(volumes), []byte(root), v)
	})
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
		return orderedpublication.Rejected(e)
	}
	if r.RemoteID != "" {
		ctx = orderedpublication.CreateID(ctx, r.RemoteID)
	}
	if r.Root {
		ctx = orderedpublication.Root(ctx, func() error { return f.hold(r.Volume) })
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
	if v.HoldDeletes {
		return nil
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
