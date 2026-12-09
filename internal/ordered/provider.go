package ordered

import (
	"context"
	"errors"
	"sync"

	bolt "go.etcd.io/bbolt"
)

// Provider IDs are journaled before starting an upload. Retrying an interrupted
// Drive create must address the same ID, not create a second same-named file.
func (f *Fs) providerID(r record) (record, error) {
	allocator, ok := f.remote.(interface {
		ReserveOrderedID(context.Context) (string, error)
	})
	if !ok || r.RemoteID != "" {
		return r, nil
	}
	id := ""
	if r.Root {
		v, err := f.state(r.Volume)
		if err != nil {
			return r, err
		}
		id = v.RootID
		if id == "" {
			if rootAllocator, ok := f.remote.(interface {
				ReserveOrderedRootID(context.Context, string) (string, error)
			}); ok {
				id, err = rootAllocator.ReserveOrderedRootID(f.ctx, r.Key)
				if err != nil {
					return r, err
				}
			}
		}
	}
	if id == "" {
		var err error
		id, err = allocator.ReserveOrderedID(f.ctx)
		if err != nil {
			return r, err
		}
	}
	err := f.db.Update(func(tx *bolt.Tx) error {
		current, ok, err := get[record](tx.Bucket(jobs), seqKey(r.Seq))
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("publication job disappeared")
		}
		if current.RemoteID == "" {
			if r.Root {
				v, _, err := get[volume](tx.Bucket(volumes), []byte(r.Volume))
				if err != nil {
					return err
				}
				if v.RootID == "" {
					v.RootID = id
				} else {
					id = v.RootID
				}
				if err = set(tx.Bucket(volumes), []byte(r.Volume), v); err != nil {
					return err
				}
			}
			current.RemoteID = id
			if err = set(tx.Bucket(jobs), seqKey(r.Seq), current); err != nil {
				return err
			}
			h, ok, err := get[record](tx.Bucket(heads), []byte(r.Key))
			if err != nil {
				return err
			}
			if ok && h.Seq == r.Seq {
				h.RemoteID = id
				if err = set(tx.Bucket(heads), []byte(r.Key), h); err != nil {
					return err
				}
			}
		}
		r = current
		return nil
	})
	return r, err
}

// A failed folder create must not produce a second same-named Drive folder on
// retry. Persist the chosen identity before network I/O, outside any DB lock.
func (f *Fs) directoryID(parent, name, existing string, reserve func() (string, error)) (string, error) {
	key := parent + "\x00" + name
	f.lookupMu.Lock()
	mu := f.lookups["provider-id:"+key]
	if mu == nil {
		mu = &sync.Mutex{}
		f.lookups["provider-id:"+key] = mu
	}
	f.lookupMu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	var id string
	err := f.db.View(func(tx *bolt.Tx) error { id = string(tx.Bucket(providerDirs).Get([]byte(key))); return nil })
	if err != nil {
		return "", err
	}
	if id != "" {
		if existing != "" && existing != id {
			return "", errors.New("Drive folder identity changed or duplicate folder detected")
		}
		return id, nil
	}
	id = existing
	if id == "" {
		id, err = reserve()
		if err != nil {
			return "", err
		}
	}
	if id == "" {
		return "", errors.New("empty Drive folder identity")
	}
	err = f.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(providerDirs).Put([]byte(key), []byte(id)) })
	return id, err
}
