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
	if !ok {
		return r, nil
	}
	f.lookupMu.Lock()
	mu := f.lookups["object-id:"+r.Key]
	if mu == nil {
		mu = &sync.Mutex{}
		f.lookups["object-id:"+r.Key] = mu
	}
	f.lookupMu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	var id string
	err := f.db.View(func(tx *bolt.Tx) error { id = string(tx.Bucket(providerObjects).Get([]byte(r.Key))); return nil })
	if err != nil {
		return r, err
	}
	if id == "" {
		id, err = allocator.ReserveOrderedID(f.ctx)
		if err != nil {
			return r, err
		}
		if id == "" {
			return r, errors.New("provider allocated an empty object identity")
		}
		err = f.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(providerObjects).Put([]byte(r.Key), []byte(id)) })
		if err != nil {
			return r, err
		}
	}
	r.RemoteID = id
	return r, nil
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
