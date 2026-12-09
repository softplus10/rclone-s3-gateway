package ordered

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/rclone/rclone/fs/rc"
	bolt "go.etcd.io/bbolt"
)

var registry = struct {
	sync.RWMutex
	items map[string]*Fs
}{items: map[string]*Fs{}}

func register(f *Fs)   { registry.Lock(); defer registry.Unlock(); registry.items[f.dir] = f }
func unregister(f *Fs) { registry.Lock(); defer registry.Unlock(); delete(registry.items, f.dir) }
func init() {
	rc.Add(rc.Call{Path: "ordered/status", Title: "Persistent ordered writeback queues", Fn: func(ctx context.Context, in rc.Params) (rc.Params, error) {
		registry.RLock()
		defer registry.RUnlock()
		out := map[string]any{}
		for dir, f := range registry.items {
			s, e := f.Status()
			if e != nil {
				return nil, e
			}
			out[dir] = s
		}
		return rc.Params{"queues": out}, nil
	}})
}

type Status struct {
	Volumes                 []VolumeStatus `json:"volumes"`
	PendingPuts             int            `json:"pendingPuts"`
	PendingDeletes          int            `json:"pendingDeletes"`
	PendingRetentionDeletes int            `json:"pendingRetentionDeletes"`
}
type VolumeStatus struct {
	Root              string    `json:"root"`
	Latest            uint64    `json:"latest"`
	Committed         uint64    `json:"committed"`
	Active            uint64    `json:"active"`
	Barrier           uint64    `json:"barrier"`
	Phase             string    `json:"phase"`
	RetentionChecked  time.Time `json:"retentionChecked"`
	RetentionError    string    `json:"retentionError,omitempty"`
	RetentionRetryAt  time.Time `json:"retentionRetryAt"`
	RetentionFailures uint32    `json:"retentionFailures"`
}

func (f *Fs) Status() (out Status, err error) {
	err = f.db.View(func(tx *bolt.Tx) error {
		if e := tx.Bucket(volumes).ForEach(func(_, p []byte) error {
			var v volume
			if e := json.Unmarshal(p, &v); e != nil {
				return e
			}
			out.Volumes = append(out.Volumes, VolumeStatus{Root: v.Root, Latest: v.Latest, Committed: v.Committed, Active: v.Active, Barrier: v.Barrier, Phase: v.Phase, RetentionChecked: v.RetentionChecked, RetentionError: v.RetentionError, RetentionRetryAt: v.RetentionRetryAt, RetentionFailures: v.RetentionFailures})
			return nil
		}); e != nil {
			return e
		}
		out.PendingRetentionDeletes = tx.Bucket(retentionJobs).Stats().KeyN
		return tx.Bucket(jobs).ForEach(func(_, p []byte) error {
			var r record
			if e := json.Unmarshal(p, &r); e != nil {
				return e
			}
			if r.Deleted {
				out.PendingDeletes++
			} else if !r.Root {
				out.PendingPuts++
			}
			return nil
		})
	})
	return
}
