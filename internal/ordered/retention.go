package ordered

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/orderedpublication"
	bolt "go.etcd.io/bbolt"
)

// Six calendar months, in UTC, clamping the day at the destination month's end.
func retentionCutoff(now time.Time) time.Time {
	now = now.UTC()
	month := time.Date(now.Year(), now.Month()-6, 1, 0, 0, 0, 0, time.UTC)
	day := min(now.Day(), month.AddDate(0, 1, -1).Day())
	return time.Date(month.Year(), month.Month(), day, now.Hour(), now.Minute(), now.Second(), now.Nanosecond(), time.UTC)
}

func versionSequence(key, prefix string) (uint64, error) {
	name := strings.TrimPrefix(key, prefix)
	if !strings.HasPrefix(key, prefix) || len(name) != 53 || name[20] != '-' {
		return 0, errors.New("invalid retained head version name")
	}
	seq, err := strconv.ParseUint(name[:20], 10, 64)
	id, decodeErr := hex.DecodeString(name[21:])
	if err != nil || decodeErr != nil || len(id) != 16 || fmt.Sprintf("%020d", seq) != name[:20] {
		return 0, errors.New("invalid retained head version identity")
	}
	return seq, nil
}

func retentionRetryDelay(failures uint32) time.Duration {
	if failures == 0 {
		return time.Minute
	}
	return min(time.Minute<<min(failures-1, 6), time.Hour)
}

// Called only by the volume's publication worker, between advance attempts. Thus
// no head/receipt upload overlaps planning or deleting. Foreground S3 acceptance
// continues, without a journal transaction spanning backend I/O.
func (f *Fs) retain(root string, now time.Time) (err error) {
	started := time.Now()
	planning := false
	defer func() {
		if err != nil {
			_ = f.db.Update(func(tx *bolt.Tx) error {
				v, _, e := get[volume](tx.Bucket(volumes), []byte(root))
				if e != nil {
					return e
				}
				v.RetentionError = err.Error()
				if planning && f.ctx.Err() == nil {
					if v.RetentionFailures < 7 {
						v.RetentionFailures++
					}
					// Large scans can outlast the publication interval. Start
					// the delay when they fail, not when they began.
					v.RetentionRetryAt = now.Add(time.Since(started)).Add(retentionRetryDelay(v.RetentionFailures))
				}
				return set(tx.Bucket(volumes), []byte(root), v)
			})
		}
	}()
	v, err := f.state(root)
	if err != nil || v.Committed == 0 {
		return err
	}
	pending, err := f.retentionBatch(root)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		if now.Before(v.RetentionNext) || now.Before(v.RetentionRetryAt) {
			return nil // Keep the last error visible while a retry is deferred.
		}
		planning = true
		if err = f.planRetention(v, now); err != nil {
			return err
		}
		planning = false
		pending, err = f.retentionBatch(root)
		if err != nil {
			return err
		}
	}
	for _, key := range pending {
		var physical string
		err = f.db.View(func(tx *bolt.Tx) error { physical = string(tx.Bucket(retentionJobs).Get(key)); return nil })
		if err != nil {
			return err
		}
		o, e := f.remote.NewObject(f.ctx, physical)
		if e == nil {
			e = o.Remove(orderedpublication.MetadataCleanup(f.ctx))
		}
		if e != nil && !errors.Is(e, fs.ErrorObjectNotFound) {
			return e
		}
		if err = f.db.Update(func(tx *bolt.Tx) error {
			if e := tx.Bucket(providerObjects).Delete([]byte(physical)); e != nil {
				return e
			}
			return tx.Bucket(retentionJobs).Delete(key)
		}); err != nil {
			return err
		}
	}
	return f.db.Update(func(tx *bolt.Tx) error {
		v, _, e := get[volume](tx.Bucket(volumes), []byte(root))
		if e != nil {
			return e
		}
		v.RetentionError = ""
		return set(tx.Bucket(volumes), []byte(root), v)
	})
}

func (f *Fs) retentionBatch(root string) (out [][]byte, err error) {
	err = f.db.View(func(tx *bolt.Tx) error {
		prefix := []byte(root + "\x00")
		c := tx.Bucket(retentionJobs).Cursor()
		for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix) && len(out) < 128; k, _ = c.Next() {
			out = append(out, bytes.Clone(k))
		}
		return nil
	})
	return
}

func (f *Fs) planRetention(v volume, now time.Time) error {
	latest, err := LatestCheckpoint(f.ctx, f.remote, v.Root)
	if err != nil {
		return err
	}
	if latest.Stream != v.Stream || latest.Sequence != v.Committed {
		return errors.New("retention requires the journal's latest completed checkpoint")
	}
	// Refuse destructive work if the authoritative pair is missing/corrupt.
	for _, ref := range []HeadReference{latest.Root, latest.Header} {
		if _, err = ReadHead(f.ctx, f.remote, ref); err != nil {
			return err
		}
	}
	base := internalBase(v.Root) + "/" + v.Stream + "/"
	entries, err := f.remote.List(f.ctx, base+"commits")
	if err != nil {
		return err
	}
	cutoff := retentionCutoff(now)
	oldest := latest.Sequence
	var first fs.Object
	for _, entry := range entries {
		o, ok := entry.(fs.Object)
		if !ok {
			return errors.New("unexpected directory in completion receipts")
		}
		name := strings.TrimPrefix(o.Remote(), base+"commits/")
		if strings.HasPrefix(name, ".ordered-upload-") {
			continue
		}
		if len(name) != 25 || !strings.HasSuffix(name, ".json") {
			return errors.New("invalid completion name during retention")
		}
		seq, e := strconv.ParseUint(name[:20], 10, 64)
		if e != nil || seq == 0 || seq > latest.Sequence || fmt.Sprintf("%020d.json", seq) != name {
			return errors.New("invalid completion sequence during retention")
		}
		// Unknown/future times stay, and clock disorder retains a conservative
		// contiguous sequence interval rather than creating holes in the window.
		if (o.ModTime(f.ctx).IsZero() || !o.ModTime(f.ctx).Before(cutoff)) && seq < oldest {
			oldest, first = seq, o
		}
	}
	boundary := latest
	if first != nil {
		boundary, err = decodeCheckpoint(f.ctx, first, v.Root, v.Stream, oldest)
		if err != nil {
			return err
		}
	}
	var receipts, versions []string
	for _, entry := range entries {
		name := strings.TrimPrefix(entry.Remote(), base+"commits/")
		if strings.HasPrefix(name, ".ordered-upload-") {
			continue
		}
		seq, _ := strconv.ParseUint(name[:20], 10, 64)
		if seq < oldest {
			receipts = append(receipts, entry.Remote())
		}
	}
	for _, pair := range [][2]HeadReference{{boundary.Root, latest.Root}, {boundary.Header, latest.Header}} {
		kind := "root/"
		if pair[0].Logical == header(v.Root) {
			kind = "header/"
		}
		prefix := base + "versions/" + kind
		floor, e := versionSequence(pair[0].Object, prefix)
		if e != nil || floor > oldest {
			return errors.New("invalid retention boundary head sequence")
		}
		upper, e := versionSequence(pair[1].Object, prefix)
		if e != nil || upper < floor || upper > latest.Sequence {
			return errors.New("head sequences are not monotonic")
		}
		objects, e := f.remote.List(f.ctx, strings.TrimSuffix(prefix, "/"))
		if e != nil {
			return e
		}
		for _, o := range objects {
			if strings.HasPrefix(strings.TrimPrefix(o.Remote(), prefix), ".ordered-upload-") {
				continue
			}
			seq, e := versionSequence(o.Remote(), prefix)
			if e != nil {
				return e
			}
			if seq < floor {
				versions = append(versions, o.Remote())
			}
		}
	}
	return f.db.Update(func(tx *bolt.Tx) error {
		// Receipt jobs sort before version jobs. Unknown DELETE results retry
		// after restart; no referenced head is collected before its receipt.
		for phase, objects := range [][]string{receipts, versions} {
			for _, key := range objects {
				job := []byte(fmt.Sprintf("%s\x00%d/%s", v.Root, phase, key))
				if e := tx.Bucket(retentionJobs).Put(job, []byte(key)); e != nil {
					return e
				}
			}
		}
		current, _, e := get[volume](tx.Bucket(volumes), []byte(v.Root))
		if e != nil {
			return e
		}
		current.RetentionChecked = now.UTC()
		current.RetentionNext = now.Add(24 * time.Hour).UTC()
		current.RetentionError = ""
		current.RetentionRetryAt = time.Time{}
		current.RetentionFailures = 0
		return set(tx.Bucket(volumes), []byte(v.Root), current)
	})
}
