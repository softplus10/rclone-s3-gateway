package ordered

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
)

func publishAt(t *testing.T, f *Fs, n int, at time.Time, h string) (Checkpoint, string) {
	t.Helper()
	if h != "" {
		accept(t, f, header(testRoot), []byte(h))
	}
	accept(t, f, testRoot, tree(n))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	c, e := LatestCheckpoint(f.ctx, f.remote, testRoot)
	if e != nil {
		t.Fatal(e)
	}
	v, _ := f.state(testRoot)
	v.Active = c.Sequence
	key := completionKey(v)
	o, e := f.remote.NewObject(f.ctx, key)
	if e == nil {
		e = o.SetModTime(f.ctx, at)
	}
	if e != nil {
		t.Fatal(e)
	}
	return c, key
}

func TestRetentionCalendarCutoff(t *testing.T) {
	for _, c := range [][2]string{
		{"2026-12-09T15:12:34Z", "2026-06-09T15:12:34Z"},
		{"2026-08-31T15:12:34Z", "2026-02-28T15:12:34Z"},
		{"2028-08-31T15:12:34Z", "2028-02-29T15:12:34Z"},
		{"2026-03-31T15:12:34Z", "2025-09-30T15:12:34Z"},
	} {
		now, _ := time.Parse(time.RFC3339, c[0])
		if got := retentionCutoff(now).Format(time.RFC3339); got != c[1] {
			t.Fatalf("%s: got %s, want %s", c[0], got, c[1])
		}
	}
}

func TestSixMonthRetentionPreservesBoundaryAndReusedHeader(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	cutoff := retentionCutoff(now)
	old, oldKey := publishAt(t, f, 1, cutoff.Add(-time.Nanosecond), "retired header")
	boundary, boundaryKey := publishAt(t, f, 2, cutoff, "reused header")
	middle, middleKey := publishAt(t, f, 3, now.Add(-time.Hour), "")
	latest, latestKey := publishAt(t, f, 4, now, "new header")
	if e := f.retain(testRoot, now); e != nil {
		t.Fatal(e)
	}
	for _, key := range []string{oldKey, old.Root.Object, old.Header.Object} {
		assertMissing(t, r, key)
	}
	for _, key := range []string{boundaryKey, middleKey, latestKey, boundary.Root.Object, boundary.Header.Object, middle.Root.Object, latest.Root.Object, latest.Header.Object, testPrefix + "packs/old"} {
		if _, e := r.NewObject(f.ctx, key); e != nil {
			t.Fatalf("retention removed protected %s: %v", key, e)
		}
	}
	if middle.Header.Object != boundary.Header.Object {
		t.Fatal("fixture did not reuse the older header")
	}
	// A completed old request may reappear later. A daily pass can remove it
	// again; it cannot replace or remove the greatest checkpoint.
	body, _ := json.Marshal(old)
	rawPut(t, r, old.Root.Object, tree(1))
	rawPut(t, r, old.Header.Object, []byte("retired header"))
	rawPut(t, r, oldKey, body)
	o, _ := r.NewObject(f.ctx, oldKey)
	_ = o.SetModTime(f.ctx, cutoff.Add(-time.Hour))
	if e := f.retain(testRoot, now.Add(25*time.Hour)); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, oldKey)
	assertMissing(t, r, old.Root.Object)
	if version(t, r, testRoot) != 4 {
		t.Fatal("old replay changed the selected checkpoint")
	}
	r.safe(t)
}

func TestRetentionAlwaysKeepsLatestEvenWhenIdleForYears(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	now := time.Now()
	old, oldKey := publishAt(t, f, 1, now.AddDate(-3, 0, 0), "old")
	latest, latestKey := publishAt(t, f, 2, now.AddDate(-2, 0, 0), "latest")
	if e := f.retain(testRoot, now); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, oldKey)
	assertMissing(t, r, old.Root.Object)
	for _, key := range []string{latestKey, latest.Root.Object, latest.Header.Object} {
		if _, e := r.NewObject(f.ctx, key); e != nil {
			t.Fatal("idle volume lost its only recovery pair", e)
		}
	}
	r.safe(t)
}

func TestRetentionLostDeleteAckRestartAndForegroundAcceptance(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	now := time.Now()
	old, oldKey := publishAt(t, f, 1, now.AddDate(0, -7, 0), "old")
	_, _ = publishAt(t, f, 2, now, "new")
	entered, release := make(chan struct{}), make(chan struct{})
	r.deleteAfter = func(key string) error {
		if key == oldKey {
			close(entered)
			<-release
			return errors.New("DELETE applied but response lost")
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- f.retain(testRoot, now) }()
	<-entered
	accepted := make(chan error, 1)
	go func() { _, e := tryAccept(f, testRoot, tree(3)); accepted <- e }()
	select {
	case e := <-accepted:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("remote retention DELETE blocked local acceptance")
	}
	close(release)
	if e := <-done; e == nil {
		t.Fatal("lost DELETE acknowledgement was not retried")
	}
	s, _ := f.Status()
	if s.PendingRetentionDeletes == 0 || s.Volumes[0].RetentionError == "" {
		t.Fatal("retention failure/pending work missing from status")
	}
	// A referenced head must not be deleted until the older receipt's DELETE
	// has a confirmed result, even when the actual removal already happened.
	if _, e := r.NewObject(f.ctx, old.Root.Object); e != nil {
		t.Fatal("head deleted before receipt DELETE confirmation")
	}
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	r.deleteAfter = nil
	f = openTest(t, r, dir)
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if e := f.retain(testRoot, now); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, old.Root.Object)
	s, _ = f.Status()
	if s.PendingRetentionDeletes != 0 || s.Volumes[0].RetentionError != "" || version(t, r, testRoot) != 3 {
		t.Fatal("restart did not finish retention and preserve the new checkpoint")
	}
	r.safe(t)
}

func TestRetentionBatchBoundAndAutomaticResume(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	now := time.Now()
	for n := 1; n <= 66; n++ {
		publishAt(t, f, n, now.AddDate(0, -7, 0), "")
	}
	latest, latestKey := publishAt(t, f, 67, now, "")
	if e := f.retain(testRoot, now); e != nil {
		t.Fatal(e)
	}
	s, _ := f.Status()
	// 66 expired receipts + 66 root versions, with one reused header pinned.
	if s.PendingRetentionDeletes != 4 {
		t.Fatalf("retention did not stop at 128 deletes: %+v", s)
	}
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	f, e := Open(context.Background(), r, dir, []string{testRoot}, 20*time.Millisecond)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = f.Close() })
	deadline := time.Now().Add(5 * time.Second)
	for {
		s, _ = f.Status()
		if s.PendingRetentionDeletes == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background worker did not resume retention")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	for _, key := range []string{latestKey, latest.Root.Object, latest.Header.Object} {
		if _, e = r.NewObject(context.Background(), key); e != nil {
			t.Fatal("background retention removed latest head", e)
		}
	}
	r.safe(t)
}

func TestRetentionCorruptLatestFailsClosed(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	now := time.Now()
	_, oldKey := publishAt(t, f, 1, now.AddDate(0, -7, 0), "")
	c, _ := publishAt(t, f, 2, now, "")
	rawPut(t, r.Fs, c.Root.Object, []byte("corrupt"))
	if e := f.retain(testRoot, now); e == nil {
		t.Fatal("retention ignored corrupt authoritative head")
	}
	if _, e := r.NewObject(f.ctx, oldKey); e != nil {
		t.Fatal("retention deleted before validating latest", e)
	}
	for _, event := range r.events {
		if strings.HasPrefix(event, "DELETE ") {
			t.Fatal("retention mutated a corrupt backup")
		}
	}
}

func TestRetentionKeepsOldRootReusedByHeaderOnlyCheckpoint(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	now := time.Now()
	old, oldKey := publishAt(t, f, 1, now.AddDate(0, -7, 0), "old header")
	accept(t, f, header(testRoot), []byte("new header"))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if e := f.retain(testRoot, now); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, oldKey)
	assertMissing(t, r, old.Header.Object)
	if _, e := r.NewObject(f.ctx, old.Root.Object); e != nil {
		t.Fatal("header-only update lost its old root", e)
	}
	if version(t, r, testRoot) != 1 {
		t.Fatal("header-only checkpoint could not read retained root")
	}
	r.safe(t)
}

func TestAutomaticRetentionProgressesWhileCheckpointUploadFails(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	now := time.Now()
	old, oldKey := publishAt(t, f, 1, now.AddDate(0, -7, 0), "old")
	publishAt(t, f, 2, now, "new")
	accept(t, f, testRoot, tree(3))
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	var failing atomic.Bool
	failing.Store(true)
	r.before = func(ctx context.Context, key string) error {
		if strings.Contains(key, "/versions/root/") && failing.Load() {
			return errors.New("backend folder is full")
		}
		return nil
	}
	f, e := Open(context.Background(), r, dir, []string{testRoot}, 20*time.Millisecond)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = f.Close() })
	deadline := time.Now().Add(8 * time.Second)
	for {
		_, e = r.NewObject(f.ctx, oldKey)
		if errors.Is(e, fs.ErrorObjectNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed publication prevented expired checkpoint reclamation")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The active pair is not complete yet; the previous pair stays authoritative.
	if version(t, r, testRoot) != 2 {
		t.Fatal("failed upload changed the authoritative checkpoint")
	}
	failing.Store(false)
	for version(t, r, testRoot) != 3 {
		if time.Now().After(deadline) {
			t.Fatal("publication did not resume after retention")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, old.Root.Object)
	r.safe(t)
}

type retentionListProbe struct {
	*faultFs
	lists      atomic.Int64
	beforeList func(context.Context, string) error
}

func (r *retentionListProbe) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	r.lists.Add(1)
	if r.beforeList != nil {
		if e := r.beforeList(ctx, dir); e != nil {
			return nil, e
		}
	}
	return r.faultFs.List(ctx, dir)
}

func TestRetentionPlanBackoffSurvivesRestartAndAllowsPublication(t *testing.T) {
	r := &retentionListProbe{faultFs: newRemote(t)}
	seed(t, r.faultFs)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	now := time.Now()
	old, _ := publishAt(t, f, 1, now.AddDate(0, -7, 0), "")
	publishAt(t, f, 2, now, "")
	v, _ := f.state(testRoot)
	bad := internalBase(testRoot) + "/" + v.Stream + "/versions/root/malformed-name"
	rawPut(t, r, bad, []byte("unexpected metadata"))
	if e := f.retain(testRoot, now); e == nil {
		t.Fatal("malformed version did not fail cleanup planning")
	}
	state, _ := f.state(testRoot)
	if state.RetentionFailures != 1 || state.RetentionRetryAt.Before(now.Add(time.Minute)) {
		t.Fatal("failed plan did not set a delayed retry")
	}
	calls := r.lists.Load()
	for n := 0; n < 5; n++ {
		if e := f.retain(testRoot, state.RetentionRetryAt.Add(-time.Nanosecond)); e != nil {
			t.Fatal(e)
		}
	}
	if r.lists.Load() != calls {
		t.Fatal("backoff still listed the backend")
	}
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	f = openTest(t, r, dir)
	s, _ := f.Status()
	if s.Volumes[0].RetentionError == "" || !s.Volumes[0].RetentionRetryAt.Equal(state.RetentionRetryAt) || s.Volumes[0].RetentionFailures != 1 {
		t.Fatal("restart lost backoff/error visibility")
	}
	pack := testPrefix + "packs/while-retention-is-deferred"
	accept(t, f, pack, []byte("new data"))
	accept(t, f, testRoot, tree(3, pack))
	remove(t, f, testPrefix+"packs/old")
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, testPrefix+"packs/old")
	if version(t, r, testRoot) != 3 {
		t.Fatal("retention backoff blocked publication")
	}
	badObject, e := r.NewObject(f.ctx, bad)
	if e != nil {
		t.Fatal(e)
	}
	if e = badObject.Remove(f.ctx); e != nil {
		t.Fatal(e)
	}
	calls = r.lists.Load()
	if e = f.retain(testRoot, state.RetentionRetryAt.Add(-time.Nanosecond)); e != nil {
		t.Fatal(e)
	}
	if r.lists.Load() != calls {
		t.Fatal("restart bypassed the retry deadline")
	}
	if e = f.retain(testRoot, state.RetentionRetryAt); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, old.Root.Object)
	s, _ = f.Status()
	if s.PendingRetentionDeletes != 0 || s.Volumes[0].RetentionFailures != 0 || !s.Volumes[0].RetentionRetryAt.IsZero() || s.Volumes[0].RetentionError != "" {
		t.Fatal("successful plan did not clear backoff", s)
	}
	r.safe(t)
}

func TestRetentionPlanFailuresExponentiallyBackOffToOneHour(t *testing.T) {
	r := &retentionListProbe{faultFs: newRemote(t)}
	seed(t, r.faultFs)
	f := openTest(t, r, t.TempDir())
	now := time.Now()
	publishAt(t, f, 1, now, "")
	v, _ := f.state(testRoot)
	rawPut(t, r, internalBase(testRoot)+"/"+v.Stream+"/versions/root/bad-name", []byte("unexpected"))
	for i, delay := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 32 * time.Minute, time.Hour, time.Hour} {
		started := time.Now()
		if e := f.retain(testRoot, now); e == nil {
			t.Fatal("failed plan unexpectedly succeeded")
		}
		v, _ = f.state(testRoot)
		if got := v.RetentionRetryAt.Sub(now); got < delay || got > delay+time.Since(started)+time.Second {
			t.Fatalf("failure %d: retry delay=%v, want %v plus elapsed scan time", i+1, got, delay)
		}
		calls := r.lists.Load()
		if e := f.retain(testRoot, v.RetentionRetryAt.Add(-time.Nanosecond)); e != nil {
			t.Fatal(e)
		}
		if r.lists.Load() != calls {
			t.Fatal("retry deadline did not suppress LIST")
		}
		now = v.RetentionRetryAt
	}
	r.safe(t)
}

func TestRetentionRetryStartsAfterSlowScanAndAllowsForegroundAcceptance(t *testing.T) {
	r := &retentionListProbe{faultFs: newRemote(t)}
	seed(t, r.faultFs)
	f := openTest(t, r, t.TempDir())
	now := time.Now()
	publishAt(t, f, 1, now, "")
	entered, release := make(chan struct{}), make(chan struct{})
	r.beforeList = func(ctx context.Context, dir string) error {
		if strings.HasSuffix(dir, "/versions/root") {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return errors.New("slow retention LIST failed")
		}
		return nil
	}
	now = time.Now()
	done := make(chan error, 1)
	go func() { done <- f.retain(testRoot, now) }()
	<-entered
	accepted := make(chan error, 1)
	go func() { _, e := tryAccept(f, testRoot, tree(2)); accepted <- e }()
	select {
	case e := <-accepted:
		if e != nil {
			close(release)
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("retention LIST held the foreground journal lock")
	}
	time.Sleep(150 * time.Millisecond)
	close(release)
	if e := <-done; e == nil {
		t.Fatal("slow plan unexpectedly succeeded")
	}
	v, _ := f.state(testRoot)
	if v.RetentionRetryAt.Sub(now) < time.Minute+150*time.Millisecond {
		t.Fatal("backoff started at scan start instead of failure completion")
	}
	if v.Latest <= v.Committed {
		t.Fatal("failure handling lost the concurrent foreground head")
	}
	r.beforeList = nil
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if version(t, r, testRoot) != 2 {
		t.Fatal("foreground head did not publish after failed scan")
	}
	r.safe(t)
}
