package ordered

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	fsobject "github.com/rclone/rclone/fs/object"
)

const testRoot = "bucket/volume/namespace/root"
const testPrefix = "bucket/volume/"

type testTree struct {
	Version int
	Refs    []string
}

func tree(n int, refs ...string) []byte { p, _ := json.Marshal(testTree{n, refs}); return p }

var tempNumber atomic.Uint64

// The fault backend checks the reachable remote graph after EACH mutation.
// Its lock provides a point-in-time observation rather than racing a live
// recovery reader against a later root publication and eligible GC deletion.
type faultFs struct {
	fs.Fs
	mu          sync.Mutex
	roots       []string
	events      []string
	violations  []string
	before      func(context.Context, string) error
	after       func(string) error
	deleteAfter func(string) error
}

func newRemote(t *testing.T) *faultFs {
	t.Helper()
	base, e := memory.NewFs(context.Background(), "ordered-test", fmt.Sprintf("fixture-%d", tempNumber.Add(1)), configmap.Simple{})
	if e != nil {
		t.Fatal(e)
	}
	return &faultFs{Fs: base, roots: []string{testRoot}}
}
func (f *faultFs) Features() *fs.Features { x := *f.Fs.Features(); x.IsLocal = false; return &x }
func (f *faultFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, opts ...fs.OpenOption) (fs.Object, error) {
	if f.before != nil {
		if e := f.before(ctx, src.Remote()); e != nil {
			return nil, e
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	o, e := f.Fs.Put(ctx, in, src, opts...)
	if e != nil {
		return nil, e
	}
	f.events = append(f.events, "PUT "+src.Remote())
	f.check()
	if f.after != nil {
		if e = f.after(src.Remote()); e != nil {
			return nil, e
		}
	}
	return &faultObject{o, f}, nil
}
func (f *faultFs) NewObject(ctx context.Context, key string) (fs.Object, error) {
	o, e := f.Fs.NewObject(ctx, key)
	if e != nil {
		return nil, e
	}
	return &faultObject{o, f}, nil
}

type faultObject struct {
	fs.Object
	owner *faultFs
}

func (o *faultObject) Remove(ctx context.Context) error {
	o.owner.mu.Lock()
	defer o.owner.mu.Unlock()
	e := o.Object.Remove(ctx)
	if e == nil {
		o.owner.events = append(o.owner.events, "DELETE "+o.Remote())
		o.owner.check()
		if o.owner.deleteAfter != nil {
			return o.owner.deleteAfter(o.Remote())
		}
	}
	return e
}
func publishedHead(remote fs.Fs, root, key string) ([]byte, error) {
	c, e := LatestCheckpoint(context.Background(), remote, root)
	if e == nil {
		ref := c.Root
		if key == header(root) {
			ref = c.Header
		}
		return ReadHead(context.Background(), remote, ref)
	}
	if !errors.Is(e, ErrNoCheckpoint) {
		return nil, e
	}
	o, e := remote.NewObject(context.Background(), key)
	if e != nil {
		return nil, e
	}
	return read(o)
}
func (f *faultFs) check() {
	for _, root := range f.roots {
		p, e := publishedHead(f.Fs, root, root)
		if errors.Is(e, fs.ErrorObjectNotFound) {
			continue
		}
		if e != nil {
			f.violations = append(f.violations, e.Error())
			continue
		}
		var x testTree
		if e = json.Unmarshal(p, &x); e != nil {
			f.violations = append(f.violations, e.Error())
			continue
		}
		if _, e = publishedHead(f.Fs, root, header(root)); e != nil {
			f.violations = append(f.violations, "missing header")
		}
		for _, key := range x.Refs {
			if _, e = f.Fs.NewObject(context.Background(), key); e != nil {
				f.violations = append(f.violations, fmt.Sprintf("root %d references missing %s", x.Version, key))
			}
		}
	}
}
func (f *faultFs) safe(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.violations) > 0 {
		t.Fatalf("remote copy became inconsistent: %v", f.violations)
	}
}
func read(o fs.Object) ([]byte, error) {
	in, e := o.Open(context.Background())
	if e != nil {
		return nil, e
	}
	defer in.Close()
	return io.ReadAll(in)
}
func rawPut(t *testing.T, f fs.Fs, key string, p []byte) {
	t.Helper()
	_, e := f.Put(context.Background(), bytes.NewReader(p), fsobject.NewStaticObjectInfo(key, time.Now(), int64(len(p)), true, nil, f))
	if e != nil {
		t.Fatal(e)
	}
}
func seed(t *testing.T, f *faultFs) {
	rawPut(t, f.Fs, header(testRoot), []byte("immutable header"))
	rawPut(t, f.Fs, testPrefix+"packs/old", []byte("old"))
	rawPut(t, f.Fs, testRoot, tree(0, testPrefix+"packs/old"))
}
func openTest(t *testing.T, remote fs.Fs, dir string, roots ...string) *Fs {
	t.Helper()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	if len(roots) == 0 {
		roots = []string{testRoot}
	}
	f, e := Open(context.Background(), remote, dir, roots, time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}
func accept(t *testing.T, f *Fs, key string, p []byte) fs.Object {
	t.Helper()
	o, e := tryAccept(f, key, p)
	if e != nil {
		t.Fatal(e)
	}
	return o
}
func tryAccept(f *Fs, key string, p []byte) (fs.Object, error) {
	tmp := path.Join(path.Dir(key), fmt.Sprintf(".rclone_temp_put_%d", tempNumber.Add(1)))
	o, e := f.Put(context.Background(), bytes.NewReader(p), fsobject.NewStaticObjectInfo(tmp, time.Now(), int64(len(p)), true, nil, f))
	if e != nil {
		return nil, e
	}
	return f.AtomicReplace(context.Background(), o, key)
}
func remove(t *testing.T, f *Fs, key string) {
	t.Helper()
	o, e := f.NewObject(context.Background(), key)
	if e == nil {
		e = o.Remove(context.Background())
	}
	if e != nil {
		t.Fatal(e)
	}
}
func version(t *testing.T, f fs.Fs, root string) int {
	t.Helper()
	var p []byte
	var e error
	if _, local := f.(*Fs); local {
		var o fs.Object
		o, e = f.NewObject(context.Background(), root)
		if e == nil {
			p, e = read(o)
		}
	} else {
		p, e = publishedHead(f, root, root)
	}
	if e != nil {
		t.Fatal(e)
	}
	var x testTree
	if e = json.Unmarshal(p, &x); e != nil {
		t.Fatal(e)
	}
	return x.Version
}
func assertMissing(t *testing.T, f fs.Fs, key string) {
	t.Helper()
	_, e := f.NewObject(context.Background(), key)
	if !errors.Is(e, fs.ErrorObjectNotFound) {
		t.Fatalf("expected missing %s, got %v", key, e)
	}
}

func TestDataFailureRestartAndDeleteOrdering(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	key := testPrefix + "packs/new"
	accept(t, f, key, []byte("new"))
	accept(t, f, testRoot, tree(1, key))
	remove(t, f, testPrefix+"packs/old")
	r.before = func(_ context.Context, k string) error {
		if k == key {
			return errors.New("injected data failure")
		}
		return nil
	}
	if e := f.advance(testRoot); e == nil {
		t.Fatal("expected upload failure")
	}
	if version(t, r, testRoot) != 0 {
		t.Fatal("root passed failed dependency")
	}
	r.safe(t)
	assertMissing(t, f, testPrefix+"packs/old")
	es, e := f.List(context.Background(), testPrefix+"packs")
	if e != nil {
		t.Fatal(e)
	}
	for _, entry := range es {
		if strings.HasSuffix(entry.Remote(), "/old") {
			t.Fatal("tombstone resurrected in LIST")
		}
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	r.before = nil
	f = openTest(t, r, dir)
	assertMissing(t, f, testPrefix+"packs/old")
	if e = f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if version(t, r, testRoot) != 1 {
		t.Fatal("checkpoint not resumed")
	}
	assertMissing(t, r, testPrefix+"packs/old")
	r.safe(t)
}

func TestFrozenCheckpointKeepsNewWritesAndPendingPut(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	p1 := testPrefix + "packs/one"
	p2 := testPrefix + "packs/two"
	accept(t, f, p1, []byte("one"))
	accept(t, f, testRoot, tree(1, p1))
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.before = func(ctx context.Context, key string) error {
		if key == p1 {
			once.Do(func() { close(started) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- f.advance(testRoot) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("data upload never started")
	}
	accept(t, f, p2, []byte("two"))
	accept(t, f, testRoot, tree(2, p2))
	remove(t, f, p1)
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if version(t, r, testRoot) != 1 {
		t.Fatal("frozen root was replaced by newer local bytes")
	}
	if version(t, f, testRoot) != 2 {
		t.Fatal("local root did not stay ahead")
	}
	if _, e := r.NewObject(context.Background(), p1); e != nil {
		t.Fatal("pending DELETE cancelled a required PUT")
	}
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if version(t, r, testRoot) != 2 {
		t.Fatal("concurrent Latest update was lost")
	}
	assertMissing(t, r, p1)
	r.safe(t)
}

func TestLostCompletionAckAndLateOldReceiptCannotRollback(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	key := testPrefix + "packs/new"
	accept(t, f, key, []byte("new"))
	accept(t, f, testRoot, tree(1, key))
	remove(t, f, testPrefix+"packs/old")
	r.after = func(key string) error {
		if strings.Contains(key, "/commits/") {
			return errors.New("completion response lost")
		}
		return nil
	}
	if e := f.advance(testRoot); e == nil {
		t.Fatal("expected lost acknowledgement")
	}
	old, e := LatestCheckpoint(context.Background(), r, testRoot)
	if e != nil {
		t.Fatal(e)
	}
	v, _ := f.state(testRoot)
	oldKey := completionKey(v)
	oldObject, e := r.Fs.NewObject(context.Background(), oldKey)
	if e != nil {
		t.Fatal(e)
	}
	oldBytes, e := read(oldObject)
	if e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	r.after = nil
	f = openTest(t, r, dir)
	if e = f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, testPrefix+"packs/old")
	accept(t, f, testRoot, tree(2))
	remove(t, f, key)
	if e = f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, key)
	// A late request addresses its immutable OLD receipt and head objects only.
	rawPut(t, r, oldKey, oldBytes)
	if version(t, r, testRoot) != 2 {
		t.Fatal("old receipt rolled back selection")
	}
	selected, e := LatestCheckpoint(context.Background(), r, testRoot)
	if e != nil || selected.Sequence <= old.Sequence {
		t.Fatal("greatest sequence not selected", e)
	}
	status, e := f.Status()
	if e != nil || status.PendingDeletes != 0 {
		t.Fatal("reclamation did not resume", e, status)
	}
	r.safe(t)
}

func TestFrozenPairSurvivesHeaderAndRootUpdates(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	accept(t, f, testRoot, tree(1))
	accept(t, f, header(testRoot), []byte("header-one"))
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.before = func(ctx context.Context, key string) error {
		if strings.Contains(key, "/versions/root/") {
			once.Do(func() { close(started) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- f.advance(testRoot) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("version upload not reached")
	}
	accept(t, f, header(testRoot), []byte("header-two"))
	accept(t, f, testRoot, tree(2))
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	body, e := publishedHead(r, testRoot, header(testRoot))
	if e != nil || string(body) != "header-one" || version(t, r, testRoot) != 1 {
		t.Fatal("mixed checkpoint pair", e, string(body))
	}
	r.before = nil
	if e = f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	body, e = publishedHead(r, testRoot, header(testRoot))
	if e != nil || string(body) != "header-two" || version(t, r, testRoot) != 2 {
		t.Fatal("new pair not published", e)
	}
	r.safe(t)
}

func TestDeleteLostAcknowledgementIsIdempotentAndTombstoneSurvives(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	accept(t, f, testRoot, tree(1))
	remove(t, f, testPrefix+"packs/old")
	r.deleteAfter = func(string) error { return errors.New("DELETE response lost") }
	if e := f.advance(testRoot); e == nil {
		t.Fatal("expected DELETE error")
	}
	r.safe(t)
	_ = f.Close()
	r.deleteAfter = nil
	f = openTest(t, r, dir)
	assertMissing(t, f, testPrefix+"packs/old")
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	s, e := f.Status()
	if e != nil || s.PendingDeletes != 0 {
		t.Fatalf("delete retry not completed: %+v %v", s, e)
	}
}

func TestHeaderInitializationAndImmutableUUIDs(t *testing.T) {
	r := newRemote(t)
	f := openTest(t, r, t.TempDir())
	accept(t, f, testRoot, tree(1))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, testRoot)
	accept(t, f, header(testRoot), []byte("header"))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if version(t, r, testRoot) != 1 {
		t.Fatal("initial header did not close the checkpoint")
	}
	r.safe(t)
	accept(t, f, header(testRoot), []byte("another header"))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if body, e := publishedHead(r, testRoot, header(testRoot)); e != nil || string(body) != "another header" {
		t.Fatal("header-only update not published", e)
	}
	p := testPrefix + "packs/key"
	accept(t, f, p, []byte("a"))
	if _, e := tryAccept(f, p, []byte("b")); e == nil {
		t.Fatal("immutable replacement accepted")
	}
	remove(t, f, p)
	if _, e := tryAccept(f, p, []byte("a")); e == nil {
		t.Fatal("UUID reuse accepted")
	}
}

func TestIndependentVolumeCanProgressPastFailedVolume(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	second := "bucket/other/namespace/root"
	r.roots = append(r.roots, second)
	rawPut(t, r.Fs, header(second), []byte("header"))
	f := openTest(t, r, t.TempDir(), testRoot, second)
	bad := testPrefix + "packs/bad"
	good := "bucket/other/packs/good"
	accept(t, f, bad, []byte("bad"))
	accept(t, f, testRoot, tree(1, bad))
	accept(t, f, good, []byte("good"))
	accept(t, f, second, tree(1, good))
	r.before = func(_ context.Context, key string) error {
		if key == bad {
			return errors.New("blocked volume")
		}
		return nil
	}
	if e := f.advance(testRoot); e == nil {
		t.Fatal("expected failure")
	}
	if e := f.advance(second); e != nil {
		t.Fatal(e)
	}
	if version(t, r, second) != 1 {
		t.Fatal("unrelated volume blocked")
	}
	r.safe(t)
}

func TestCorruptQueueBlobCannotBecomeRemoteDependency(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	p := testPrefix + "packs/corrupt"
	o := accept(t, f, p, []byte("good")).(*object)
	accept(t, f, testRoot, tree(1, p))
	remove(t, f, testPrefix+"packs/old")
	if e := os.WriteFile(filepath.Join(f.dir, "blobs", o.r.Blob), []byte("evil"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := f.advance(testRoot); e == nil {
		t.Fatal("corrupt blob published")
	}
	if version(t, r, testRoot) != 0 {
		t.Fatal("root crossed corrupt dependency")
	}
	r.safe(t)
}

func TestCompletionFailureDoesNotReleaseDelete(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	accept(t, f, testRoot, tree(1))
	remove(t, f, testPrefix+"packs/old")
	r.before = func(_ context.Context, k string) error {
		if strings.Contains(k, "/commits/") {
			return errors.New("provider unavailable")
		}
		return nil
	}
	if e := f.advance(testRoot); e == nil {
		t.Fatal("expected rejection")
	}
	if version(t, r, testRoot) != 0 {
		t.Fatal("uncompleted heads became visible")
	}
	if _, e := r.NewObject(context.Background(), testPrefix+"packs/old"); e != nil {
		t.Fatal("DELETE passed missing receipt")
	}
	r.before = nil
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, testPrefix+"packs/old")
	r.safe(t)
}

func TestOrderedCrashHelper(t *testing.T) {
	dir := os.Getenv("ORDERED_CRASH_HELPER")
	if dir == "" {
		t.Skip("subprocess only")
	}
	base, e := local.NewFs(context.Background(), "local", filepath.Join(dir, "remote"), configmap.Simple{})
	if e != nil {
		t.Fatal(e)
	}
	r := &faultFs{Fs: base, roots: []string{testRoot}}
	f := openTest(t, r, filepath.Join(dir, "queue"))
	key := testPrefix + "packs/new"
	accept(t, f, key, []byte("new"))
	accept(t, f, testRoot, tree(1, key))
	remove(t, f, testPrefix+"packs/old")
	r.before = func(ctx context.Context, k string) error {
		if strings.Contains(k, "/commits/") {
			if e := os.WriteFile(filepath.Join(dir, "inflight"), []byte("root"), 0600); e != nil {
				return e
			}
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
}

func TestProcessKillDuringCompletionResumesAndReclaims(t *testing.T) {
	dir := t.TempDir()
	if e := os.Mkdir(filepath.Join(dir, "queue"), 0700); e != nil {
		t.Fatal(e)
	}
	base, e := local.NewFs(context.Background(), "local", filepath.Join(dir, "remote"), configmap.Simple{})
	if e != nil {
		t.Fatal(e)
	}
	r := &faultFs{Fs: base, roots: []string{testRoot}}
	seed(t, r)
	cmd := exec.Command(os.Args[0], "-test.run=^TestOrderedCrashHelper$")
	cmd.Env = append(os.Environ(), "ORDERED_CRASH_HELPER="+dir)
	var logs bytes.Buffer
	cmd.Stdout = &logs
	cmd.Stderr = &logs
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() { _ = cmd.Process.Kill() }()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, e = os.Stat(filepath.Join(dir, "inflight")); e == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("child did not reach root publication: %s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if e = cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	_ = cmd.Wait()
	if version(t, base, testRoot) != 0 {
		t.Fatal("blocked root unexpectedly published")
	}
	f := openTest(t, base, filepath.Join(dir, "queue"))
	if e = f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	if version(t, base, testRoot) != 1 {
		t.Fatal("root checkpoint did not resume")
	}
	s, e := f.Status()
	if e != nil || s.PendingDeletes != 0 {
		t.Fatalf("SIGKILL lost root uncertainty marker: %+v %v", s, e)
	}
	assertMissing(t, base, testPrefix+"packs/old")
}

func TestDirectoryIdentitySurvivesRestartAndRejectsDuplicate(t *testing.T) {
	r := newRemote(t)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	calls := 0
	reserve := func() (string, error) { calls++; return fmt.Sprintf("folder-%d", calls), nil }
	first, e := f.directoryID("parent", "pages", "", reserve)
	if e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	f = openTest(t, r, dir)
	next, e := f.directoryID("parent", "pages", "", reserve)
	if e != nil || first != next || calls != 1 {
		t.Fatalf("retry changed directory identity: %q %q %d %v", first, next, calls, e)
	}
	if _, e = f.directoryID("parent", "pages", "duplicate-folder", reserve); e == nil {
		t.Fatal("accepted duplicate directory")
	}
	adopted, e := f.directoryID("parent", "objects", "existing-folder", reserve)
	if e != nil || adopted != "existing-folder" || calls != 1 {
		t.Fatalf("could not adopt existing folder: %q %v", adopted, e)
	}
}

type idRemote struct {
	*faultFs
	allocated int
}

func (r *idRemote) ReserveOrderedID(context.Context) (string, error) {
	r.allocated++
	return fmt.Sprintf("file-%d", r.allocated), nil
}

func TestProviderIdentitiesAreStablePerPhysicalVersion(t *testing.T) {
	r := &idRemote{faultFs: newRemote(t)}
	seed(t, r.faultFs)
	dir := t.TempDir()
	f := openTest(t, r, dir)
	physical := record{Key: testPrefix + "packs/stable"}
	first, e := f.providerID(physical)
	if e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	f = openTest(t, r, dir)
	retry, e := f.providerID(physical)
	if e != nil || retry.RemoteID != first.RemoteID || r.allocated != 1 {
		t.Fatal("retry changed identity", e)
	}
	other, e := f.providerID(record{Key: physical.Key + "-new-version"})
	if e != nil || other.RemoteID == first.RemoteID {
		t.Fatal("different versions reused provider ID", e)
	}
}

func TestLostJournalRefusesExistingStreamAndExportIsComplete(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	accept(t, f, testRoot, tree(1))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	dir := t.TempDir()
	_ = os.Chmod(dir, 0700)
	if other, e := Open(context.Background(), r, dir, []string{testRoot}, time.Hour); e == nil {
		_ = other.Close()
		t.Fatal("new journal reused an existing stream")
	}
	output := filepath.Join(t.TempDir(), "heads")
	if _, e := ExportHeads(context.Background(), r, testRoot, output); e != nil {
		t.Fatal(e)
	}
	p, e := os.ReadFile(filepath.Join(output, testRoot))
	if e != nil || !bytes.Equal(p, tree(1)) {
		t.Fatal("export root mismatch", e)
	}
	if _, e = ExportHeads(context.Background(), r, testRoot, output); e == nil {
		t.Fatal("export overwrote existing output")
	}
	entries, e := f.List(context.Background(), strings.TrimSuffix(testPrefix, "/"))
	if e != nil {
		t.Fatal(e)
	}
	for _, entry := range entries {
		if f.internal(entry.Remote()) {
			t.Fatal("internal metadata leaked into S3 LIST")
		}
	}
}

func TestGreatestMalformedReceiptFailsClosed(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	accept(t, f, testRoot, tree(1))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	v, _ := f.state(testRoot)
	v.Active = v.Committed + 100
	rawPut(t, r.Fs, completionKey(v), []byte("truncated"))
	if _, e := LatestCheckpoint(context.Background(), r, testRoot); e == nil {
		t.Fatal("corrupt greatest receipt fell back to old tree")
	}
}
