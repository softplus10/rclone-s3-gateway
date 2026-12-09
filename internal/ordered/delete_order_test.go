package ordered

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestDeleteAfterLatestHeadWaitsForItsPutAcrossRestart(t *testing.T) {
	for _, failure := range []string{"queued", "put-ack", "completion-ack", "delete-ack"} {
		t.Run(failure, func(t *testing.T) {
			r := newRemote(t)
			seed(t, r)
			dir := t.TempDir()
			f := openTest(t, r, dir)
			accept(t, f, testRoot, tree(1))
			if e := f.advance(testRoot); e != nil {
				t.Fatal(e)
			}
			key := testPrefix + "packs/deleted-before-next-root"
			accept(t, f, key, []byte("prepared but never referenced"))
			remove(t, f, key)
			if e := f.advance(testRoot); e != nil {
				t.Fatal(e)
			}
			s, _ := f.Status()
			if s.PendingPuts != 1 || s.PendingDeletes != 1 {
				t.Fatalf("DELETE ran before the pending PUT: %+v", s)
			}
			assertMissing(t, r, key)
			if e := f.Close(); e != nil {
				t.Fatal(e)
			}
			f = openTest(t, r, dir)
			if e := f.advance(testRoot); e != nil {
				t.Fatal(e)
			}
			s, _ = f.Status()
			if s.PendingDeletes != 1 {
				t.Fatal("restart lost the PUT dependency")
			}
			accept(t, f, testRoot, tree(2))
			injected := false
			r.after = func(k string) error {
				if !injected && ((failure == "put-ack" && k == key) || (failure == "completion-ack" && strings.Contains(k, "/commits/"))) {
					injected = true
					return errors.New("upload applied but acknowledgement lost")
				}
				return nil
			}
			r.deleteAfter = func(k string) error {
				if !injected && failure == "delete-ack" && k == key {
					injected = true
					return errors.New("DELETE applied but acknowledgement lost")
				}
				return nil
			}
			e := f.advance(testRoot)
			if failure == "queued" {
				if e != nil {
					t.Fatal(e)
				}
			} else if e == nil || !injected {
				t.Fatal("did not reach the requested failure boundary", e)
			}
			if e = f.Close(); e != nil {
				t.Fatal(e)
			}
			r.after, r.deleteAfter = nil, nil
			f = openTest(t, r, dir)
			if e = f.advance(testRoot); e != nil {
				t.Fatal(e)
			}
			assertMissing(t, r, key)
			assertMissing(t, f, key)
			s, _ = f.Status()
			if s.PendingPuts != 0 || s.PendingDeletes != 0 || version(t, r, testRoot) != 2 {
				t.Fatalf("restart left leaked objects or pending work: %+v", s)
			}
			r.safe(t)
		})
	}
}

func TestDeleteAcceptedDuringPutUploadRemainsAfterCheckpoint(t *testing.T) {
	r := newRemote(t)
	seed(t, r)
	f := openTest(t, r, t.TempDir())
	accept(t, f, testRoot, tree(1))
	if e := f.advance(testRoot); e != nil {
		t.Fatal(e)
	}
	key := testPrefix + "packs/inflight"
	accept(t, f, key, []byte("prepared"))
	accept(t, f, testRoot, tree(2))
	entered, release := make(chan struct{}), make(chan struct{})
	r.before = func(ctx context.Context, k string) error {
		if k == key {
			close(entered)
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
	<-entered
	remove(t, f, key)
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	assertMissing(t, r, key)
	assertMissing(t, f, key)
	if version(t, r, testRoot) != 2 {
		t.Fatal("concurrent DELETE disrupted checkpoint publication")
	}
	r.safe(t)
}
