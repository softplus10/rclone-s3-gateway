// Package orderedpublication carries ordered upload identities and narrowly
// scoped cleanup hooks into backends. Ordinary rclone operations are unchanged.
package orderedpublication

import (
	"context"
	"errors"
)

type key struct{}
type idKey struct{}
type cleanupKey struct{}

// MetadataCleanup requests permanent removal of expired internal checkpoint
// files, not ordinary filesystem objects. The backend must check the path too.
func MetadataCleanup(ctx context.Context) context.Context {
	return context.WithValue(ctx, cleanupKey{}, true)
}
func IsMetadataCleanup(ctx context.Context) bool {
	value, _ := ctx.Value(cleanupKey{}).(bool)
	return value
}

func CreateID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, idKey{}, id)
}
func ID(ctx context.Context) string { id, _ := ctx.Value(idKey{}).(string); return id }

func Root(ctx context.Context, uncertain func() error) context.Context {
	return context.WithValue(ctx, key{}, uncertain)
}
func IsRoot(ctx context.Context) bool { _, ok := ctx.Value(key{}).(func() error); return ok }
func Uncertain(ctx context.Context) error {
	if fn, ok := ctx.Value(key{}).(func() error); ok {
		return fn()
	}
	return nil
}

type rejection struct{ error }

func (e rejection) Unwrap() error { return e.error }
func Rejected(err error) error    { return rejection{err} }
func IsRejected(err error) bool   { var r rejection; return errors.As(err, &r) }

// DirectoryIdentity fixes a parent/name to one provider ID before create starts.
// existing is nonempty when lookup already found a folder. reserve is called
// only if this journal has never assigned that directory an identity.
type DirectoryIdentity func(parent, name, existing string, reserve func() (string, error)) (string, error)
type directoryKey struct{}

func Directories(ctx context.Context, hook DirectoryIdentity) context.Context {
	return context.WithValue(ctx, directoryKey{}, hook)
}
func Directory(ctx context.Context, parent, name, existing string, reserve func() (string, error)) (string, error) {
	if hook, ok := ctx.Value(directoryKey{}).(DirectoryIdentity); ok {
		return hook(parent, name, existing, reserve)
	}
	return existing, nil
}
