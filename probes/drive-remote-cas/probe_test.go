// This opt-in live probe is copied into a pinned rclone backend/drive checkout.
// It calls Fs.Put/Object.Update, not a hand-written replacement upload.
package drive

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
	"github.com/rclone/rclone/fs/fshttp"
	fsobject "github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/lib/orderedpublication"
	"golang.org/x/oauth2"
	drivev2 "google.golang.org/api/drive/v2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

type casOperationKey struct{}
type casOperation struct {
	Label, ID, Match string
	Gate             <-chan struct{}
	Started          chan struct{}
	once             sync.Once
	mu               sync.Mutex
	Requests         []casWire
}
type casWire struct {
	Method         string `json:"method"`
	UploadType     string `json:"upload_type"`
	Route          string `json:"route"`
	IfMatchPresent bool   `json:"if_match_present"`
	IfMatchExact   bool   `json:"if_match_exact"`
	Status         int    `json:"status"`
	TransportError bool   `json:"transport_error"`
}

func (o *casOperation) isWrite(r *http.Request) bool {
	return strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") && (r.Method == "PATCH" || r.Method == "POST")
}

type casTransport struct{ next http.RoundTripper }

func (tr *casTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	op, _ := r.Context().Value(casOperationKey{}).(*casOperation)
	if op == nil || !op.isWrite(r) {
		return tr.next.RoundTrip(r)
	}
	if op.Started != nil {
		op.once.Do(func() { close(op.Started) })
	}
	if op.Gate != nil {
		select {
		case <-op.Gate:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}
	response, err := tr.next.RoundTrip(r)
	wire := casWire{Method: r.Method, UploadType: r.URL.Query().Get("uploadType"), Route: strings.ReplaceAll(r.URL.Path, op.ID, "{fileId}"), TransportError: err != nil}
	if response != nil {
		wire.Status = response.StatusCode
		// The actual request after OAuth and rclone's request filter, not an assumed header.
		if response.Request != nil {
			wire.IfMatchPresent = response.Request.Header.Get("If-Match") != ""
			wire.IfMatchExact = response.Request.Header.Get("If-Match") == op.Match
		}
	}
	op.mu.Lock()
	op.Requests = append(op.Requests, wire)
	op.mu.Unlock()
	return response, err
}

type casState struct {
	Bytes   []byte
	Tags    map[string]string
	Version int64
}
type casUpdate struct {
	Label     string    `json:"operation"`
	Status    int       `json:"status"`
	Accepted  bool      `json:"accepted"`
	APIReason string    `json:"api_reason,omitempty"`
	Wire      []casWire `json:"wire"`
}
type casCase struct {
	ValidatorChanged bool        `json:"provider_validator_changed,omitempty"`
	VersionIncreased bool        `json:"provider_version_increased,omitempty"`
	NewerObserved    bool        `json:"newer_bytes_observed_before_delayed_dispatch,omitempty"`
	Name             string      `json:"name"`
	Validator        string      `json:"validator,omitempty"`
	Writes           []casUpdate `json:"writes"`
	Preserved        bool        `json:"latest_bytes_preserved"`
	Guarded          bool        `json:"stale_write_rejected"`
	FinalMatches     string      `json:"final_matches,omitempty"`
}
type casObjectReport struct {
	Key              string    `json:"key"`
	Bytes            int       `json:"payload_bytes"`
	ValidatorSources []string  `json:"strong_validator_sources"`
	Cases            []casCase `json:"cases"`
	CAS              bool      `json:"cas_verified"`
}
type casLiveReport struct {
	Fixture      string            `json:"fixture"`
	Scope        string            `json:"scope"`
	UploadCutoff int64             `json:"upload_cutoff_bytes"`
	Objects      []casObjectReport `json:"objects"`
	Cleanup      bool              `json:"owned_fixture_deleted"`
	Completed    bool              `json:"probe_completed"`
	CAS          bool              `json:"root_and_header_cas_verified"`
}

func casPayload(label string, size int) []byte {
	p := bytes.Repeat([]byte(label+"|"), size/len(label)+2)
	return p[:size]
}
func casObjectState(ctx context.Context, f *Fs, id string) (casState, error) {
	s := casState{Tags: map[string]string{}}
	meta, e := f.getFile(ctx, id, partialFields)
	if e != nil {
		return s, e
	}
	if tag := meta.ServerResponse.Header.Get("ETag"); tag != "" {
		s.Tags["rclone_partial_metadata"] = tag
	}
	detail, e := f.getFile(ctx, id, "id,name,version,md5Checksum,headRevisionId")
	if e != nil {
		return s, e
	}
	s.Version = detail.Version
	if f.v2Svc != nil {
		legacy, err := f.v2Svc.Files.Get(id).Fields("id,etag,version,md5Checksum").SupportsAllDrives(true).Context(ctx).Do()
		if err != nil {
			return s, err
		}
		if legacy.Etag != "" {
			s.Tags["v2_resource_etag"] = legacy.Etag
		}
		if tag := legacy.ServerResponse.Header.Get("ETag"); tag != "" {
			s.Tags["v2_metadata_http"] = tag
		}
	}
	if tag := detail.ServerResponse.Header.Get("ETag"); tag != "" {
		s.Tags["metadata_with_version"] = tag
	}
	response, e := f.svc.Files.Get(id).SupportsAllDrives(true).Context(ctx).Download()
	if e != nil {
		return s, e
	}
	defer response.Body.Close()
	s.Bytes, e = io.ReadAll(response.Body)
	if e != nil {
		return s, e
	}
	if tag := response.Header.Get("ETag"); tag != "" {
		s.Tags["media_download"] = tag
	}
	sum := md5.Sum(s.Bytes)
	if detail.Md5Checksum != hex.EncodeToString(sum[:]) {
		return s, errors.New("readback did not match its metadata checksum")
	}
	return s, nil
}
func casPut(ctx context.Context, f *Fs, key, id string, p []byte, match string, gate <-chan struct{}, started chan struct{}, label string) casUpdate {
	op := &casOperation{Label: label, ID: id, Match: match, Gate: gate, Started: started}
	ctx = context.WithValue(ctx, casOperationKey{}, op)
	ctx = orderedpublication.CreateID(ctx, id)
	if strings.HasSuffix(key, "/namespace/root") {
		ctx = orderedpublication.Root(ctx, func() error { return nil })
	}
	_, err := f.Put(ctx, bytes.NewReader(p), fsobject.NewStaticObjectInfo(key, time.Now(), int64(len(p)), true, nil, f))
	out := casUpdate{Label: label, Accepted: err == nil}
	op.mu.Lock()
	out.Wire = append(out.Wire, op.Requests...)
	op.mu.Unlock()
	for _, wire := range out.Wire {
		out.Status = wire.Status
	}
	var api *googleapi.Error
	if errors.As(err, &api) {
		out.Status = api.Code
		if len(api.Errors) > 0 {
			out.APIReason = api.Errors[0].Reason
		}
	}
	return out
}
func casWait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(45 * time.Second):
		t.Fatal("request did not reach the upload transport gate")
	}
}
func casRead(t *testing.T, ctx context.Context, f *Fs, id string) casState {
	t.Helper()
	s, e := casObjectState(ctx, f, id)
	if e != nil {
		t.Fatal(e)
	}
	return s
}
func casMustWrite(t *testing.T, r casUpdate) {
	t.Helper()
	if !r.Accepted {
		t.Fatalf("control upload failed (status %d, reason %s)", r.Status, r.APIReason)
	}
}
func casRunObject(t *testing.T, ctx context.Context, f *Fs, key string, size int) casObjectReport {
	t.Helper()
	out := casObjectReport{Key: key, Bytes: size, ValidatorSources: []string{}}
	id, e := f.ReserveOrderedID(ctx)
	if e != nil {
		t.Fatal(e)
	}
	casMustWrite(t, casPut(ctx, f, key, id, casPayload("initial", size), "", nil, nil, "seed"))
	baseline := casRead(t, ctx, f, id)
	for _, source := range []string{"rclone_partial_metadata", "metadata_with_version", "media_download", "v2_resource_etag", "v2_metadata_http"} {
		if tag := baseline.Tags[source]; tag != "" && !strings.HasPrefix(tag, "W/") {
			out.ValidatorSources = append(out.ValidatorSources, source)
		}
	}
	// Even without an obtainable validator, a bogus If-Match must never be accepted.
	wrong := "\"codex-cas-never-issued-" + strings.TrimPrefix(f.root, "/") + "\""
	wrong = strings.ReplaceAll(wrong, "/", "-")
	bad := casPut(ctx, f, key, id, casPayload("wrong-tag-write", size), wrong, nil, nil, "wrong-validator")
	after := casRead(t, ctx, f, id)
	out.Cases = append(out.Cases, casCase{Name: "wrong_validator_control", Writes: []casUpdate{bad}, Preserved: bytes.Equal(after.Bytes, baseline.Bytes), Guarded: bad.Status == 412 && !bad.Accepted && bytes.Equal(after.Bytes, baseline.Bytes)})
	usable := ""
	for _, source := range out.ValidatorSources {
		before := casRead(t, ctx, f, id)
		tag := before.Tags[source]
		freshBytes := casPayload("correct-tag-"+source, size)
		positive := casPut(ctx, f, key, id, freshBytes, tag, nil, nil, "positive-"+source)
		current := casRead(t, ctx, f, id)
		if !positive.Accepted || !bytes.Equal(current.Bytes, freshBytes) {
			out.Cases = append(out.Cases, casCase{Name: "validator_not_accepted_for_upload", Validator: source, Writes: []casUpdate{positive}, Preserved: bytes.Equal(current.Bytes, before.Bytes)})
			continue
		}
		validatorChanged := current.Tags[source] != "" && current.Tags[source] != tag
		versionIncreased := current.Version > before.Version
		old := casPut(ctx, f, key, id, casPayload("stale-tag-"+source, size), tag, nil, nil, "stale-"+source)
		current = casRead(t, ctx, f, id)
		guarded := old.Status == 412 && !old.Accepted && bytes.Equal(current.Bytes, freshBytes)
		out.Cases = append(out.Cases, casCase{Name: "correct_then_stale_validator", Validator: source, Writes: []casUpdate{positive, old}, Preserved: bytes.Equal(current.Bytes, freshBytes), Guarded: guarded, ValidatorChanged: validatorChanged, VersionIncreased: versionIncreased})
		if guarded {
			usable = source
			break
		}
	}
	source := usable
	if source == "" && len(out.ValidatorSources) > 0 {
		source = out.ValidatorSources[0]
	}
	before := casRead(t, ctx, f, id)
	tag := before.Tags[source]
	if tag == "" {
		tag = wrong
		source = "unissued_negative_control"
	}
	// Both requests carry the SAME base validator. Native rclone prepares each upload.
	release := make(chan struct{})
	startedA, startedB := make(chan struct{}), make(chan struct{})
	results := make(chan casUpdate, 2)
	a, b := casPayload("concurrent-A", size), casPayload("concurrent-B", size)
	go func() { results <- casPut(ctx, f, key, id, a, tag, release, startedA, "concurrent-A") }()
	go func() { results <- casPut(ctx, f, key, id, b, tag, release, startedB, "concurrent-B") }()
	casWait(t, startedA)
	casWait(t, startedB)
	close(release)
	first, second := <-results, <-results
	final := casRead(t, ctx, f, id)
	accepted, conflicts := 0, 0
	for _, r := range []casUpdate{first, second} {
		if r.Accepted {
			accepted++
		}
		if r.Status == 412 {
			conflicts++
		}
	}
	matches := "other"
	if bytes.Equal(final.Bytes, a) {
		matches = "A"
	}
	if bytes.Equal(final.Bytes, b) {
		matches = "B"
	}
	winner := ""
	for _, r := range []casUpdate{first, second} {
		if r.Accepted {
			winner = r.Label
		}
	}
	raceOK := accepted == 1 && conflicts == 1 && ((winner == "concurrent-A" && matches == "A") || (winner == "concurrent-B" && matches == "B"))
	out.Cases = append(out.Cases, casCase{Name: "concurrent_same_base", Validator: source, Writes: []casUpdate{first, second}, Guarded: raceOK, FinalMatches: matches})
	// Hold an old upload immediately BEFORE sending it to Google. This tests a
	// stale request arriving late, not provider-side completion after a timeout.
	before = casRead(t, ctx, f, id)
	tag = before.Tags[source]
	if tag == "" {
		tag = wrong
		source = "unissued_negative_control"
	}
	gate := make(chan struct{})
	started := make(chan struct{})
	delayed := make(chan casUpdate, 1)
	oldBytes, newBytes := casPayload("delayed-old-A", size), casPayload("newer-B", size)
	go func() { delayed <- casPut(ctx, f, key, id, oldBytes, tag, gate, started, "delayed-old-A") }()
	casWait(t, started)
	newer := casPut(ctx, f, key, id, newBytes, tag, nil, nil, "newer-B")
	published := casRead(t, ctx, f, id)
	close(gate)
	older := <-delayed
	final = casRead(t, ctx, f, id)
	lateOK := newer.Accepted && older.Status == 412 && !older.Accepted && bytes.Equal(final.Bytes, newBytes)
	lateMatch := "other"
	if bytes.Equal(final.Bytes, oldBytes) {
		lateMatch = "old-A"
	}
	if bytes.Equal(final.Bytes, newBytes) {
		lateMatch = "newer-B"
	}
	out.Cases = append(out.Cases, casCase{Name: "delayed_stale_dispatch", Validator: source, Writes: []casUpdate{newer, older}, Preserved: bytes.Equal(final.Bytes, newBytes), Guarded: lateOK, FinalMatches: lateMatch, NewerObserved: bytes.Equal(published.Bytes, newBytes), ValidatorChanged: published.Tags[source] != "" && published.Tags[source] != tag, VersionIncreased: published.Version > before.Version})
	// Without a precondition the endpoint must allow ordinary replacement. This
	// control demonstrates the fault injector can actually dispatch an old write.
	gate = make(chan struct{})
	started = make(chan struct{})
	delayed = make(chan casUpdate, 1)
	go func() { delayed <- casPut(ctx, f, key, id, oldBytes, "", gate, started, "unconditional-old-A") }()
	casWait(t, started)
	newer = casPut(ctx, f, key, id, newBytes, "", nil, nil, "unconditional-newer-B")
	published = casRead(t, ctx, f, id)
	close(gate)
	older = <-delayed
	final = casRead(t, ctx, f, id)
	out.Cases = append(out.Cases, casCase{Name: "unconditional_delayed_dispatch_control", Writes: []casUpdate{newer, older}, Preserved: bytes.Equal(final.Bytes, newBytes), FinalMatches: map[bool]string{true: "old-A", false: "other"}[bytes.Equal(final.Bytes, oldBytes)], NewerObserved: bytes.Equal(published.Bytes, newBytes)})
	out.CAS = usable != "" && out.Cases[0].Guarded && raceOK && lateOK
	return out
}

func TestLiveDriveRemoteCASProbe(t *testing.T) {
	parent, configPath, reportPath := os.Getenv("RCLONE_CAS_PROBE_PARENT"), os.Getenv("RCLONE_CAS_PROBE_CONFIG"), os.Getenv("RCLONE_CAS_PROBE_REPORT")
	if parent == "" || configPath == "" || reportPath == "" {
		t.Skip("live Drive probe requires explicit private config, parent and report")
	}
	configfile.Install()
	if err := config.SetConfigPath(configPath); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	fs.GetConfig(ctx).AskPassword = false
	nonce := make([]byte, 16)
	if _, e := rand.Read(nonce); e != nil {
		t.Fatal(e)
	}
	leaf := "codex-remote-cas-" + hex.EncodeToString(nonce)
	remote := strings.TrimRight(parent, "/") + "/" + leaf
	base, e := fs.NewFs(ctx, remote)
	if e != nil {
		t.Fatal(e)
	}
	f, ok := base.(*Fs)
	if !ok {
		t.Fatal("probe requires a direct Drive backend")
	}
	if e = f.ValidateOrderedWriteback(); e != nil {
		t.Fatal(e)
	}
	report := casLiveReport{Fixture: leaf, Scope: "native rclone Drive multipart update with injected If-Match; delayed dispatch is a local transport fault, not a reproduced provider timeout", UploadCutoff: int64(f.opt.UploadCutoff)}
	if e = f.Mkdir(ctx, ""); e != nil {
		t.Fatal(e)
	}
	folderID, e := f.dirCache.RootID(ctx, false)
	if e != nil {
		t.Fatal(e)
	}
	owned, e := f.getFile(ctx, folderID, "id,name,mimeType")
	if e != nil || owned.Name != leaf || owned.MimeType != driveFolderType {
		t.Fatal("owned folder identity check failed")
	}
	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cleanCancel()
		// Delete exactly the newly generated folder ID. No existing prefix is purged.
		if err := f.svc.Files.Delete(folderID).SupportsAllDrives(true).Context(cleanCtx).Do(); err == nil {
			_, err = f.getFile(cleanCtx, folderID, "id")
			var missing *googleapi.Error
			report.Cleanup = errors.As(err, &missing) && missing.Code == 404
		}
		p, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			err = os.WriteFile(reportPath, append(p, '\n'), 0600)
		}
		if err != nil {
			t.Error("writing report:", err)
		}
		if !report.Cleanup {
			t.Error("owned fixture cleanup failed")
		}
	}()
	oauthTransport, ok := f.client.Transport.(*oauth2.Transport)
	if !ok {
		t.Fatalf("unexpected OAuth transport %T", f.client.Transport)
	}
	native, ok := oauthTransport.Base.(*fshttp.Transport)
	if !ok {
		t.Fatalf("unexpected rclone transport %T", oauthTransport.Base)
	}
	native.SetRequestFilter(func(r *http.Request) {
		op, _ := r.Context().Value(casOperationKey{}).(*casOperation)
		if op != nil && op.isWrite(r) && op.Match != "" {
			r.Header.Set("If-Match", op.Match)
		}
	})
	f.client.Transport = &casTransport{next: f.client.Transport}
	f.v2Svc, e = drivev2.NewService(ctx, option.WithHTTPClient(f.client))
	if e != nil {
		t.Fatal(e)
	}
	for _, test := range []struct {
		key  string
		size int
	}{{"probe/volume/namespace/root", 16384}, {"probe/volume/header", 4096}} {
		result := casRunObject(t, ctx, f, test.key, test.size)
		report.Objects = append(report.Objects, result)
		t.Logf("%s: validators=%v CAS=%v", test.key, result.ValidatorSources, result.CAS)
	}
	report.Completed = true
	report.CAS = len(report.Objects) == 2 && report.Objects[0].CAS && report.Objects[1].CAS
	fmt.Fprintln(os.Stdout, "CAS_PROBE_COMPLETED: inspect the aggregate report for supported/rejected/inconclusive outcomes")
}
