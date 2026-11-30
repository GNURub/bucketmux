package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

var errReadInjected = errors.New("injected read failure")

// readRecordingAdapter records which providers are read and fails the reads of
// those listed as broken.
type readRecordingAdapter struct {
	*provider.LocalAdapter
	mu     sync.Mutex
	reads  []string
	broken map[string]bool
}

func (a *readRecordingAdapter) read(id string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reads = append(a.reads, id)
	if a.broken[id] {
		return errReadInjected
	}
	return nil
}

// reset forgets the recorded reads and replaces the broken providers.
func (a *readRecordingAdapter) reset(broken ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reads, a.broken = nil, map[string]bool{}
	for _, id := range broken {
		a.broken[id] = true
	}
}

func (a *readRecordingAdapter) recorded() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.reads)
}

func (a *readRecordingAdapter) Get(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (io.ReadCloser, domain.ObjectRecord, error) {
	if err := a.read(account.ID); err != nil {
		return nil, obj, err
	}
	return a.LocalAdapter.Get(ctx, account, obj)
}

func (a *readRecordingAdapter) GetRange(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord, offset, length int64) (io.ReadCloser, domain.ObjectRecord, error) {
	if err := a.read(account.ID); err != nil {
		return nil, obj, err
	}
	return a.LocalAdapter.GetRange(ctx, account, obj, offset, length)
}

func (a *readRecordingAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	if err := a.read(account.ID); err != nil {
		return obj, err
	}
	return a.LocalAdapter.Head(ctx, account, obj)
}

// newFailoverService has a primary and a replica provider, and the given bucket
// settings on "images", which replicates to the latter.
func newFailoverService(t *testing.T, bucket config.BucketConfig) (*Service, *readRecordingAdapter) {
	t.Helper()
	primary, replica := localProviderConfig("primary", 1), localProviderConfig("replica", 100)
	primary.Kind, replica.Kind = string(hookedKind), string(hookedKind)
	bucket.Name, bucket.ReplicationProviderIDs = "images", []string{"replica"}
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{primary, replica}, bucket)
	adapter := &readRecordingAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
	return svc, adapter
}

func replicate(t *testing.T, svc *Service, key string) {
	t.Helper()
	if err := svc.RunObjectReplication(t.Context(), "images", key, "replica"); err != nil {
		t.Fatalf("RunObjectReplication() error = %v", err)
	}
}

func markUnavailable(t *testing.T, svc *Service, id string, until time.Time) {
	t.Helper()
	if err := svc.Store.MarkProviderUnavailable(t.Context(), id, "unavailable", "outage", until); err != nil {
		t.Fatal(err)
	}
}

func readAll(t *testing.T, content ObjectContent) string {
	t.Helper()
	if content.Body == nil {
		t.Fatal("no body")
	}
	defer func() { _ = content.Body.Close() }()
	data, err := io.ReadAll(content.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func middleBytes(domain.ObjectRecord) (int64, int64, bool) { return 2, 3, true }

func TestCurrentReadsTryAnUnavailablePrimaryLast(t *testing.T) {
	hour := func() time.Time { return time.Now().Add(time.Hour) }
	for _, tt := range []struct {
		name       string
		until      func() time.Time
		replicated bool
		broken     []string
		wantReads  []string
		wantFrom   string
	}{
		{name: "usable replica is read instead", until: hour, replicated: true, wantReads: []string{"replica"}, wantFrom: "replica"},
		{name: "primary without a usable replica is still tried", until: hour, wantReads: []string{"primary"}, wantFrom: "primary"},
		{name: "primary is tried after a failing replica", until: hour, replicated: true, broken: []string{"replica"}, wantReads: []string{"replica", "primary"}, wantFrom: "primary"},
		{name: "expired pause keeps the primary first", until: func() time.Time { return time.Now().Add(-time.Minute) }, replicated: true, wantReads: []string{"primary"}, wantFrom: "primary"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, adapter := newFailoverService(t, config.BucketConfig{})
			stored := putString(t, svc, "images", "k", "0123456789")
			if tt.replicated {
				replicate(t, svc, "k")
			}
			markUnavailable(t, svc, "primary", tt.until())

			for _, read := range []struct {
				name     string
				selected RangeSelector
				want     string
			}{{name: "get", want: "0123456789"}, {name: "range get", selected: middleBytes, want: "234"}} {
				adapter.reset(tt.broken...)
				content, err := svc.OpenObject(t.Context(), "images", "k", "", read.selected)
				if err != nil {
					t.Fatalf("%s: %v", read.name, err)
				}
				if got := readAll(t, content); got != read.want || content.Partial != (read.selected != nil) {
					t.Errorf("%s: body = %q partial = %t", read.name, got, content.Partial)
				}
				if got := adapter.recorded(); !slices.Equal(got, tt.wantReads) {
					t.Errorf("%s: reads = %q, want %q", read.name, got, tt.wantReads)
				}
				served := content.Object
				if served.ProviderAccountID != tt.wantFrom || served.ClientETag() != stored.ClientETag() || served.Size != 10 || !served.UpdatedAt.Equal(stored.UpdatedAt) || served.ContentType != "text/plain" {
					t.Errorf("%s: served = %+v", read.name, served)
				}
			}

			adapter.reset(tt.broken...)
			head, err := svc.HeadObject(t.Context(), "images", "k")
			if err != nil {
				t.Fatal(err)
			}
			if got := adapter.recorded(); !slices.Equal(got, tt.wantReads) {
				t.Errorf("head: reads = %q, want %q", got, tt.wantReads)
			}
			if head.ProviderAccountID != tt.wantFrom || head.ClientETag() != stored.ClientETag() || head.Size != 10 {
				t.Errorf("head = %+v", head)
			}
		})
	}
}

// A health check marks a provider without a deadline. What it means for reads
// depends on the status: a full provider still serves them.
func TestReadOrderFollowsTheAvailabilityStatus(t *testing.T) {
	expired := time.Now().Add(-time.Minute)
	for _, tt := range []struct {
		status     string
		until      time.Time
		replicated bool
		want       []string
	}{
		{status: "unavailable", replicated: true, want: []string{"replica"}},
		{status: "credentials", replicated: true, want: []string{"replica"}},
		{status: "throttled", replicated: true, want: []string{"replica"}},
		{status: "quota", replicated: true, want: []string{"primary"}},
		{status: "credentials", until: expired, replicated: true, want: []string{"primary"}},
		{status: "unavailable", want: []string{"primary"}},
		{status: "credentials", want: []string{"primary"}},
	} {
		t.Run(fmt.Sprintf("%s until %t replicated %t", tt.status, !tt.until.IsZero(), tt.replicated), func(t *testing.T) {
			svc, adapter := newFailoverService(t, config.BucketConfig{})
			putString(t, svc, "images", "k", "content")
			if tt.replicated {
				replicate(t, svc, "k")
			}
			if err := svc.Store.MarkProviderUnavailable(t.Context(), "primary", tt.status, "check", tt.until); err != nil {
				t.Fatal(err)
			}
			adapter.reset()
			content, err := svc.OpenObject(t.Context(), "images", "k", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			readAll(t, content)
			if got := adapter.recorded(); !slices.Equal(got, tt.want) {
				t.Errorf("get reads = %q, want %q", got, tt.want)
			}
			adapter.reset()
			if _, err := svc.HeadObject(t.Context(), "images", "k"); err != nil {
				t.Fatal(err)
			}
			if got := adapter.recorded(); !slices.Equal(got, tt.want) {
				t.Errorf("head reads = %q, want %q", got, tt.want)
			}
		})
	}
}

// A replica on a paused provider is no better than the primary: it is read after
// every healthy copy, the primary included while that one is not paused.
func TestReplicasOnPausedProvidersAreReadLast(t *testing.T) {
	for _, tt := range []struct {
		name   string
		down   []string
		broken []string
		want   []string
	}{
		{name: "healthy replica before a paused one", broken: []string{"primary"}, down: []string{"replica"}, want: []string{"primary", "second", ""}},
		{name: "paused primary and replica, healthy replica first", down: []string{"primary", "replica"}, want: []string{"second"}},
		{name: "paused primary before a paused replica", down: []string{"primary", "replica", "second"}, want: []string{"primary"}},
		{name: "paused replicas are still tried", down: []string{"primary", "replica", "second"}, broken: []string{"primary"}, want: []string{"primary", "replica"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			providers := []config.ProviderConfig{localProviderConfig("primary", 1), localProviderConfig("replica", 100), localProviderConfig("second", 200)}
			for i := range providers {
				providers[i].Kind = string(hookedKind)
			}
			svc, dataDir := newBlobTestService(t, providers, config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{"replica", "second"}})
			adapter := &readRecordingAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
			svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
			putString(t, svc, "images", "k", "content")
			for _, target := range []string{"replica", "second"} {
				if err := svc.RunObjectReplication(t.Context(), "images", "k", target); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range tt.down {
				markUnavailable(t, svc, id, time.Now().Add(time.Hour))
			}
			want := slices.DeleteFunc(slices.Clone(tt.want), func(id string) bool { return id == "" })
			adapter.reset(tt.broken...)
			content, err := svc.OpenObject(t.Context(), "images", "k", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			readAll(t, content)
			if got := adapter.recorded(); !slices.Equal(got, want) {
				t.Errorf("get reads = %q, want %q", got, want)
			}
			adapter.reset(tt.broken...)
			if _, err := svc.HeadObject(t.Context(), "images", "k"); err != nil {
				t.Fatal(err)
			}
			if got := adapter.recorded(); !slices.Equal(got, want) {
				t.Errorf("head reads = %q, want %q", got, want)
			}
		})
	}
}

func TestAFailingUnavailablePrimaryReportsBothFailures(t *testing.T) {
	svc, adapter := newFailoverService(t, config.BucketConfig{})
	putString(t, svc, "images", "k", "content")
	markUnavailable(t, svc, "primary", time.Now().Add(time.Hour))
	adapter.reset("primary")
	if _, _, err := svc.GetObject(t.Context(), "images", "k"); !errors.Is(err, errReadInjected) {
		t.Errorf("GetObject() error = %v", err)
	}
	if _, err := svc.HeadObject(t.Context(), "images", "k"); !errors.Is(err, errReadInjected) {
		t.Errorf("HeadObject() error = %v", err)
	}
}

func TestReadsOfTheCurrentVersionFallBackToItsReplicas(t *testing.T) {
	svc, adapter := newFailoverService(t, config.BucketConfig{VersioningEnabled: new(true), ObjectLockEnabled: new(true)})
	retainUntil := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	stored, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k", Size: 10, ContentType: "text/plain", Metadata: map[string]string{"owner": "me"}, RetentionMode: "GOVERNANCE", RetainUntil: retainUntil}, strings.NewReader("0123456789"))
	if err != nil {
		t.Fatal(err)
	}
	replicate(t, svc, "k")

	for _, read := range []struct {
		name     string
		selected RangeSelector
		want     string
	}{{name: "get", want: "0123456789"}, {name: "range get", selected: middleBytes, want: "234"}} {
		adapter.reset("primary")
		content, err := svc.OpenObject(t.Context(), "images", "k", stored.VersionID, read.selected)
		if err != nil {
			t.Fatalf("%s: %v", read.name, err)
		}
		if got := readAll(t, content); got != read.want || content.Partial != (read.selected != nil) {
			t.Errorf("%s: body = %q partial = %t", read.name, got, content.Partial)
		}
		served := content.Object
		if served.ProviderAccountID != "replica" || served.VersionID != stored.VersionID || served.ClientETag() != stored.ClientETag() || served.Size != 10 ||
			served.RetentionMode != "GOVERNANCE" || !served.RetainUntil.Equal(retainUntil) || served.Metadata["owner"] != "me" {
			t.Errorf("%s: served = %+v", read.name, served)
		}
	}
	adapter.reset("primary")
	head, err := svc.HeadObjectVersion(t.Context(), "images", "k", stored.VersionID)
	if err != nil {
		t.Fatalf("HeadObjectVersion() error = %v", err)
	}
	if head.ProviderAccountID != "replica" || head.VersionID != stored.VersionID || head.ClientETag() != stored.ClientETag() || head.RetentionMode != "GOVERNANCE" {
		t.Errorf("head = %+v", head)
	}

	adapter.reset()
	if _, err := svc.HeadObjectVersion(t.Context(), "images", "k", stored.VersionID); err != nil {
		t.Fatal(err)
	}
	if got := adapter.recorded(); !slices.Equal(got, []string{"primary"}) {
		t.Errorf("healthy version read used %q", got)
	}
}

// A replica holds the current generation only. Another version never reads it,
// not even when its content has the same checksum.
func TestReadsOfAnOlderVersionNeverFailOver(t *testing.T) {
	svc, adapter := newFailoverService(t, config.BucketConfig{VersioningEnabled: new(true)})
	older := putString(t, svc, "images", "k", "same content")
	putString(t, svc, "images", "k", "same content")
	replicate(t, svc, "k")
	adapter.reset("primary")
	assertVersionReadsFail(t, svc, older.VersionID)
	if got := adapter.recorded(); slices.Contains(got, "replica") {
		t.Errorf("reads = %q, an older version must not read a replica", got)
	}
}

func TestReadsOfTheCurrentVersionNeedAReplicaOfTheSameContent(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*domain.ObjectReplica)
	}{
		{name: "another generation", change: func(r *domain.ObjectReplica) { r.Generation = "stale" }},
		{name: "another checksum", change: func(r *domain.ObjectReplica) { r.ChecksumSHA256 = "0000" }},
		{name: "unknown checksum", change: func(r *domain.ObjectReplica) { r.ChecksumSHA256 = "" }},
		{name: "unfinished copy", change: func(r *domain.ObjectReplica) { r.Status = replicaStatusPending }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, adapter := newFailoverService(t, config.BucketConfig{VersioningEnabled: new(true)})
			stored := putString(t, svc, "images", "k", "content")
			replicate(t, svc, "k")
			replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", "k")
			if err != nil || len(replicas) != 1 {
				t.Fatalf("replicas = %+v, %v", replicas, err)
			}
			changed := replicas[0]
			tt.change(&changed)
			overwriteReplicaRow(t, svc, changed)
			adapter.reset("primary")
			assertVersionReadsFail(t, svc, stored.VersionID)
			if got := adapter.recorded(); slices.Contains(got, "replica") {
				t.Errorf("reads = %q", got)
			}
		})
	}
}

func overwriteReplicaRow(t *testing.T, svc *Service, replica domain.ObjectReplica) {
	t.Helper()
	execSQL(t, svc.Config.Server.DataDir, fmt.Sprintf(`UPDATE object_replicas SET generation = '%s', checksum_sha256 = '%s', status = '%s' WHERE provider_account_id = '%s'`,
		replica.Generation, replica.ChecksumSHA256, replica.Status, replica.ProviderAccountID))
}

func assertVersionReadsFail(t *testing.T, svc *Service, versionID string) {
	t.Helper()
	if content, err := svc.OpenObject(t.Context(), "images", "k", versionID, nil); !errors.Is(err, errReadInjected) {
		if content.Body != nil {
			_ = content.Body.Close()
		}
		t.Errorf("OpenObject() error = %v, want the primary failure", err)
	}
	if _, err := svc.HeadObjectVersion(t.Context(), "images", "k", versionID); !errors.Is(err, errReadInjected) {
		t.Errorf("HeadObjectVersion() error = %v, want the primary failure", err)
	}
}
