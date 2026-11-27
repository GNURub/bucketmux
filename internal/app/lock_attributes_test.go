package app

import (
	"context"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

func pluginPatch(t *testing.T, svc *Service) {
	t.Helper()
	for _, operation := range []domain.WASMPluginOperation{
		{Type: domain.WASMPluginOperationMetadataPatch, Bucket: "images", Key: "k", Metadata: map[string]string{"owner": "plugin"}},
		{Type: domain.WASMPluginOperationTagsPatch, Bucket: "images", Key: "k", Tags: map[string]string{"class": "cat"}},
	} {
		if err := svc.applyWASMPluginOperation(t.Context(), operation); err != nil {
			t.Fatal(err)
		}
	}
}

// bothRows returns the current object and the row of its version.
func bothRows(t *testing.T, svc *Service, versionID string) map[string]domain.ObjectRecord {
	t.Helper()
	rows := map[string]domain.ObjectRecord{}
	for name, id := range map[string]string{"current": "", "version": versionID} {
		object, err := svc.GetProtectedObject(t.Context(), "images", "k", id)
		if err != nil {
			t.Fatal(err)
		}
		rows[name] = object
	}
	return rows
}

func assertAttributes(t *testing.T, rows map[string]domain.ObjectRecord, metadata, tags map[string]string) {
	t.Helper()
	for name, row := range rows {
		if !maps.Equal(row.Metadata, metadata) || !maps.Equal(row.Tags, tags) {
			t.Errorf("%s metadata=%v tags=%v, want %v %v", name, row.Metadata, row.Tags, metadata, tags)
		}
	}
}

func TestPluginPatchesReachTheCurrentVersionRow(t *testing.T) {
	svc, _ := newBlobTestService(t, nil, lockedBucket())
	object := putString(t, svc, "images", "k", "one")
	pluginPatch(t, svc)
	assertAttributes(t, bothRows(t, svc, object.VersionID), map[string]string{"owner": "plugin"}, map[string]string{"class": "cat"})
}

func TestLockChangesKeepPluginAttributes(t *testing.T) {
	until := time.Now().UTC().Add(time.Hour)
	for name, change := range map[string]func(svc *Service, id string) error{
		"legal hold, current": func(svc *Service, _ string) error {
			return svc.SetObjectLegalHold(t.Context(), "images", "k", "", true)
		},
		"legal hold, explicit version": func(svc *Service, id string) error {
			return svc.SetObjectLegalHold(t.Context(), "images", "k", id, true)
		},
		"retention, current": func(svc *Service, _ string) error {
			return svc.SetObjectRetention(t.Context(), "images", "k", "", "GOVERNANCE", until, false)
		},
		"retention, explicit version": func(svc *Service, id string) error {
			return svc.SetObjectRetention(t.Context(), "images", "k", id, "GOVERNANCE", until, false)
		},
	} {
		// Releases that patched only the current object left rows that differ.
		for rows, diverged := range map[string]bool{"patched": false, "diverged rows": true} {
			t.Run(name+"/"+rows, func(t *testing.T) {
				svc, dir := newBlobTestService(t, nil, lockedBucket())
				object := putString(t, svc, "images", "k", "one")
				pluginPatch(t, svc)
				if diverged {
					execSQL(t, dir, `UPDATE object_versions SET metadata_json = '{}', tags_json = '{}'`)
				}
				if err := change(svc, object.VersionID); err != nil {
					t.Fatal(err)
				}
				got := bothRows(t, svc, object.VersionID)
				if diverged {
					delete(got, "version")
				}
				assertAttributes(t, got, map[string]string{"owner": "plugin"}, map[string]string{"class": "cat"})
			})
		}
	}
}

func TestTagUpdatesKeepTheMetadataOfDivergedRows(t *testing.T) {
	for name, explicit := range map[string]bool{"current": false, "explicit version": true} {
		t.Run(name, func(t *testing.T) {
			svc, dir := newBlobTestService(t, nil, lockedBucket())
			object := putString(t, svc, "images", "k", "one")
			pluginPatch(t, svc)
			execSQL(t, dir, `UPDATE object_versions SET metadata_json = '{}', tags_json = '{}'`)
			id := ""
			if explicit {
				id = object.VersionID
			}
			if err := svc.UpdateObjectTags(t.Context(), "images", "k", id, map[string]string{"new": "tag"}); err != nil {
				t.Fatal(err)
			}
			got := bothRows(t, svc, object.VersionID)
			if !maps.Equal(got["current"].Metadata, map[string]string{"owner": "plugin"}) {
				t.Errorf("current metadata = %v", got["current"].Metadata)
			}
			for rowName, row := range got {
				if !maps.Equal(row.Tags, map[string]string{"new": "tag"}) {
					t.Errorf("%s tags = %v", rowName, row.Tags)
				}
			}
		})
	}
}

func TestLockChangesNeverWeakenDivergedRows(t *testing.T) {
	far := time.Now().UTC().Add(48 * time.Hour).Truncate(time.Second)
	stronger := ` SET retention_mode = 'COMPLIANCE', retain_until = '` + far.Format(time.RFC3339Nano) + `', legal_hold = 1`
	for _, table := range []string{"object_attributes", "object_versions"} {
		for name, explicit := range map[string]bool{"current": false, "explicit version": true} {
			t.Run("stronger "+table+"/"+name, func(t *testing.T) {
				svc, dir := newBlobTestService(t, nil, lockedBucket())
				object := putString(t, svc, "images", "k", "one")
				execSQL(t, dir, `UPDATE `+table+stronger)
				id := ""
				if explicit {
					id = object.VersionID
				}
				// Weaker than the retention on one of the rows.
				err := svc.SetObjectRetention(t.Context(), "images", "k", id, "GOVERNANCE", time.Now().UTC().Add(time.Hour), true)
				if !errors.Is(err, ErrObjectLocked) {
					t.Errorf("weakening retention error = %v, want ErrObjectLocked", err)
				}
				if err := svc.UpdateObjectTags(t.Context(), "images", "k", id, map[string]string{"a": "b"}); err != nil {
					t.Fatal(err)
				}
				for rowName, row := range bothRows(t, svc, object.VersionID) {
					if !row.LegalHold || row.RetentionMode != "COMPLIANCE" || !row.RetainUntil.Equal(far) {
						t.Errorf("%s lock = %v %v %v", rowName, row.RetentionMode, row.RetainUntil, row.LegalHold)
					}
				}
			})
		}
	}
	t.Run("a legal hold release releases both rows", func(t *testing.T) {
		svc, dir := newBlobTestService(t, nil, lockedBucket())
		object := putString(t, svc, "images", "k", "one")
		execSQL(t, dir, `UPDATE object_attributes SET legal_hold = 1`)
		if err := svc.SetObjectLegalHold(t.Context(), "images", "k", "", false); err != nil {
			t.Fatal(err)
		}
		for rowName, row := range bothRows(t, svc, object.VersionID) {
			if row.LegalHold {
				t.Errorf("%s is still held", rowName)
			}
		}
	})
}

// slowAdapter delays the end of an upload.
type slowAdapter struct {
	provider.Adapter
	delay time.Duration
}

func (a slowAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	stored, err := a.Adapter.Put(ctx, account, input, body)
	time.Sleep(a.delay)
	return stored, err
}

func TestRetentionThatElapsesDuringTheUploadExpires(t *testing.T) {
	svc, dir := newBlobTestService(t, nil, lockedBucket())
	svc.Providers = provider.NewRegistry(provider.Entry(domain.ProviderKindLocal, provider.Adapter(slowAdapter{Adapter: provider.NewLocalAdapter(dir), delay: 200 * time.Millisecond})))
	requested := time.Now().UTC().Add(100 * time.Millisecond)
	object, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k", Size: 1, RetentionMode: "COMPLIANCE", RetainUntil: requested}, strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	if object.RetainUntil.Before(requested) {
		t.Errorf("retention was shortened to %v, requested %v", object.RetainUntil, requested)
	}
	if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "k", DeleteObjectOptions{VersionID: object.VersionID}); err != nil {
		t.Fatalf("delete after expiry error = %v", err)
	}
}

// A delete decided while the version was not current must not apply once a
// restore made it current.
func TestVersionRemovalLosesToAConcurrentRestore(t *testing.T) {
	first, _ := newBlobTestService(t, nil, lockedBucket())
	other := secondInstance(t, first)
	version := putString(t, first, "images", "k", "one")
	if _, err := first.DeleteObjectWithOptions(t.Context(), "images", "k", DeleteObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	stale, err := first.GetProtectedObject(t.Context(), "images", "k", version.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := other.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.restoreVersionAsCurrent(t.Context(), bucket, stale); err != nil {
		t.Fatal(err)
	}
	err = first.applyObjectChange(t.Context(), store.ObjectChange{Bucket: "images", Key: "k", RemoveVersion: &stale})
	if !errors.Is(err, store.ErrGenerationConflict) {
		t.Errorf("stale removal error = %v, want ErrGenerationConflict", err)
	}
	if _, err := first.Store.GetObjectVersion(t.Context(), "images", "k", version.VersionID); err != nil {
		t.Errorf("version row of the current object is gone: %v", err)
	}
	drainCleanups(t, first)
	assertContent(t, first, "images", "k", "one")
}
