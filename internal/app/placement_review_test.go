package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

// restartable starts services over one data directory, as restarts of one
// deployment, and returns what each start logged.
func restartable(t *testing.T) (dataDir string, start func([]config.ProviderConfig, ...config.BucketConfig) (*Service, string, error)) {
	t.Helper()
	dataDir = t.TempDir()
	return dataDir, func(providers []config.ProviderConfig, buckets ...config.BucketConfig) (*Service, string, error) {
		t.Helper()
		var logged bytes.Buffer
		log.SetOutput(&logged)
		defer log.SetOutput(os.Stderr)
		svc, err := NewService(context.Background(), config.Config{
			Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "store.db"), MasterKey: "blob-master"},
			S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk"},
			Buckets:   buckets,
			Providers: providers,
		})
		if err != nil {
			return nil, logged.String(), err
		}
		svc.cancelWorkers()
		svc.workerWG.Wait()
		t.Cleanup(func() { _ = svc.Close() })
		return svc, logged.String(), nil
	}
}

// An unchanged placement was valid when it was saved. What providers did since
// must not keep the server from starting: the admin API is needed to fix it.
func TestRestartingWithAnUnchangedPlacementThatProvidersNoLongerSatisfy(t *testing.T) {
	removeRow := func(id string) func(*testing.T, *Service, string) {
		// As an older release, or an instance that raced the placement, could.
		return func(t *testing.T, _ *Service, dataDir string) {
			execSQL(t, dataDir, `DELETE FROM provider_accounts WHERE id = '`+id+`'`)
		}
	}
	setting := func(id, key, value string) func(*testing.T, *Service, string) {
		return func(t *testing.T, svc *Service, _ string) {
			changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Settings[key] = value })
		}
	}
	for _, tt := range []struct {
		name, warns string
		mutate      func(*testing.T, *Service, string)
	}{
		{name: "deleted replica target", warns: `provider "d" does not exist`, mutate: removeRow("d")},
		{name: "deleted empty shard", warns: `provider "b" does not exist`, mutate: removeRow("b")},
		{name: "staging role", warns: "staging", mutate: setting("c", "role", "staging")},
		{name: "two copies on one storage", warns: "same storage", mutate: setting("c", "path", "providers/a")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dataDir, start := restartable(t)
			bucket := config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())}
			svc, _, err := start(placementProviders(), bucket)
			if err != nil {
				t.Fatal(err)
			}
			tt.mutate(t, svc, dataDir)
			if err := svc.Close(); err != nil {
				t.Fatal(err)
			}
			// The providers are those the admin API manages: the file lists none.
			restarted, logged, err := start(nil, bucket)
			if err != nil {
				t.Fatalf("restart refused: %v", err)
			}
			requirePlacement(t, restarted, "images", pairedPlacement(), "c", "d")
			if !strings.Contains(logged, "WARNING") || !strings.Contains(logged, tt.warns) {
				t.Fatalf("log = %q, want a warning with %q", logged, tt.warns)
			}
		})
	}
}

// A placement that no bucket stores yet is still refused when the stored
// providers cannot serve it.
func TestStartingWithANewInvalidPlacementFails(t *testing.T) {
	_, start := restartable(t)
	svc, _, err := start(placementProviders(), config.BucketConfig{Name: "images"})
	if err != nil {
		t.Fatal(err)
	}
	changeProvider(t, svc, "c", func(p *domain.ProviderAccount) { p.Settings["role"] = "staging" })
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"images", "fresh"} {
		if _, _, err := start(nil, config.BucketConfig{Name: name, Placement: placementConfig(pairedPlacement())}); err == nil || !strings.Contains(err.Error(), "staging") {
			t.Fatalf("bucket %s: err = %v", name, err)
		}
	}
}

// The admin API changed the placement the file once applied, and a provider that
// only the file still names was deleted. The admin API must come up again.
func TestRestartKeepsTheStoredPlacementWhenStoredProvidersCannotServeTheFile(t *testing.T) {
	withoutD := pairedPlacement()
	withoutD.Replicas = []domain.PlacementReplicaRule{{To: []string{"c"}}}
	for _, tt := range []struct {
		name, warns string
		file        func() *domain.BucketPlacement
		mutate      func(*testing.T, *Service)
	}{
		{name: "deleted provider", warns: `provider "d" does not exist`, file: pairedPlacement, mutate: func(t *testing.T, svc *Service) {
			if err := svc.DeleteProvider(t.Context(), "d"); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "stored staging role", warns: "staging", file: pairedPlacement, mutate: func(t *testing.T, svc *Service) {
			changeProvider(t, svc, "d", func(p *domain.ProviderAccount) { p.Settings["role"] = "staging" })
		}},
		{name: "stored shared storage", warns: "same storage", file: pairedPlacement, mutate: func(t *testing.T, svc *Service) {
			changeProvider(t, svc, "d", func(p *domain.ProviderAccount) { p.Settings["path"] = "providers/b" })
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, start := restartable(t)
			svc, _, err := start(placementProviders(), config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := svc.SetBucketPlacement(t.Context(), "images", withoutD, nil); err != nil {
				t.Fatal(err)
			}
			tt.mutate(t, svc)
			if err := svc.Close(); err != nil {
				t.Fatal(err)
			}
			versioning := true
			restarted, logged, err := start(nil, config.BucketConfig{Name: "images", VersioningEnabled: &versioning, Placement: placementConfig(tt.file())})
			if err != nil {
				t.Fatalf("restart refused: %v", err)
			}
			requirePlacement(t, restarted, "images", withoutD, "c")
			bucket := storedBucket(t, restarted, "images")
			if !bucket.ReplicationEnabled || !bucket.VersioningEnabled {
				t.Fatalf("bucket = %+v", bucket)
			}
			for _, want := range []string{"WARNING", "keeping the stored placement", tt.warns} {
				if !strings.Contains(logged, want) {
					t.Fatalf("log = %q, want %q", logged, want)
				}
			}
			if strings.Contains(logged, "configuration file replaces") {
				t.Fatalf("log claims a replacement: %q", logged)
			}
		})
	}
}

// A file that is wrong by itself stops the startup, stored placement or not.
func TestAStoredPlacementDoesNotExcuseAnInvalidFile(t *testing.T) {
	staged := placementProviders()
	staged[3].Settings["role"] = "staging"
	shared := placementProviders()
	shared[3].Settings["path"] = "providers/b"
	overweight := pairedPlacement()
	overweight.Shards[0].Weight = 2000
	for _, tt := range []struct {
		name, want string
		providers  []config.ProviderConfig
		bucket     config.BucketConfig
	}{
		{name: "structure", want: "weight", bucket: config.BucketConfig{Name: "images", Placement: placementConfig(overweight)}},
		{name: "both settings", want: "not both", bucket: config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{"c"}, Placement: placementConfig(pairedPlacement())}},
		{name: "staging in the file", want: "staging", providers: staged, bucket: config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())}},
		{name: "shared storage in the file", want: "same storage", providers: shared, bucket: config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, start := restartable(t)
			other := onlyShard("a", "c")
			svc, _, err := start(placementProviders(), config.BucketConfig{Name: "images", Placement: placementConfig(other)})
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.Close(); err != nil {
				t.Fatal(err)
			}
			if _, _, err := start(tt.providers, tt.bucket); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}

// The file is authoritative, so it replaces a stronger placement that was set
// through the API. The log says so, and what is lost.
func TestRestartWarnsWhenTheFileWeakensAStoredPlacement(t *testing.T) {
	_, start := restartable(t)
	weak := &domain.BucketPlacement{Strategy: domain.PlacementStrategyRendezvous, Shards: []domain.PlacementShard{{Provider: "a", Weight: 1}}}
	bucket := config.BucketConfig{Name: "images", Placement: placementConfig(weak)}
	svc, logged, err := start(placementProviders(), bucket)
	if err != nil || strings.Contains(logged, "WARNING") {
		t.Fatalf("first start: %v, log = %q", err, logged)
	}
	if _, err := svc.SetBucketPlacement(t.Context(), "images", pairedPlacement(), nil); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	_, logged, err = start(placementProviders(), bucket)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"WARNING", "configuration file replaces the stored placement", `shard "b" is removed`, "replication to c, d stops"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("log = %q, want %q", logged, want)
		}
	}
}

// Bootstrap reads a bucket and writes it back. A placement that another instance
// changes or removes in between must survive.
func TestBootstrapNeverRestoresAPlacementChangedConcurrently(t *testing.T) {
	replaced := pairedPlacement()
	replaced.Strategy = domain.PlacementStrategyPriority
	replaced.Replicas = []domain.PlacementReplicaRule{{To: []string{"d"}}}
	for _, tt := range []struct {
		name    string
		next    *domain.BucketPlacement
		targets []string
	}{
		{name: "removed", next: nil, targets: []string{"c"}},
		{name: "changed", next: replaced, targets: []string{"d"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, _ := newBlobTestService(t, placementProviders(), config.BucketConfig{Name: "images"})
			if _, err := svc.SetBucketPlacement(t.Context(), "images", pairedPlacement(), nil); err != nil {
				t.Fatal(err)
			}
			raced := false
			svc.onBucketRead = func() {
				if raced {
					return
				}
				raced = true
				previous, err := svc.Store.BucketPlacement(t.Context(), "images")
				if err != nil {
					t.Fatal(err)
				}
				if written, err := svc.Store.UpdateBucketPlacement(t.Context(), "images", tt.next, tt.targets, previous); err != nil || !written {
					t.Fatal(written, err)
				}
			}
			versioning := true
			if err := svc.Bootstrap(t.Context(), config.Config{Buckets: []config.BucketConfig{{Name: "images", VersioningEnabled: &versioning}}}); err != nil {
				t.Fatal(err)
			}
			requirePlacement(t, svc, "images", tt.next, tt.targets...)
			if !raced || !storedBucket(t, svc, "images").VersioningEnabled {
				t.Fatal("the bootstrap setting was lost")
			}
		})
	}
}

func TestDeletingAProviderThatAPlacementNamesIsRefused(t *testing.T) {
	svc, _ := newBlobTestService(t, placementProviders(), config.BucketConfig{Name: "images"}, config.BucketConfig{Name: "videos"}, config.BucketConfig{Name: "legacy", ReplicationProviderIDs: []string{"d"}})
	ctx := t.Context()
	for _, name := range []string{"images", "videos"} {
		if _, err := svc.SetBucketPlacement(ctx, name, pairedPlacement(), nil); err != nil {
			t.Fatal(err)
		}
	}
	// A shard and a replica target, neither holding anything.
	for _, id := range []string{"a", "d"} {
		err := svc.DeleteProvider(ctx, id)
		if !errors.Is(err, store.ErrProviderInUse) || !strings.Contains(err.Error(), `placement of bucket(s) "images", "videos"`) {
			t.Fatalf("DeleteProvider(%s) = %v", id, err)
		}
		// Abandoning cleanups never removes the provider, nor unblocks it.
		if _, err := svc.AbandonProviderCleanups(ctx, id, "tester"); err != nil {
			t.Fatal(err)
		}
		if err := svc.DeleteProvider(ctx, id); !errors.Is(err, store.ErrProviderInUse) {
			t.Fatalf("after abandoning, DeleteProvider(%s) = %v", id, err)
		}
		if _, err := svc.Store.GetProvider(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"images", "videos"} {
		if _, err := svc.SetBucketPlacement(ctx, name, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	// Legacy targets stay deletable, as before.
	if err := svc.DeleteProvider(ctx, "d"); err != nil {
		t.Fatal(err)
	}
}

// sameStorageAsPrimary makes the only copy target of r2-a the storage of r2-a.
func sameStorageAsPrimary(t *testing.T) (*Service, string) {
	t.Helper()
	svc, dataDir := newTopologyService(t, pairedTopology())
	changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Settings = map[string]string{"path": "providers/r2-a"} })
	return svc, dataDir
}

func requireRefusedRow(t *testing.T, svc *Service, key, target string, fragments ...string) {
	t.Helper()
	row, found := replicaRows(t, svc, key)[target]
	if !found || row.Status != replicaStatusPending || row.RemoteKey != "" {
		t.Fatalf("row of %s = %+v (found %t), want a pending one without a blob", target, row, found)
	}
	for _, fragment := range fragments {
		if !strings.Contains(row.Error, fragment) {
			t.Fatalf("row error = %q, want %q", row.Error, fragment)
		}
	}
}

// A copy on the primary's own storage is no copy, but it is still owed: its row
// shows that, and heals once the account is fixed.
func TestATargetOnThePrimaryStorageStaysOwedUntilItIsFixed(t *testing.T) {
	svc, dataDir := sameStorageAsPrimary(t)
	object := putString(t, svc, "images", r2Key, "content")
	if object.ReplicaStatus != "pending" {
		t.Fatalf("replica status = %s", object.ReplicaStatus)
	}
	requireTargets(t, svc, r2Key, "r2-b")
	requireAlert(t, svc, domain.AlertTypePlacementTarget, "r2-b", "same storage", "r2-a")
	runReplicas(t, svc)
	requireRefusedRow(t, svc, r2Key, "r2-b", "same storage")
	requireAlert(t, svc, domain.AlertTypeReplicaFailed, "r2-b", "same storage")
	if got := providerFiles(t, dataDir, "r2-a"); len(got) != 1 {
		t.Fatalf("r2-a holds %q", got)
	}

	account := storedProvider(t, svc, "r2-b")
	account.Settings = map[string]string{"path": "providers/r2-b"}
	if err := svc.UpsertProviderFromAdmin(t.Context(), account, ""); err != nil {
		t.Fatal(err)
	}
	// The healthy save wakes the owed copy.
	runReplicas(t, svc)
	requireFiles(t, dataDir, map[string]int{"r2-a": 1, "r2-b": 1})
	if got := mustObject(t, svc, "images", r2Key).ReplicaStatus; got != "completed" {
		t.Fatalf("replica status = %s", got)
	}
	if alerts := openAlerts(t, svc); len(alerts) != 0 {
		t.Fatalf("alerts = %+v", alerts)
	}
}

// The owed row names no blob, so neither reads nor cleanups can ever take the
// primary's blob for its own.
func TestTheOwedRowOfASharedTargetNeverTouchesThePrimaryBlob(t *testing.T) {
	t.Run("removing the row keeps the primary", func(t *testing.T) {
		svc, dataDir := sameStorageAsPrimary(t)
		putString(t, svc, "images", r2Key, "content")
		runReplicas(t, svc)
		requireRefusedRow(t, svc, r2Key, "r2-b")
		if err := svc.removeObjectReplica(t.Context(), "images", r2Key, "r2-b"); err != nil {
			t.Fatal(err)
		}
		drainCleanups(t, svc)
		assertContent(t, svc, "images", r2Key, "content")
		requireFiles(t, dataDir, map[string]int{"r2-a": 1})
	})
	t.Run("overwrite and delete queue no cleanup for it", func(t *testing.T) {
		svc, dataDir := sameStorageAsPrimary(t)
		putString(t, svc, "images", r2Key, "first")
		runReplicas(t, svc)
		putString(t, svc, "images", r2Key, "second")
		drainCleanups(t, svc)
		assertContent(t, svc, "images", r2Key, "second")
		requireFiles(t, dataDir, map[string]int{"r2-a": 1})
		deleteKey(t, svc, r2Key)
		jobs, err := svc.Store.ListBlobCleanups(t.Context(), 100)
		if err != nil || slices.ContainsFunc(jobs, func(job domain.BlobCleanup) bool { return job.ProviderAccountID == "r2-b" }) {
			t.Fatalf("cleanups = %+v, %v", jobs, err)
		}
		drainCleanups(t, svc)
		requireFiles(t, dataDir, map[string]int{})
	})
	t.Run("deleting the target account is not blocked by it", func(t *testing.T) {
		svc, _ := sameStorageAsPrimary(t)
		putString(t, svc, "images", r2Key, "content")
		if _, err := svc.SetBucketPlacement(t.Context(), "images", nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := svc.DeleteProvider(t.Context(), "r2-b"); err != nil {
			t.Fatal(err)
		}
		drainCleanups(t, svc)
		assertContent(t, svc, "images", r2Key, "content")
	})
	t.Run("it never serves a read", func(t *testing.T) {
		svc, dataDir := sameStorageAsPrimary(t)
		putString(t, svc, "images", r2Key, "content")
		runReplicas(t, svc)
		removeBlobs(t, dataDir, "r2-a")
		if body, _, err := svc.GetObject(t.Context(), "images", r2Key); err == nil {
			_ = body.Close()
			t.Fatal("a read was served without any copy")
		} else if !strings.Contains(err.Error(), "no completed replicas") {
			t.Fatalf("err = %v", err)
		}
		if _, err := svc.RepairObject(t.Context(), "images", r2Key); err == nil || !strings.Contains(err.Error(), "no readable replica") {
			t.Fatalf("repair = %v", err)
		}
	})
}

func storedProvider(t *testing.T, svc *Service, id string) domain.ProviderAccount {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return account
}

func placementAlertOpen(t *testing.T, svc *Service, providerID string) bool {
	t.Helper()
	return slices.ContainsFunc(openAlerts(t, svc), func(a domain.Alert) bool {
		return a.Type == domain.AlertTypePlacementTarget && a.ProviderAccountID == providerID
	})
}

// A healthy account says nothing about whether it still shares its storage.
func TestAHealthySharedTargetKeepsItsAlert(t *testing.T) {
	for _, fixed := range []string{"r2-b", "r2-a"} {
		t.Run("fixed through "+fixed, func(t *testing.T) {
			svc, _ := sameStorageAsPrimary(t)
			putString(t, svc, "images", r2Key, "content")
			if _, err := svc.TestProviderConnection(t.Context(), "r2-b"); err != nil {
				t.Fatal(err)
			}
			if !placementAlertOpen(t, svc, "r2-b") {
				t.Fatal("a health test resolved an alert whose condition holds")
			}
			if err := svc.UpsertProviderFromAdmin(t.Context(), storedProvider(t, svc, "r2-b"), ""); err != nil {
				t.Fatal(err)
			}
			if !placementAlertOpen(t, svc, "r2-b") {
				t.Fatal("saving the account unchanged resolved the alert")
			}
			account := storedProvider(t, svc, fixed)
			account.Settings = map[string]string{"path": "providers/moved"}
			if fixed == "r2-b" {
				account.Settings["path"] = "providers/r2-b"
			}
			if err := svc.UpsertProviderFromAdmin(t.Context(), account, ""); err != nil {
				t.Fatal(err)
			}
			if placementAlertOpen(t, svc, "r2-b") {
				t.Fatalf("alerts = %+v", openAlerts(t, svc))
			}
		})
	}
}

// An object whose primary is no shard keeps the alert too.
func TestASharedTargetOfAnOffShardPrimaryKeepsItsAlert(t *testing.T) {
	svc, _ := newTopologyService(t, nil)
	if err := svc.ModifyBucket(t.Context(), "images", func(b *domain.Bucket) { b.TrashEnabled, b.TrashRetentionDays = true, 1 }); err != nil {
		t.Fatal(err)
	}
	if object := putString(t, svc, "images", r2Key, "content"); object.ProviderAccountID != "outsider" {
		t.Fatalf("placed on %s", object.ProviderAccountID)
	}
	deleteKey(t, svc, r2Key)
	setTopology(t, svc, pairedTopology())
	changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Settings = map[string]string{"path": "providers/outsider"} })
	trashed, err := svc.Store.ListTrashObjects(t.Context(), 10)
	if err != nil || len(trashed) != 1 {
		t.Fatalf("trash = %+v, %v", trashed, err)
	}
	// Restoring queues the copies of the off-shard primary.
	if _, err := svc.RestoreTrashObject(t.Context(), trashed[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.TestProviderConnection(t.Context(), "r2-b"); err != nil {
		t.Fatal(err)
	}
	if !placementAlertOpen(t, svc, "r2-b") {
		t.Fatal("the alert of an off-shard primary was resolved")
	}
}

// twinTargets makes the two copy targets of the fan out one storage.
func twinTargets(t *testing.T) (*Service, string) {
	t.Helper()
	svc, dataDir := newTopologyService(t, fanOutTopology())
	changeProvider(t, svc, "s3-b", func(p *domain.ProviderAccount) { p.Settings = map[string]string{"path": "providers/r2-b"} })
	return svc, dataDir
}

func TestTargetsThatShareStorageCountAsOneCopy(t *testing.T) {
	// Whichever the worker takes first, the same one holds the copy.
	for _, first := range []string{"r2-b", "s3-b"} {
		t.Run(first+" first", func(t *testing.T) {
			svc, dataDir := twinTargets(t)
			putString(t, svc, "images", r2Key, "content")
			requireTargets(t, svc, r2Key, "r2-b", "s3-b")
			requireAlert(t, svc, domain.AlertTypePlacementTarget, "s3-b", "same storage", "r2-b")
			_ = svc.RunObjectReplication(t.Context(), "images", r2Key, first)
			runReplicas(t, svc)
			if row := replicaRows(t, svc, r2Key)["r2-b"]; row.Status != replicaStatusSucceeded {
				t.Fatalf("row = %+v", row)
			}
			requireRefusedRow(t, svc, r2Key, "s3-b", "same storage", "r2-b")
			requireAlert(t, svc, domain.AlertTypeReplicaFailed, "s3-b", "same storage")
			requireFiles(t, dataDir, map[string]int{"r2-a": 1, "r2-b": 1})
			if got := mustObject(t, svc, "images", r2Key).ReplicaStatus; got != "partial" {
				t.Fatalf("replica status = %s", got)
			}
			if _, err := svc.TestProviderConnection(t.Context(), "s3-b"); err != nil {
				t.Fatal(err)
			}
			if !placementAlertOpen(t, svc, "s3-b") {
				t.Fatal("a health test resolved an alert whose condition holds")
			}
			account := storedProvider(t, svc, "s3-b")
			account.Settings = map[string]string{"path": "providers/s3-b"}
			if err := svc.UpsertProviderFromAdmin(t.Context(), account, ""); err != nil {
				t.Fatal(err)
			}
			if err := svc.RunObjectReplication(t.Context(), "images", r2Key, "s3-b"); err != nil {
				t.Fatal(err)
			}
			requireFiles(t, dataDir, map[string]int{"r2-a": 1, "r2-b": 1, "s3-b": 1})
			if alerts := openAlerts(t, svc); len(alerts) != 0 {
				t.Fatalf("alerts = %+v", alerts)
			}
		})
	}
}

// A twin that takes no writes does not keep the other from holding the copy, and
// does not add a second one when it returns.
func TestADisabledTwinLeavesTheCopyToTheOther(t *testing.T) {
	svc, dataDir := twinTargets(t)
	disableProvider(t, svc, "r2-b")
	putString(t, svc, "images", r2Key, "content")
	runReplicas(t, svc)
	if row := replicaRows(t, svc, r2Key)["s3-b"]; row.Status != replicaStatusSucceeded {
		t.Fatalf("row = %+v", row)
	}
	changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Enabled = true })
	_ = svc.RunObjectReplication(t.Context(), "images", r2Key, "r2-b")
	requireRefusedRow(t, svc, r2Key, "r2-b", "same storage", "s3-b")
	requireFiles(t, dataDir, map[string]int{"r2-a": 1, "r2-b": 1})
}

// duringUploadAdapter runs a change once, while the first upload is in flight.
type duringUploadAdapter struct {
	*provider.LocalAdapter
	during func()
}

func (a *duringUploadAdapter) run() {
	if during := a.during; during != nil {
		a.during = nil
		during()
	}
}

func (a *duringUploadAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	a.run()
	return a.LocalAdapter.Put(ctx, account, input, body)
}

func (a *duringUploadAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func requireOffShardAlert(t *testing.T, svc *Service, primary string, want bool) {
	t.Helper()
	got := slices.ContainsFunc(openAlerts(t, svc), func(a domain.Alert) bool {
		return a.Type == domain.AlertTypePlacementOffShard && a.ProviderAccountID == primary && a.Bucket == "images"
	})
	if got != want {
		t.Fatalf("off-shard alert of %s = %t, want %t: %+v", primary, got, want, openAlerts(t, svc))
	}
}

func onlyShard(shard string, to ...string) *domain.BucketPlacement {
	return &domain.BucketPlacement{Strategy: domain.PlacementStrategyRendezvous, Shards: []domain.PlacementShard{{Provider: shard, Weight: 1}}, Replicas: []domain.PlacementReplicaRule{{To: to}}}
}

func TestAPlacementChangedDuringAnUploadIsFollowedAtCommit(t *testing.T) {
	removed := func(t *testing.T, svc *Service) {
		if _, err := svc.SetBucketPlacement(t.Context(), "images", nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := svc.ModifyBucket(t.Context(), "images", func(b *domain.Bucket) { b.ReplicationProviderIDs = []string{"s3-b"} }); err != nil {
			t.Fatal(err)
		}
	}
	changedTo := func(p *domain.BucketPlacement) func(*testing.T, *Service) {
		return func(t *testing.T, svc *Service) { setTopology(t, svc, p) }
	}
	for _, tt := range []struct {
		name          string
		before        *domain.BucketPlacement
		during        func(*testing.T, *Service)
		primary       string
		targets       []string
		offShardAlert bool
	}{
		{name: "more copies", before: pairedTopology(), during: changedTo(fanOutTopology()), primary: "r2-a", targets: []string{"r2-b", "s3-b"}},
		{name: "primary is no shard any more", before: pairedTopology(), during: changedTo(onlyShard("s3-a", "s3-b")), primary: "r2-a", targets: []string{"s3-b"}, offShardAlert: true},
		{name: "placement added", during: changedTo(fanOutTopology()), primary: "outsider", targets: []string{"r2-b", "s3-b"}, offShardAlert: true},
		{name: "placement removed", before: pairedTopology(), during: removed, primary: "r2-a", targets: []string{"s3-b"}},
		{name: "copies dropped", before: pairedTopology(), during: changedTo(equalShards()), primary: "r2-a"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			providers := topologyProviders()
			for i := range providers {
				providers[i].Kind = string(hookedKind)
			}
			svc, dataDir := newTopologyService(t, tt.before, providers...)
			adapter := &duringUploadAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
			svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
			adapter.during = func() { tt.during(t, svc) }
			object := putString(t, svc, "images", r2Key, "content")
			if object.ProviderAccountID != tt.primary {
				t.Fatalf("placed on %s, want %s", object.ProviderAccountID, tt.primary)
			}
			assertContent(t, svc, "images", r2Key, "content")
			requireTargets(t, svc, r2Key, tt.targets...)
			wantStatus := "none"
			if len(tt.targets) > 0 {
				wantStatus = "pending"
			}
			if got := mustObject(t, svc, "images", r2Key).ReplicaStatus; got != wantStatus || object.ReplicaStatus != wantStatus {
				t.Fatalf("replica status = %s and %s, want %s", got, object.ReplicaStatus, wantStatus)
			}
			requireOffShardAlert(t, svc, tt.primary, tt.offShardAlert)
		})
	}
}

// onceBeforeCommit changes the placement between the decision of a commit and the
// commit itself.
func onceBeforeCommit(t *testing.T, svc *Service, next *domain.BucketPlacement) {
	t.Helper()
	done := false
	svc.beforeContentCommit = func() {
		if done {
			return
		}
		done = true
		// Through the store, as another instance would: it holds no lock here.
		previous, err := svc.Store.BucketPlacement(t.Context(), "images")
		if err != nil {
			t.Fatal(err)
		}
		if written, err := svc.Store.UpdateBucketPlacement(t.Context(), "images", next, next.ReplicaProviders(), previous); err != nil || !written {
			t.Fatal(written, err)
		}
	}
}

func TestRestoresFollowAPlacementChangedBeforeTheirCommit(t *testing.T) {
	for _, source := range []string{"version", "trash"} {
		for _, tt := range []struct {
			name     string
			next     *domain.BucketPlacement
			targets  []string
			offShard bool
		}{
			{name: "more copies", next: fanOutTopology(), targets: []string{"r2-b", "s3-b"}},
			{name: "primary is no shard any more", next: onlyShard("s3-a", "s3-b"), targets: []string{"s3-b"}, offShard: true},
		} {
			t.Run(source+"/"+tt.name, func(t *testing.T) {
				svc, _ := newTopologyService(t, pairedTopology())
				bucket := storedBucket(t, svc, "images")
				bucket.VersioningEnabled, bucket.TrashEnabled, bucket.TrashRetentionDays = source == "version", source == "trash", 1
				if err := svc.SaveBucket(t.Context(), bucket); err != nil {
					t.Fatal(err)
				}
				putString(t, svc, "images", r2Key, "old")
				if source == "version" {
					current := putString(t, svc, "images", r2Key, "new")
					onceBeforeCommit(t, svc, tt.next)
					if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", r2Key, DeleteObjectOptions{VersionID: current.VersionID}); err != nil {
						t.Fatal(err)
					}
				} else {
					deleteKey(t, svc, r2Key)
					trashed, err := svc.Store.ListTrashObjects(t.Context(), 10)
					if err != nil || len(trashed) != 1 {
						t.Fatalf("trash = %+v, %v", trashed, err)
					}
					onceBeforeCommit(t, svc, tt.next)
					restored, err := svc.RestoreTrashObject(t.Context(), trashed[0].ID)
					if err != nil || restored.ReplicaStatus != "pending" {
						t.Fatalf("restored = %+v, %v", restored, err)
					}
				}
				assertContent(t, svc, "images", r2Key, "old")
				requireTargets(t, svc, r2Key, tt.targets...)
				requireOffShardAlert(t, svc, "r2-a", tt.offShard)
			})
		}
	}
}

func TestAMoveFollowsAPlacementChangedBeforeItsCommit(t *testing.T) {
	for _, tt := range []struct {
		name    string
		next    *domain.BucketPlacement
		primary string
		targets []string
	}{
		{name: "more copies", next: fanOutTopology(), primary: "s3-a", targets: []string{"r2-b", "s3-b"}},
		{name: "target is no shard any more", next: onlyShard("r2-a", "r2-b"), primary: "r2-a", targets: []string{"r2-b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, dataDir := newTopologyService(t, equalShards())
			object := putString(t, svc, "images", r2Key, "content")
			onceBeforeCommit(t, svc, tt.next)
			err := svc.migrateObjectToProvider(t.Context(), object, "s3-a", domain.MigrationModeMove)
			if moved := tt.primary == "s3-a"; moved != (err == nil) || !moved && !strings.Contains(err.Error(), "not a shard") {
				t.Fatalf("move = %v", err)
			}
			if got := mustObject(t, svc, "images", r2Key); got.ProviderAccountID != tt.primary {
				t.Fatalf("primary = %s, want %s", got.ProviderAccountID, tt.primary)
			}
			assertContent(t, svc, "images", r2Key, "content")
			if tt.primary == "s3-a" {
				requireTargets(t, svc, r2Key, tt.targets...)
				return
			}
			// The refused move leaves the object and its copies as they were.
			requireTargets(t, svc, r2Key)
			drainCleanups(t, svc)
			requireFiles(t, dataDir, map[string]int{"r2-a": 1})
		})
	}
}

func TestARepairFollowsAPlacementChangedBeforeItsCommit(t *testing.T) {
	svc, dataDir := newTopologyService(t, pairedTopology())
	putString(t, svc, "images", r2Key, "content")
	runReplicas(t, svc)
	removeBlobs(t, dataDir, "r2-a")
	onceBeforeCommit(t, svc, onlyShard("s3-a", "s3-b"))
	result, err := svc.RepairObject(t.Context(), "images", r2Key)
	if err != nil || !result.Repaired || !strings.Contains(result.Message, "not a shard") {
		t.Fatalf("RepairObject() = %+v, %v", result, err)
	}
	assertContent(t, svc, "images", r2Key, "content")
	requireTargets(t, svc, r2Key, "r2-b", "s3-b")
}

// A strategy or weight change loses no protection, but the file still undoes it:
// the startup must say so.
func TestRestartWarnsWhenTheFileUndoesAStrategyOrWeightChange(t *testing.T) {
	for name, change := range map[string]func(*domain.BucketPlacement){
		"strategy": func(p *domain.BucketPlacement) { p.Strategy = domain.PlacementStrategyPriority },
		"weight":   func(p *domain.BucketPlacement) { p.Shards[0].Weight = 5 },
	} {
		t.Run(name, func(t *testing.T) {
			_, start := restartable(t)
			bucket := config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())}
			svc, _, err := start(placementProviders(), bucket)
			if err != nil {
				t.Fatal(err)
			}
			edited := pairedPlacement()
			change(edited)
			if _, err := svc.SetBucketPlacement(t.Context(), "images", edited, nil); err != nil {
				t.Fatal(err)
			}
			if err := svc.Close(); err != nil {
				t.Fatal(err)
			}
			restarted, logged, err := start(placementProviders(), bucket)
			if err != nil {
				t.Fatal(err)
			}
			requirePlacement(t, restarted, "images", pairedPlacement(), "c", "d")
			if !strings.Contains(logged, "WARNING: bootstrap bucket images: the configuration file replaces the stored placement") {
				t.Fatalf("log = %q, want a warning that the file replaces the stored placement", logged)
			}
			if err := restarted.Close(); err != nil {
				t.Fatal(err)
			}
			if _, logged, err = start(placementProviders(), bucket); err != nil || strings.Contains(logged, "replaces the stored") {
				t.Fatalf("unchanged restart: err = %v, log = %q", err, logged)
			}
		})
	}
}
