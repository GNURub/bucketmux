package app

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	placement "github.com/gnurub/bucketmux/internal/router"
	"github.com/gnurub/bucketmux/internal/store"
)

// For two equally weighted shards r2-a and s3-a the frozen ranking puts these
// keys of the bucket "images" first on r2-a and on s3-a.
const (
	r2Key = "b"
	s3Key = "a"
)

// topologyProviders are the two shards, the two replica providers and an
// outsider that every unplaced write would prefer.
func topologyProviders() []config.ProviderConfig {
	return []config.ProviderConfig{localProviderConfig("outsider", 0), localProviderConfig("r2-a", 1), localProviderConfig("s3-a", 1), localProviderConfig("r2-b", 2), localProviderConfig("s3-b", 2)}
}

func equalShards(replicas ...domain.PlacementReplicaRule) *domain.BucketPlacement {
	return &domain.BucketPlacement{
		Strategy: domain.PlacementStrategyRendezvous,
		Shards:   []domain.PlacementShard{{Provider: "r2-a", Weight: 1}, {Provider: "s3-a", Weight: 1}},
		Replicas: replicas,
	}
}

// fanOutTopology keeps three copies of every object.
func fanOutTopology() *domain.BucketPlacement {
	return equalShards(domain.PlacementReplicaRule{To: []string{"r2-b", "s3-b"}})
}

// pairedTopology keeps two.
func pairedTopology() *domain.BucketPlacement {
	return equalShards(domain.PlacementReplicaRule{From: []string{"r2-a"}, To: []string{"r2-b"}}, domain.PlacementReplicaRule{From: []string{"s3-a"}, To: []string{"s3-b"}})
}

func newTopologyService(t *testing.T, topology *domain.BucketPlacement, providers ...config.ProviderConfig) (*Service, string) {
	t.Helper()
	if providers == nil {
		providers = topologyProviders()
	}
	svc, dataDir := newBlobTestService(t, providers, config.BucketConfig{Name: "images"})
	if topology != nil {
		setTopology(t, svc, topology)
	}
	return svc, dataDir
}

func setTopology(t *testing.T, svc *Service, topology *domain.BucketPlacement) {
	t.Helper()
	if _, err := svc.SetBucketPlacement(t.Context(), "images", topology, nil); err != nil {
		t.Fatal(err)
	}
}

func changeProvider(t *testing.T, svc *Service, id string, change func(*domain.ProviderAccount)) {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	change(&account)
	if err := svc.Store.UpsertProvider(t.Context(), account); err != nil {
		t.Fatal(err)
	}
}

func disableProvider(t *testing.T, svc *Service, ids ...string) {
	t.Helper()
	for _, id := range ids {
		changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Enabled = false })
	}
}

// replicaRows maps the replica targets recorded for a key to their status.
func replicaRows(t *testing.T, svc *Service, key string) map[string]domain.ObjectReplica {
	t.Helper()
	replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", key)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]domain.ObjectReplica{}
	for _, replica := range replicas {
		out[replica.ProviderAccountID] = replica
	}
	return out
}

func requireTargets(t *testing.T, svc *Service, key string, want ...string) {
	t.Helper()
	var got []string
	for id := range replicaRows(t, svc, key) {
		got = append(got, id)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("replica targets of %q = %v, want %v", key, got, want)
	}
}

// runReplicas does the work of the replication worker until nothing is due.
func runReplicas(t *testing.T, svc *Service) {
	t.Helper()
	for range 100 {
		replica, claimed, err := svc.Store.ClaimNextObjectReplica(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !claimed {
			return
		}
		// Failures are recorded on the row, which the tests assert.
		_ = svc.RunObjectReplication(t.Context(), replica.Bucket, replica.Key, replica.ProviderAccountID)
	}
	t.Fatal("the replication queue did not drain")
}

func openAlerts(t *testing.T, svc *Service) []domain.Alert {
	t.Helper()
	alerts, err := svc.Store.ListAlerts(t.Context(), domain.AlertStatusOpen, 100)
	if err != nil {
		t.Fatal(err)
	}
	return alerts
}

func requireAlert(t *testing.T, svc *Service, kind string, fragments ...string) {
	t.Helper()
	alerts := openAlerts(t, svc)
	for _, alert := range alerts {
		text := alert.ProviderAccountID + " " + alert.Message
		if alert.Type == kind && !slices.ContainsFunc(fragments, func(f string) bool { return !strings.Contains(text, f) }) {
			return
		}
	}
	t.Fatalf("no open %s alert with %q in %+v", kind, fragments, alerts)
}

// removeBlobs loses every blob of a local provider.
func removeBlobs(t *testing.T, dataDir, id string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(dataDir, "providers", id)); err != nil {
		t.Fatal(err)
	}
}

// writeBlobFile puts a file in a local provider behind BucketMux's back.
func writeBlobFile(t *testing.T, dataDir, id, name, content string) {
	t.Helper()
	path := filepath.Join(dataDir, "providers", id, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// requireFiles asserts the number of blobs each provider stores.
func requireFiles(t *testing.T, dataDir string, want map[string]int) {
	t.Helper()
	for _, id := range []string{"outsider", "r2-a", "s3-a", "r2-b", "s3-b"} {
		if got := providerFiles(t, dataDir, id); len(got) != want[id] {
			t.Fatalf("%s holds %q, want %d blobs", id, got, want[id])
		}
	}
}

func TestPutRoutesToTheShardsAndRecordsTheCopiesOfThePrimary(t *testing.T) {
	for _, tt := range []struct {
		name     string
		topology *domain.BucketPlacement
		// targets of the primaries r2-a and s3-a.
		onR2, onS3 []string
		files      map[string]int
	}{
		{name: "fan out", topology: fanOutTopology(), onR2: []string{"r2-b", "s3-b"}, onS3: []string{"r2-b", "s3-b"}, files: map[string]int{"r2-a": 1, "s3-a": 1, "r2-b": 2, "s3-b": 2}},
		{name: "paired", topology: pairedTopology(), onR2: []string{"r2-b"}, onS3: []string{"s3-b"}, files: map[string]int{"r2-a": 1, "s3-a": 1, "r2-b": 1, "s3-b": 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, dataDir := newTopologyService(t, tt.topology)
			first, second := putString(t, svc, "images", r2Key, "on-r2"), putString(t, svc, "images", s3Key, "on-s3")
			if first.ProviderAccountID != "r2-a" || second.ProviderAccountID != "s3-a" || first.ReplicaStatus != "pending" {
				t.Fatalf("placed on %s and %s", first.ProviderAccountID, second.ProviderAccountID)
			}
			requireTargets(t, svc, r2Key, tt.onR2...)
			requireTargets(t, svc, s3Key, tt.onS3...)
			runReplicas(t, svc)
			drainCleanups(t, svc)
			requireFiles(t, dataDir, tt.files)
			if got := mustObject(t, svc, "images", r2Key).ReplicaStatus; got != "completed" {
				t.Fatalf("replica status = %s", got)
			}
		})
	}
}

// A disabled preferred shard spills to the other shard, which then determines the
// copies. With every shard out the write is refused: nothing else takes it.
func TestPutNeverWritesAPrimaryOutsideTheShards(t *testing.T) {
	svc, dataDir := newTopologyService(t, pairedTopology())
	putString(t, svc, "images", r2Key, "first")
	runReplicas(t, svc)
	disableProvider(t, svc, "r2-a")
	moved := putString(t, svc, "images", r2Key, "second")
	if moved.ProviderAccountID != "s3-a" {
		t.Fatalf("placed on %s, want s3-a", moved.ProviderAccountID)
	}
	requireTargets(t, svc, r2Key, "s3-b")
	runReplicas(t, svc)
	drainCleanups(t, svc)
	// The overwrite left no copy of the previous content anywhere.
	requireFiles(t, dataDir, map[string]int{"s3-a": 1, "s3-b": 1})
	disableProvider(t, svc, "s3-a")
	_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: r2Key, Size: 5}, strings.NewReader("third"))
	if !errors.Is(err, placement.ErrNoProviderAvailable) {
		t.Fatalf("error = %v, want ErrNoProviderAvailable", err)
	}
	assertContent(t, svc, "images", r2Key, "second")
	requireFiles(t, dataDir, map[string]int{"s3-a": 1, "s3-b": 1})
}

// shardOutageAdapter fails the uploads to one account as an outage would.
type shardOutageAdapter struct {
	*provider.LocalAdapter
	account string
}

func (a *shardOutageAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	if account.ID == a.account {
		return domain.StoredObject{}, &provider.Error{Op: "put", Kind: provider.FailureUnavailable, StatusCode: 503, Err: errors.New("outage")}
	}
	return a.LocalAdapter.Put(ctx, account, input, body)
}

func (a *shardOutageAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func TestAFailedUploadFailsOverOnlyToTheOtherShard(t *testing.T) {
	providers := topologyProviders()
	for i := range providers {
		providers[i].Kind = string(hookedKind)
	}
	svc, dataDir := newTopologyService(t, fanOutTopology(), providers...)
	adapter := &shardOutageAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), account: "r2-a"}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
	if got := putString(t, svc, "images", r2Key, "content"); got.ProviderAccountID != "s3-a" {
		t.Fatalf("placed on %s, want s3-a", got.ProviderAccountID)
	}
	// The failure paused r2-a, which later writes skip too.
	if got := putString(t, svc, "images", "images-2", "content"); got.ProviderAccountID != "s3-a" {
		t.Fatalf("placed on %s, want s3-a", got.ProviderAccountID)
	}
}

func TestPutIsAcceptedWhileReplicaTargetsAreDownOrFull(t *testing.T) {
	svc, dataDir := newTopologyService(t, fanOutTopology())
	disableProvider(t, svc, "r2-b")
	changeProvider(t, svc, "s3-b", func(p *domain.ProviderAccount) { p.CapacityBytes = 1 })
	if got := putString(t, svc, "images", r2Key, "content"); got.ProviderAccountID != "r2-a" {
		t.Fatalf("placed on %s", got.ProviderAccountID)
	}
	requireTargets(t, svc, r2Key, "r2-b", "s3-b")
	runReplicas(t, svc)
	requireFiles(t, dataDir, map[string]int{"r2-a": 1})
	// A disabled target of a placement leaves copies missing, which an alert says.
	requireAlert(t, svc, domain.AlertTypePlacementTarget, "r2-b", "disabled")
	// Enabling it again resolves the alert and brings the copy.
	account, err := svc.Store.GetProvider(t.Context(), "r2-b")
	if err != nil {
		t.Fatal(err)
	}
	account.Enabled = true
	if err := svc.UpsertProviderFromAdmin(t.Context(), account, ""); err != nil {
		t.Fatal(err)
	}
	if alerts := openAlerts(t, svc); slices.ContainsFunc(alerts, func(a domain.Alert) bool { return a.Type == domain.AlertTypePlacementTarget }) {
		t.Fatalf("alerts = %+v", alerts)
	}
	runReplicas(t, svc)
	requireFiles(t, dataDir, map[string]int{"r2-a": 1, "r2-b": 1})
}

// Every write path that makes content current asks the placement about the actual
// primary. A primary that is no shard, as of older or migrated objects, gets the
// union of all targets, so that no object loses its extra copies.
func TestRestoresCopyToTheTargetsOfTheActualPrimary(t *testing.T) {
	for _, tt := range []struct {
		name     string
		primary  string
		topology *domain.BucketPlacement
		want     []string
	}{
		{name: "shard of a paired placement", primary: "s3-a", topology: pairedTopology(), want: []string{"s3-b"}},
		{name: "primary that is no shard", primary: "outsider", topology: pairedTopology(), want: []string{"r2-b", "s3-b"}},
		{name: "primary that is a target", primary: "r2-b", topology: pairedTopology(), want: []string{"s3-b"}},
		{name: "shard that no rule covers", primary: "s3-a", topology: equalShards(domain.PlacementReplicaRule{From: []string{"r2-a"}, To: []string{"r2-b"}}), want: nil},
	} {
		for _, source := range []string{"version", "trash"} {
			t.Run(tt.name+"/"+source, func(t *testing.T) {
				svc, _ := newTopologyService(t, nil)
				bucket := storedBucket(t, svc, "images")
				bucket.VersioningEnabled, bucket.TrashEnabled = source == "version", source == "trash"
				if bucket.TrashEnabled {
					bucket.TrashRetentionDays = 1
				}
				if err := svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
					t.Fatal(err)
				}
				// Without a placement only the enabled providers decide where the
				// old object goes.
				for _, id := range []string{"outsider", "r2-a", "s3-a", "r2-b", "s3-b"} {
					changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Enabled = id == tt.primary })
				}
				old := putString(t, svc, "images", r2Key, "old")
				for _, id := range []string{"outsider", "r2-a", "s3-a", "r2-b", "s3-b"} {
					changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Enabled = true })
				}
				if source == "version" {
					setTopology(t, svc, tt.topology)
					current := putString(t, svc, "images", r2Key, "new")
					if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", r2Key, DeleteObjectOptions{VersionID: current.VersionID}); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := svc.DeleteObject(t.Context(), "images", r2Key); err != nil {
						t.Fatal(err)
					}
					setTopology(t, svc, tt.topology)
					trashed, err := svc.Store.ListTrashObjects(t.Context(), 10)
					if err != nil || len(trashed) != 1 {
						t.Fatalf("trash = %+v, %v", trashed, err)
					}
					if _, err := svc.RestoreTrashObject(t.Context(), trashed[0].ID); err != nil {
						t.Fatal(err)
					}
				}
				restored := mustObject(t, svc, "images", r2Key)
				if restored.ProviderAccountID != old.ProviderAccountID || restored.ProviderAccountID != tt.primary {
					t.Fatalf("restored on %s, want %s", restored.ProviderAccountID, tt.primary)
				}
				requireTargets(t, svc, r2Key, tt.want...)
				if wantStatus := map[bool]string{true: "pending", false: "none"}[len(tt.want) > 0]; restored.ReplicaStatus != wantStatus {
					t.Fatalf("replica status = %s, want %s", restored.ReplicaStatus, wantStatus)
				}
			})
		}
	}
}

// Accounts can change after the placement was validated.
func TestATargetThatBecameThePrimaryStorageNeverGetsACopyThere(t *testing.T) {
	svc, dataDir := newTopologyService(t, fanOutTopology())
	changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Settings = map[string]string{"path": "providers/r2-a"} })
	putString(t, svc, "images", r2Key, "content")
	requireTargets(t, svc, r2Key, "r2-b", "s3-b")
	requireAlert(t, svc, domain.AlertTypePlacementTarget, "r2-b", "same storage", "r2-a")
	// For the other shard it is still a separate storage.
	putString(t, svc, "images", s3Key, "content")
	requireTargets(t, svc, s3Key, "r2-b", "s3-b")
	runReplicas(t, svc)
	if got := providerFiles(t, dataDir, "r2-a"); len(got) != 2 {
		t.Fatalf("r2-a holds %q: the primary of %q and the copy of %q through r2-b", got, r2Key, s3Key)
	}
}

// A recorded copy is checked again when it is made.
func TestTheWorkerRefusesACopyThatTheAccountsNoLongerAllow(t *testing.T) {
	for _, tt := range []struct {
		name, want   string
		break_, mend map[string]string
	}{
		{name: "same storage as the primary", want: "same storage", break_: map[string]string{"path": "providers/r2-a"}, mend: map[string]string{"path": "providers/r2-b"}},
		{name: "staging role", want: "staging", break_: map[string]string{"path": "providers/r2-b", "role": "staging"}, mend: map[string]string{"path": "providers/r2-b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, dataDir := newTopologyService(t, pairedTopology())
			putString(t, svc, "images", r2Key, "content")
			changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Settings = tt.break_ })
			runReplicas(t, svc)
			row := replicaRows(t, svc, r2Key)["r2-b"]
			if row.Status != replicaStatusPending || !strings.Contains(row.Error, tt.want) || !row.NextAttemptAt.After(time.Now()) {
				t.Fatalf("row = %+v", row)
			}
			requireAlert(t, svc, domain.AlertTypeReplicaFailed, "r2-b", tt.want)
			requireFiles(t, dataDir, map[string]int{"r2-a": 1})
			changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Settings = tt.mend })
			if err := svc.RunObjectReplication(t.Context(), "images", r2Key, "r2-b"); err != nil {
				t.Fatal(err)
			}
			requireFiles(t, dataDir, map[string]int{"r2-a": 1, "r2-b": 1})
			if alerts := openAlerts(t, svc); len(alerts) != 0 {
				t.Fatalf("alerts = %+v", alerts)
			}
		})
	}
}

func TestACopyMigrationNeverRecordsACopyOnThePrimaryStorage(t *testing.T) {
	svc, _ := newTopologyService(t, equalShards())
	object := putString(t, svc, "images", r2Key, "content")
	changeProvider(t, svc, "r2-b", func(p *domain.ProviderAccount) { p.Settings = map[string]string{"path": "providers/r2-a"} })
	if err := svc.migrateObjectToProvider(t.Context(), object, "r2-b", domain.MigrationModeCopy); err == nil || !strings.Contains(err.Error(), "same storage") {
		t.Fatalf("copy = %v", err)
	}
	requireTargets(t, svc, r2Key)
}

// Replication of an object whose bucket row is missing keeps working, as before
// the worker read the bucket.
func TestReplicationDoesNotRequireTheBucketRow(t *testing.T) {
	svc, dataDir := newTopologyService(t, nil)
	bucket := storedBucket(t, svc, "images")
	bucket.ReplicationEnabled, bucket.ReplicationProviderIDs = true, []string{"r2-b"}
	if err := svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	putString(t, svc, "images", r2Key, "content")
	execSQL(t, dataDir, `DELETE FROM buckets WHERE name = 'images'`)
	runReplicas(t, svc)
	if row := replicaRows(t, svc, r2Key)["r2-b"]; row.Status != replicaStatusSucceeded {
		t.Fatalf("row = %+v", row)
	}
}

// A deleted target keeps its row, which fails for good with an alert, so that the
// missing copy is visible. A disabled or staging one is recorded for later.
func TestDeletedDisabledAndStagingTargetsStayVisible(t *testing.T) {
	svc, dataDir := newTopologyService(t, fanOutTopology())
	// DeleteProvider refuses this; an older release does not.
	execSQL(t, dataDir, `DELETE FROM provider_accounts WHERE id = 'r2-b'`)
	changeProvider(t, svc, "s3-b", func(p *domain.ProviderAccount) { p.Settings["role"] = "staging" })
	putString(t, svc, "images", r2Key, "content")
	requireTargets(t, svc, r2Key, "r2-b", "s3-b")
	runReplicas(t, svc)
	rows := replicaRows(t, svc, r2Key)
	if rows["r2-b"].Status != replicaStatusFailed || rows["s3-b"].Status != replicaStatusPending {
		t.Fatalf("rows = %+v", rows)
	}
	requireAlert(t, svc, domain.AlertTypeReplicaFailed, "r2-b", "no longer exists")
	requireAlert(t, svc, domain.AlertTypeReplicaFailed, "s3-b", "staging")
}

// A staging shard takes no primaries.
func TestAStagingShardTakesNoWrites(t *testing.T) {
	svc, _ := newTopologyService(t, fanOutTopology())
	changeProvider(t, svc, "r2-a", func(p *domain.ProviderAccount) { p.Settings["role"] = "staging" })
	if got := putString(t, svc, "images", r2Key, "content"); got.ProviderAccountID != "s3-a" {
		t.Fatalf("placed on %s", got.ProviderAccountID)
	}
}

// A placement may cost one insert per replica target on the PUT path and nothing
// else: it is compared with the same bucket replicating to the same targets
// without one, and with the budget of a basic bucket.
func TestPlacedPutsStayWithinTheStatementBudget(t *testing.T) {
	count := func(svc *Service, content string) (statements, writes uint64) {
		ctx, counter := store.WithStatementCounter(t.Context())
		writes = writeTransactions(svc, func() {
			if _, err := svc.PutObject(ctx, domain.PutObjectInput{Bucket: "images", Key: r2Key, Size: int64(len(content))}, strings.NewReader(content)); err != nil {
				t.Fatal(err)
			}
		})
		return counter.Statements(), writes
	}
	only := func() []config.ProviderConfig {
		return []config.ProviderConfig{localProviderConfig("r2-a", 1), localProviderConfig("s3-a", 2), localProviderConfig("r2-b", 3), localProviderConfig("s3-b", 4)}
	}
	legacy, _ := newBlobTestService(t, only(), config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{"r2-b", "s3-b"}})
	placed, _ := newTopologyService(t, fanOutTopology(), only()...)
	for _, svc := range []*Service{legacy, placed} {
		putString(t, svc, "images", "seed", "seed")
	}
	for _, step := range []struct {
		name, content string
		want          uint64
	}{{name: "put new key", content: "first", want: 16 + 2}, {name: "overwrite", content: "second"}} {
		wantStatements, wantWrites := count(legacy, step.content)
		statements, writes := count(placed, step.content)
		if step.want != 0 && statements != step.want {
			t.Errorf("%s: %d statements, want %d", step.name, statements, step.want)
		}
		if statements != wantStatements || writes != wantWrites || writes != 2 {
			t.Errorf("%s: placed = %d statements in %d write transactions, legacy = %d in %d", step.name, statements, writes, wantStatements, wantWrites)
		}
	}
}

// requireNoReclaimWait fails the test if the write waited for pending cleanups.
func requireNoReclaimWait(t *testing.T, svc *Service) {
	t.Helper()
	svc.onReclaimBaseline = func(bool) { t.Error("the write waited for pending cleanups") }
}

// smallShards are two shards with room for ten bytes each.
func smallShards(t *testing.T, strategy string, change func(*config.ProviderConfig)) (*Service, string) {
	t.Helper()
	first, second := localProviderConfig("r2-a", 1), localProviderConfig("s3-a", 2)
	first.CapacityBytes, second.CapacityBytes = 10, 10
	if change != nil {
		change(&first)
		change(&second)
	}
	outsider := localProviderConfig("outsider", 0)
	topology := equalShards()
	topology.Strategy = strategy
	return newTopologyService(t, topology, outsider, first, second)
}

// Rendezvous shards are equally preferred: bytes that a pending cleanup holds on
// the first ranked shard are not waited for while the other one has room.
func TestAPendingCleanupOnTheRankedShardDoesNotDelayAWriteAnotherShardTakes(t *testing.T) {
	t.Run("refused by the router", func(t *testing.T) {
		svc, _ := smallShards(t, domain.PlacementStrategyRendezvous, nil)
		putString(t, svc, "images", r2Key, "12345678")
		deleteKey(t, svc, r2Key)
		requireNoReclaimWait(t, svc)
		if got := putString(t, svc, "images", r2Key, "abcdefgh"); got.ProviderAccountID != "s3-a" {
			t.Fatalf("placed on %s, want s3-a", got.ProviderAccountID)
		}
	})
	t.Run("refused by the reservation", func(t *testing.T) {
		// The router ignores the quota margin, which the reservation applies.
		svc, _ := smallShards(t, domain.PlacementStrategyRendezvous, func(p *config.ProviderConfig) { p.Settings["quota_margin_bytes"] = "1" })
		putString(t, svc, "images", r2Key, "1234")
		deleteKey(t, svc, r2Key)
		requireNoReclaimWait(t, svc)
		// Six bytes fit what r2-a has free, but not with the margin.
		if got := putString(t, svc, "images", r2Key, "abcdef"); got.ProviderAccountID != "s3-a" {
			t.Fatalf("placed on %s, want s3-a", got.ProviderAccountID)
		}
	})
}

// With the priority strategy the shard order is a preference, so the preferred
// shard keeps its short chance to release its bytes.
func TestThePriorityStrategyReclaimsOnThePreferredShardBeforeSpillingOver(t *testing.T) {
	svc, _ := smallShards(t, domain.PlacementStrategyPriority, nil)
	putString(t, svc, "images", r2Key, "12345678")
	deleteKey(t, svc, r2Key)
	svc.reclaimFallbackWaitFor = 30 * time.Second
	if got := putString(t, svc, "images", r2Key, "abcdefgh"); got.ProviderAccountID != "r2-a" {
		t.Fatalf("placed on %s, want r2-a", got.ProviderAccountID)
	}
}

// When no shard can take the write, the cleanups of all of them are waited for,
// and a provider outside the shards still gets nothing.
func TestAWriteNoShardCanTakeWaitsForTheCleanupsOfTheShards(t *testing.T) {
	for _, strategy := range []string{domain.PlacementStrategyRendezvous, domain.PlacementStrategyPriority} {
		t.Run(strategy, func(t *testing.T) {
			svc, dataDir := smallShards(t, strategy, nil)
			// One key per shard, whatever the strategy prefers.
			putString(t, svc, "images", r2Key, "12345678")
			putString(t, svc, "images", s3Key, "87654321")
			full := map[string]string{mustObject(t, svc, "images", r2Key).ProviderAccountID: r2Key, mustObject(t, svc, "images", s3Key).ProviderAccountID: s3Key}
			if len(full) != 2 {
				t.Fatalf("both seeds landed on one shard: %v", full)
			}
			svc.reclaimWaitFor = 30 * time.Second
			_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "third", Size: 8}, strings.NewReader("abcdefgh"))
			if !errors.Is(err, placement.ErrNoProviderAvailable) {
				t.Fatalf("error = %v", err)
			}
			deleteKey(t, svc, full["s3-a"])
			if got := putString(t, svc, "images", "third", "abcdefgh"); got.ProviderAccountID != "s3-a" {
				t.Fatalf("placed on %s, want s3-a", got.ProviderAccountID)
			}
			requireFiles(t, dataDir, map[string]int{"r2-a": 1, "s3-a": 1})
		})
	}
}

func TestMovesStayWithinTheShardsAndOweTheCopiesOfTheNewPrimary(t *testing.T) {
	svc, dataDir := newTopologyService(t, pairedTopology())
	ctx := t.Context()
	putString(t, svc, "images", r2Key, "content")
	runReplicas(t, svc)
	move := func(source, target string) CreateMigrationJobInput {
		return CreateMigrationJobInput{Bucket: "images", SourceProviderID: source, TargetProviderID: target, Mode: domain.MigrationModeMove, Confirm: MigrationMoveConfirmationPhrase}
	}
	if _, err := svc.CreateMigrationJob(ctx, move("r2-a", "outsider")); err == nil || !strings.Contains(err.Error(), "not a shard") {
		t.Fatalf("a move outside the shards: %v", err)
	}
	// A copy writes no primary, so any target is allowed.
	if _, err := svc.CreateMigrationJob(ctx, CreateMigrationJobInput{Bucket: "images", SourceProviderID: "r2-a", TargetProviderID: "outsider", Mode: domain.MigrationModeCopy}); err != nil {
		t.Fatal(err)
	}
	job, err := svc.CreateMigrationJob(ctx, move("r2-a", "s3-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RunMigrationJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if got := mustObject(t, svc, "images", r2Key); got.ProviderAccountID != "s3-a" || got.ReplicaStatus != "partial" {
		t.Fatalf("object = %+v", got)
	}
	// The copy on r2-b stays although the new primary does not ask for it.
	requireTargets(t, svc, r2Key, "r2-b", "s3-b")
	if rows := replicaRows(t, svc, r2Key); rows["r2-b"].Status != replicaStatusSucceeded || rows["s3-b"].Status != replicaStatusPending {
		t.Fatalf("rows = %+v", rows)
	}
	runReplicas(t, svc)
	drainCleanups(t, svc)
	requireFiles(t, dataDir, map[string]int{"s3-a": 1, "r2-b": 1, "s3-b": 1})
	// Moving onto a target of the new primary never records it as its own copy.
	job, err = svc.CreateMigrationJob(ctx, move("s3-a", "r2-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RunMigrationJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	requireTargets(t, svc, r2Key, "r2-b", "s3-b")
	if rows := replicaRows(t, svc, r2Key); rows["r2-b"].Status != replicaStatusSucceeded || rows["s3-b"].Status != replicaStatusSucceeded {
		t.Fatalf("existing copies must stay as they are: %+v", rows)
	}
}

// The placement may be set after the job was created.
func TestARunningMoveNeverLeavesTheShards(t *testing.T) {
	svc, dataDir := newTopologyService(t, nil)
	ctx := t.Context()
	disableProvider(t, svc, "r2-a", "s3-a", "r2-b", "s3-b")
	putString(t, svc, "images", r2Key, "content")
	for _, id := range []string{"r2-a", "s3-a", "r2-b", "s3-b"} {
		changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Enabled = true })
	}
	job, err := svc.CreateMigrationJob(ctx, CreateMigrationJobInput{Bucket: "images", SourceProviderID: "outsider", TargetProviderID: "r2-b", Mode: domain.MigrationModeMove, Confirm: MigrationMoveConfirmationPhrase})
	if err != nil {
		t.Fatal(err)
	}
	setTopology(t, svc, fanOutTopology())
	if err := svc.RunMigrationJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if job, err = svc.Store.GetMigrationJob(ctx, job.ID); err != nil || job.Status != domain.MigrationStatusFailed || !strings.Contains(job.LastError, "not a shard") {
		t.Fatalf("job = %+v, %v", job, err)
	}
	requireFiles(t, dataDir, map[string]int{"outsider": 1})
}

// Repair restores a primary where it is, which for older objects is outside the
// shards: it says so, and owes the copies of that primary.
func TestRepairSaysWhenThePrimaryIsNoShardAndOwesItsCopies(t *testing.T) {
	for _, tt := range []struct {
		primary string
		want    []string
		says    bool
	}{
		{primary: "outsider", want: []string{"r2-b", "s3-b"}, says: true},
		{primary: "r2-a", want: []string{"r2-b"}},
	} {
		t.Run(tt.primary, func(t *testing.T) {
			svc, dataDir := newTopologyService(t, nil)
			for _, id := range []string{"outsider", "r2-a", "s3-a", "r2-b", "s3-b"} {
				changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Enabled = id == tt.primary })
			}
			object := putString(t, svc, "images", r2Key, "content")
			for _, id := range []string{"outsider", "r2-a", "s3-a", "r2-b", "s3-b"} {
				changeProvider(t, svc, id, func(p *domain.ProviderAccount) { p.Enabled = true })
			}
			// One copy exists before the placement, from a copy migration.
			if err := svc.migrateObjectToProvider(t.Context(), object, "s3-b", domain.MigrationModeCopy); err != nil {
				t.Fatal(err)
			}
			setTopology(t, svc, pairedTopology())
			removeBlobs(t, dataDir, tt.primary)
			result, err := svc.RepairObject(t.Context(), "images", r2Key)
			if err != nil || !result.Repaired {
				t.Fatalf("RepairObject() = %+v, %v", result, err)
			}
			if got := strings.Contains(result.Message, "not a shard"); got != tt.says {
				t.Fatalf("message = %q", result.Message)
			}
			want := slices.Clone(tt.want)
			if !slices.Contains(want, "s3-b") {
				want = append(want, "s3-b")
			}
			requireTargets(t, svc, r2Key, want...)
			if rows := replicaRows(t, svc, r2Key); rows["s3-b"].Status != replicaStatusSucceeded || rows[tt.want[0]].Status == "" {
				t.Fatalf("rows = %+v", rows)
			}
			if got := mustObject(t, svc, "images", r2Key); got.ReplicaStatus != "partial" {
				t.Fatalf("replica status = %s", got.ReplicaStatus)
			}
		})
	}
}

// Import records blobs where they already are, which may be outside the shards,
// and queues no copies: it says what is missing.
func TestImportingUnderAPlacementSaysWhatIsMissing(t *testing.T) {
	for _, tt := range []struct {
		source, alert string
		topology      *domain.BucketPlacement
	}{
		{source: "outsider", topology: fanOutTopology(), alert: domain.AlertTypePlacementOffShard},
		{source: "r2-a", topology: fanOutTopology(), alert: domain.AlertTypePlacementMissingCopies},
		{source: "r2-a", topology: equalShards()},
	} {
		source := tt.source
		t.Run(source+"/"+tt.alert, func(t *testing.T) {
			svc, dataDir := newTopologyService(t, tt.topology)
			writeBlobFile(t, dataDir, source, "storage/found.txt", "found")
			job, err := svc.CreateInventoryJob(t.Context(), CreateInventoryJobInput{ProviderAccountID: source, Bucket: "images", Mode: domain.InventoryModeImport})
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.RunInventoryJob(t.Context(), job.ID); err != nil {
				t.Fatal(err)
			}
			if got := mustObject(t, svc, "images", "found.txt"); got.ProviderAccountID != source {
				t.Fatalf("object = %+v", got)
			}
			requireTargets(t, svc, "found.txt")
			if tt.alert != "" {
				requireAlert(t, svc, tt.alert, source, "1 object", "images")
			} else if alerts := openAlerts(t, svc); len(alerts) != 0 {
				t.Fatalf("alerts = %+v", alerts)
			}
		})
	}
}

func TestThePlanAndTheCostAdviceFollowThePlacement(t *testing.T) {
	svc, _ := newTopologyService(t, nil)
	ctx := t.Context()
	plan := func(bucket string) map[string]ProviderPlacementPlan {
		t.Helper()
		got, err := svc.PlanPlacement(ctx, bucket, 10)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]ProviderPlacementPlan{}
		for _, candidate := range got.Providers {
			out[candidate.ProviderAccountID] = candidate
		}
		return out
	}
	if got := plan("images"); !got["outsider"].Recommended {
		t.Fatalf("plan = %+v", got)
	}
	setTopology(t, svc, fanOutTopology())
	got, err := svc.PlanPlacement(ctx, "images", 10)
	if err != nil || !strings.Contains(got.Note, "per object key") {
		t.Fatalf("plan = %+v, %v", got, err)
	}
	for id, candidate := range plan("images") {
		isShard := id == "r2-a" || id == "s3-a"
		// No single provider can be recommended for every key.
		if candidate.Eligible != isShard || candidate.Recommended || !isShard && !strings.Contains(candidate.Reason, "not a shard") {
			t.Fatalf("%s = %+v", id, candidate)
		}
	}
	if got := plan("other"); !got["outsider"].Recommended {
		t.Fatalf("another bucket = %+v", got)
	}
	byPriority := fanOutTopology()
	byPriority.Strategy = domain.PlacementStrategyPriority
	setTopology(t, svc, byPriority)
	if got := plan("images"); !got["r2-a"].Recommended || got["outsider"].Recommended {
		t.Fatalf("priority plan = %+v", got)
	}

	putString(t, svc, "images", r2Key, "content")
	changeProvider(t, svc, "r2-a", func(p *domain.ProviderAccount) { p.Settings["cost_per_gb_month"] = "9" })
	advice, err := svc.CostOptimizations(ctx)
	if err != nil || len(advice) != 1 || advice[0].SourceProviderID != "r2-a" || !strings.Contains(advice[0].Note, "not a shard") || !strings.Contains(advice[0].Note, "images") {
		t.Fatalf("advice = %+v, %v", advice, err)
	}
}

func TestThePlacementReportSaysRoutingIsEnforced(t *testing.T) {
	svc, _ := newTopologyService(t, fanOutTopology())
	report, err := svc.BucketPlacementReport(t.Context(), "images")
	if err != nil || !report.RoutingEnforced || strings.Contains(strings.Join(report.Warnings, "\n"), "not implemented") {
		t.Fatalf("report = %+v, %v", report, err)
	}
}
