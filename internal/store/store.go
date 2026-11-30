package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gnurub/bucketmux/internal/config"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "turso.tech/database/tursogo"

	"github.com/gnurub/bucketmux/internal/domain"
)

type dialect string

const (
	dialectTurso         dialect = "turso"
	dialectPostgres      dialect = "postgres"
	postgresSchemaLockID int64   = 7334247568550895608
)

type Store struct {
	db *sql.DB
	// writer runs every write made after Open. For the embedded database it is a
	// connection of its own; for PostgreSQL it is db.
	writer        *sql.DB
	dialect       dialect
	vectorBackend string
	vectorConfig  config.VectorSearchConfig
	// writes counts write transactions, the dominant cost of the hot paths.
	writes atomic.Uint64
	// replicaClaims counts replica claims, which share them between new copies
	// and retries.
	replicaClaims atomic.Uint64
	// writeGate queues the writers of the embedded database; nil for PostgreSQL.
	writeGate *writeGate
}

// WriteTransactions returns how many write transactions, explicit or
// autocommit, this store has started.
func (s *Store) WriteTransactions() uint64 { return s.writes.Load() }

// begin starts a write transaction. The caller must defer end, which rolls back
// what was not committed and lets the next writer in.
func (s *Store) begin(ctx context.Context) (tx *sql.Tx, end func(), err error) {
	s.writes.Add(1)
	leave, err := s.writeGate.enter(ctx)
	if err != nil {
		return nil, nil, err
	}
	if tx, err = s.writer.BeginTx(ctx, nil); err != nil {
		leave()
		return nil, nil, err
	}
	return tx, func() {
		defer leave()
		_ = tx.Rollback()
	}, nil
}

func Open(path string) (*Store, error) {
	return OpenTurso(path)
}

func OpenConfig(cfg config.StoreConfig, legacyDBPath string) (*Store, error) {
	if cfg.Kind == "" {
		cfg.Kind = "sqlite"
	}
	switch cfg.Kind {
	case "sqlite":
		// The public backend remains sqlite. Turso is the internal SQLite-
		// compatible engine; the former modernc driver is not linked.
		path := cfg.SQLite.Path
		if path == "" {
			path = legacyDBPath
		}
		return openTurso(path, cfg.SQLite.MaxOpenConns, cfg.SQLite.MaxIdleConns)
	case "postgres":
		return openPostgres(cfg.Postgres, cfg.VectorSearch)
	default:
		return nil, fmt.Errorf("unknown store kind %q", cfg.Kind)
	}
}

func OpenSQLite(path string) (*Store, error) {
	return OpenTurso(path)
}

func OpenTurso(path string) (*Store, error) {
	return openTurso(path, 10, 10)
}

func openTurso(path string, maxOpenConns, maxIdleConns int) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("turso database path is required")
	}
	if name, _, _ := strings.Cut(path, "?"); name == ":memory:" {
		// The writer and every pooled reader would each get an empty database,
		// and the index would not survive a discarded connection.
		return nil, errors.New("turso: in-memory databases are not supported; configure a file path")
	}
	dsn := fmt.Sprintf("%s?_busy_timeout=%d", path, tursoBusyTimeout.Milliseconds())
	db, err := newTursoDB(dsn)
	if err != nil {
		return nil, fmt.Errorf("open turso: %w", err)
	}
	// Turso runs in-process and exposes database/sql. A bounded pool avoids
	// connection churn while retaining parallel reads for mixed object traffic.
	if maxOpenConns <= 0 {
		maxOpenConns = 10
	}
	if maxIdleConns <= 0 {
		maxIdleConns = maxOpenConns
	}
	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxIdleConns)
	// The one writer whose turn it is must not queue behind readers for a
	// connection, so it has its own, in addition to the configured pool.
	writer, err := newTursoDB(dsn)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open turso writer: %w", err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	s := &Store{db: db, writer: writer, dialect: dialectTurso, vectorBackend: "turso-native", writeGate: newWriteGate(tursoBusyTimeout)}
	if err := db.PingContext(context.Background()); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("ping turso: %w", err)
	}
	var journalMode string
	if err := db.QueryRowContext(context.Background(), `PRAGMA journal_mode = WAL`).Scan(&journalMode); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("enable turso WAL journal: %w", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		_ = s.Close()
		return nil, fmt.Errorf("enable turso WAL journal: database selected %q", journalMode)
	}
	if err := s.migrate(context.Background()); err != nil {
		_ = s.Close()
		return nil, err
	}
	if err := s.configureTursoVectors(context.Background()); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func OpenPostgres(cfg config.PostgresStoreConfig) (*Store, error) {
	return openPostgres(cfg, config.VectorSearchConfig{Backend: "auto", HNSWM: 16, EFConstruction: 64, EFSearch: 100, MaxScanTuples: 20_000, MaxProfiles: 64})
}

func openPostgres(cfg config.PostgresStoreConfig, vectorConfig config.VectorSearchConfig) (*Store, error) {
	db, err := sql.Open("pgx", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	normalizeVectorConfig(&vectorConfig)
	s := &Store{db: db, writer: db, dialect: dialectPostgres, vectorBackend: "exact", vectorConfig: vectorConfig}
	if err := db.PingContext(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.configurePGVector(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s.writer == s.db {
		return s.db.Close()
	}
	return errors.Join(s.writer.Close(), s.db.Close())
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	s.writes.Add(1)
	leave, err := s.writeGate.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return s.writer.ExecContext(ctx, s.rebind(query), args...)
}

func (s *Store) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.db.QueryContext(ctx, s.rebind(query), args...)
}

func (s *Store) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return s.db.QueryRowContext(ctx, s.rebind(query), args...)
}

func (s *Store) rebind(query string) string {
	if s.dialect != dialectPostgres {
		return query
	}
	var builder strings.Builder
	builder.Grow(len(query) + 8)
	placeholder := 1
	for _, ch := range query {
		if ch == '?' {
			builder.WriteByte('$')
			builder.WriteString(strconv.Itoa(placeholder))
			placeholder++
			continue
		}
		builder.WriteRune(ch)
	}
	return builder.String()
}

func (s *Store) migrate(ctx context.Context) error {
	if err := s.migrateSchema(ctx); err != nil {
		return err
	}
	return s.applyDataUpgrades(ctx)
}

func (s *Store) migrateSchema(ctx context.Context) error {
	if s.dialect == dialectPostgres {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin postgres migration: %w", err)
		}
		defer func() { _ = tx.Rollback() }()
		// PostgreSQL's IF NOT EXISTS checks are not atomic across concurrent DDL.
		// Serialize schema setup so multiple BucketMux replicas can safely start
		// against a brand-new shared database at the same time.
		if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", postgresSchemaLockID); err != nil {
			return fmt.Errorf("lock postgres migration: %w", err)
		}
		if err := s.migrateWith(ctx, tx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit postgres migration: %w", err)
		}
		return nil
	}
	return s.migrateWith(ctx, s.db)
}

type migrationExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) migrateWith(ctx context.Context, executor migrationExecer) error {
	schema := `
CREATE TABLE IF NOT EXISTS provider_accounts (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  kind TEXT NOT NULL,
  endpoint TEXT NOT NULL DEFAULT '',
  region TEXT NOT NULL DEFAULT '',
  bucket TEXT NOT NULL,
  access_key TEXT NOT NULL DEFAULT '',
  secret_encrypted TEXT NOT NULL DEFAULT '',
  capacity_bytes BIGINT NOT NULL DEFAULT 0,
  used_bytes BIGINT NOT NULL DEFAULT 0,
  remote_capacity_bytes BIGINT NOT NULL DEFAULT 0,
  remote_used_bytes BIGINT NOT NULL DEFAULT 0,
  reserved_bytes BIGINT NOT NULL DEFAULT 0,
  monthly_uploaded_bytes BIGINT NOT NULL DEFAULT 0,
  monthly_period TEXT NOT NULL DEFAULT '',
  priority INTEGER NOT NULL DEFAULT 100,
  enabled INTEGER NOT NULL DEFAULT 1,
  availability_status TEXT NOT NULL DEFAULT '',
  availability_message TEXT NOT NULL DEFAULT '',
  unavailable_until TEXT NOT NULL DEFAULT '',
  quota_source TEXT NOT NULL DEFAULT '',
  quota_checked_at TEXT NOT NULL DEFAULT '',
  settings_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS buckets (
  name TEXT PRIMARY KEY,
  replication_enabled INTEGER NOT NULL DEFAULT 0,
  replication_provider_ids_json TEXT NOT NULL DEFAULT '[]',
  versioning_enabled INTEGER NOT NULL DEFAULT 0,
  trash_enabled INTEGER NOT NULL DEFAULT 0,
  trash_retention_days INTEGER NOT NULL DEFAULT 30,
  object_lock_enabled INTEGER NOT NULL DEFAULT 0,
  default_retention_mode TEXT NOT NULL DEFAULT '',
  default_retention_days INTEGER NOT NULL DEFAULT 0,
  lifecycle_rules_json TEXT NOT NULL DEFAULT '[]',
  placement_json TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS objects (
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  provider_account_id TEXT NOT NULL,
  remote_bucket TEXT NOT NULL,
  remote_key TEXT NOT NULL,
  size BIGINT NOT NULL,
  content_type TEXT NOT NULL DEFAULT '',
  etag TEXT NOT NULL DEFAULT '',
  checksum_sha256 TEXT NOT NULL DEFAULT '',
  replica_status TEXT NOT NULL DEFAULT 'none',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (bucket, key),
  FOREIGN KEY (provider_account_id) REFERENCES provider_accounts(id)
);
CREATE INDEX IF NOT EXISTS idx_objects_bucket_key ON objects(bucket, key);
CREATE TABLE IF NOT EXISTS object_attributes (
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  tags_json TEXT NOT NULL DEFAULT '{}',
  version_id TEXT NOT NULL DEFAULT '',
  retention_mode TEXT NOT NULL DEFAULT '',
  retain_until TEXT NOT NULL DEFAULT '',
  legal_hold INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (bucket, key),
  FOREIGN KEY (bucket, key) REFERENCES objects(bucket, key) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS object_embeddings (
  id TEXT PRIMARY KEY,
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  source_checksum TEXT NOT NULL DEFAULT '',
  source_updated_at TEXT NOT NULL DEFAULT '',
  plugin_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  model TEXT NOT NULL,
  model_version TEXT NOT NULL,
  metric TEXT NOT NULL,
  dimensions INTEGER NOT NULL,
  ordinal INTEGER NOT NULL,
  values_blob BYTEA NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  UNIQUE (bucket, key, plugin_id, kind, model, model_version, ordinal),
  FOREIGN KEY (bucket, key) REFERENCES objects(bucket, key) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_object_embeddings_object ON object_embeddings(bucket, key);
CREATE INDEX IF NOT EXISTS idx_object_embeddings_search ON object_embeddings(model, model_version, kind, metric, dimensions, bucket);
CREATE TABLE IF NOT EXISTS object_versions (
  version_id TEXT NOT NULL,
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  provider_account_id TEXT NOT NULL,
  remote_bucket TEXT NOT NULL,
  remote_key TEXT NOT NULL,
  size BIGINT NOT NULL,
  content_type TEXT NOT NULL DEFAULT '',
  etag TEXT NOT NULL DEFAULT '',
  checksum_sha256 TEXT NOT NULL DEFAULT '',
  metadata_json TEXT NOT NULL DEFAULT '{}',
  tags_json TEXT NOT NULL DEFAULT '{}',
  retention_mode TEXT NOT NULL DEFAULT '',
  retain_until TEXT NOT NULL DEFAULT '',
  legal_hold INTEGER NOT NULL DEFAULT 0,
  is_delete_marker INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  PRIMARY KEY (bucket, key, version_id)
);
CREATE INDEX IF NOT EXISTS idx_object_versions_key ON object_versions(bucket, key, created_at DESC);
CREATE TABLE IF NOT EXISTS trash_objects (
  id TEXT PRIMARY KEY,
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  provider_account_id TEXT NOT NULL,
  remote_bucket TEXT NOT NULL,
  remote_key TEXT NOT NULL,
  size BIGINT NOT NULL,
  content_type TEXT NOT NULL DEFAULT '',
  etag TEXT NOT NULL DEFAULT '',
  checksum_sha256 TEXT NOT NULL DEFAULT '',
  metadata_json TEXT NOT NULL DEFAULT '{}',
  tags_json TEXT NOT NULL DEFAULT '{}',
  deleted_at TEXT NOT NULL,
  purge_after TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trash_objects_recent ON trash_objects(deleted_at DESC);
CREATE INDEX IF NOT EXISTS idx_trash_objects_purge ON trash_objects(purge_after);
CREATE TABLE IF NOT EXISTS object_replicas (
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  provider_account_id TEXT NOT NULL,
  remote_bucket TEXT NOT NULL DEFAULT '',
  remote_key TEXT NOT NULL DEFAULT '',
  size BIGINT NOT NULL DEFAULT 0,
  etag TEXT NOT NULL DEFAULT '',
  checksum_sha256 TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL,
  error TEXT NOT NULL DEFAULT '',
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_attempt_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (bucket, key, provider_account_id)
);
CREATE INDEX IF NOT EXISTS idx_object_replicas_bucket_key ON object_replicas(bucket, key);
CREATE INDEX IF NOT EXISTS idx_object_replicas_status ON object_replicas(status, updated_at);
CREATE TABLE IF NOT EXISTS provider_reservations (
  id TEXT PRIMARY KEY,
  provider_account_id TEXT NOT NULL,
  bytes BIGINT NOT NULL,
  created_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  FOREIGN KEY (provider_account_id) REFERENCES provider_accounts(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_provider_reservations_expiry ON provider_reservations(expires_at);
CREATE TABLE IF NOT EXISTS alerts (
  id TEXT PRIMARY KEY,
  dedupe_key TEXT NOT NULL UNIQUE,
  type TEXT NOT NULL,
  severity TEXT NOT NULL,
  provider_account_id TEXT NOT NULL DEFAULT '',
  bucket TEXT NOT NULL DEFAULT '',
  key TEXT NOT NULL DEFAULT '',
  message TEXT NOT NULL,
  status TEXT NOT NULL,
  resolved_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_status_updated ON alerts(status, updated_at DESC);
CREATE TABLE IF NOT EXISTS wasm_plugins (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  abi_version TEXT NOT NULL,
  module_base64 TEXT NOT NULL,
  module_sha256 TEXT NOT NULL,
  events_json TEXT NOT NULL DEFAULT '[]',
  bucket_pattern TEXT NOT NULL DEFAULT '*',
  key_prefix TEXT NOT NULL DEFAULT '',
  key_suffix TEXT NOT NULL DEFAULT '',
  content_types_json TEXT NOT NULL DEFAULT '[]',
  config_json TEXT NOT NULL DEFAULT '{}',
  operation_policy_json TEXT NOT NULL DEFAULT '{}',
  enabled INTEGER NOT NULL DEFAULT 0,
  timeout_millis INTEGER NOT NULL DEFAULT 5000,
  memory_limit_bytes BIGINT NOT NULL DEFAULT 67108864,
  max_input_bytes BIGINT NOT NULL DEFAULT 67108864,
  max_output_bytes BIGINT NOT NULL DEFAULT 67108864,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS wasm_plugin_jobs (
  id TEXT PRIMARY KEY,
  plugin_id TEXT NOT NULL,
  event TEXT NOT NULL,
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  source_checksum TEXT NOT NULL DEFAULT '',
  source_updated_at TEXT NOT NULL DEFAULT '',
  dedupe_key TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  next_attempt_at TEXT NOT NULL,
  last_error TEXT NOT NULL DEFAULT '',
  result_json TEXT NOT NULL DEFAULT '',
  finished_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (plugin_id) REFERENCES wasm_plugins(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_wasm_plugin_jobs_pending ON wasm_plugin_jobs(status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_wasm_plugin_jobs_recent ON wasm_plugin_jobs(created_at DESC);
CREATE TABLE IF NOT EXISTS multipart_uploads (
  upload_id TEXT PRIMARY KEY,
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  content_type TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_multipart_uploads_listing ON multipart_uploads(bucket, key);
CREATE TABLE IF NOT EXISTS multipart_parts (
  upload_id TEXT NOT NULL,
  part_number INTEGER NOT NULL,
  path TEXT NOT NULL,
  size BIGINT NOT NULL,
  etag TEXT NOT NULL,
  checksum_sha256 TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (upload_id, part_number),
  FOREIGN KEY (upload_id) REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_multipart_parts_upload ON multipart_parts(upload_id, part_number);
CREATE TABLE IF NOT EXISTS hooks (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  kind TEXT NOT NULL,
  url TEXT NOT NULL,
  method TEXT NOT NULL DEFAULT 'POST',
  events_json TEXT NOT NULL DEFAULT '[]',
  headers_encrypted TEXT NOT NULL DEFAULT '',
  enabled INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS hook_deliveries (
  id TEXT PRIMARY KEY,
  hook_id TEXT NOT NULL,
  event TEXT NOT NULL,
  bucket TEXT NOT NULL,
  key TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  next_attempt_at TEXT NOT NULL,
  last_status_code INTEGER NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (hook_id) REFERENCES hooks(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS bucket_notifications (
  id TEXT NOT NULL,
  bucket TEXT NOT NULL,
  hook_id TEXT NOT NULL,
  event TEXT NOT NULL,
  prefix TEXT NOT NULL DEFAULT '',
  suffix TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (bucket, id, event),
  FOREIGN KEY (hook_id) REFERENCES hooks(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_bucket_notifications_bucket ON bucket_notifications(bucket);
CREATE INDEX IF NOT EXISTS idx_hook_deliveries_recent ON hook_deliveries(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_hook_deliveries_pending ON hook_deliveries(status, next_attempt_at);
CREATE TABLE IF NOT EXISTS migration_jobs (
  id TEXT PRIMARY KEY,
  bucket TEXT NOT NULL,
  prefix TEXT NOT NULL DEFAULT '',
  source_provider_id TEXT NOT NULL,
  target_provider_id TEXT NOT NULL,
  mode TEXT NOT NULL,
  status TEXT NOT NULL,
  total_objects INTEGER NOT NULL DEFAULT 0,
  processed_objects INTEGER NOT NULL DEFAULT 0,
  succeeded_objects INTEGER NOT NULL DEFAULT 0,
  failed_objects INTEGER NOT NULL DEFAULT 0,
  current_key TEXT NOT NULL DEFAULT '',
  last_error TEXT NOT NULL DEFAULT '',
  started_at TEXT NOT NULL DEFAULT '',
  finished_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_migration_jobs_recent ON migration_jobs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_migration_jobs_status ON migration_jobs(status, created_at);
CREATE TABLE IF NOT EXISTS audit_events (
  id TEXT PRIMARY KEY,
  actor TEXT NOT NULL DEFAULT '',
  action TEXT NOT NULL,
  bucket TEXT NOT NULL DEFAULT '',
  key TEXT NOT NULL DEFAULT '',
  target_id TEXT NOT NULL DEFAULT '',
  detail TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_events_recent ON audit_events(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_action ON audit_events(action, created_at DESC);
CREATE TABLE IF NOT EXISTS access_credentials (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  access_key TEXT NOT NULL UNIQUE,
  secret_encrypted TEXT NOT NULL,
  role TEXT NOT NULL DEFAULT 'read-write',
  permissions_json TEXT NOT NULL DEFAULT '[]',
  bucket_patterns_json TEXT NOT NULL DEFAULT '["*"]',
  prefix_patterns_json TEXT NOT NULL DEFAULT '["*"]',
  enabled INTEGER NOT NULL DEFAULT 1,
  expires_at TEXT NOT NULL DEFAULT '',
  last_used_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_access_credentials_access_key ON access_credentials(access_key);
CREATE TABLE IF NOT EXISTS inventory_jobs (
  id TEXT PRIMARY KEY,
  provider_account_id TEXT NOT NULL,
  bucket TEXT NOT NULL,
  remote_bucket TEXT NOT NULL DEFAULT '',
  prefix TEXT NOT NULL DEFAULT '',
  mode TEXT NOT NULL,
  status TEXT NOT NULL,
  discovered_objects INTEGER NOT NULL DEFAULT 0,
  imported_objects INTEGER NOT NULL DEFAULT 0,
  missing_objects INTEGER NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '',
  finished_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (provider_account_id) REFERENCES provider_accounts(id)
);
CREATE INDEX IF NOT EXISTS idx_inventory_jobs_recent ON inventory_jobs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_inventory_jobs_status ON inventory_jobs(status, created_at);
CREATE TABLE IF NOT EXISTS repair_jobs (
  id TEXT PRIMARY KEY,
  bucket TEXT NOT NULL,
  prefix TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL,
  checked_objects INTEGER NOT NULL DEFAULT 0,
  repaired_objects INTEGER NOT NULL DEFAULT 0,
  failed_objects INTEGER NOT NULL DEFAULT 0,
  current_key TEXT NOT NULL DEFAULT '',
  last_error TEXT NOT NULL DEFAULT '',
  finished_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (bucket) REFERENCES buckets(name)
);
CREATE INDEX IF NOT EXISTS idx_repair_jobs_recent ON repair_jobs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_repair_jobs_status ON repair_jobs(status, created_at);
CREATE TABLE IF NOT EXISTS schema_upgrades (
  name TEXT PRIMARY KEY,
  applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS maintenance_leases (
  name TEXT PRIMARY KEY,
  leased_until TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_objects_blob ON objects(provider_account_id, remote_key);
CREATE INDEX IF NOT EXISTS idx_object_versions_blob ON object_versions(provider_account_id, remote_key);
CREATE INDEX IF NOT EXISTS idx_trash_objects_blob ON trash_objects(provider_account_id, remote_key);
CREATE TABLE IF NOT EXISTS blob_cleanups (
  id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  provider_account_id TEXT NOT NULL,
  bucket TEXT NOT NULL DEFAULT '',
  key TEXT NOT NULL DEFAULT '',
  remote_bucket TEXT NOT NULL DEFAULT '',
  remote_key TEXT NOT NULL,
  checksum_sha256 TEXT NOT NULL DEFAULT '',
  size BIGINT NOT NULL DEFAULT 0,
  revision INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TEXT NOT NULL,
  last_error TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS blob_tombstones (
  remote_bucket TEXT NOT NULL,
  remote_key TEXT NOT NULL,
  deleted_at BIGINT NOT NULL,
  PRIMARY KEY (remote_bucket, remote_key)
);
CREATE INDEX IF NOT EXISTS idx_blob_cleanups_due ON blob_cleanups(next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_blob_cleanups_provider_due ON blob_cleanups(provider_account_id, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_blob_cleanups_remote_key ON blob_cleanups(remote_key);
CREATE INDEX IF NOT EXISTS idx_objects_remote_key ON objects(remote_key);
CREATE INDEX IF NOT EXISTS idx_object_versions_remote_key ON object_versions(remote_key);
CREATE INDEX IF NOT EXISTS idx_trash_objects_remote_key ON trash_objects(remote_key);
CREATE INDEX IF NOT EXISTS idx_object_replicas_remote_key ON object_replicas(remote_key);
-- Older releases kept attributes after deleting an object, which let a new
-- object under the same key inherit its version id and lock state.
DELETE FROM object_attributes WHERE NOT EXISTS (SELECT 1 FROM objects o WHERE o.bucket = object_attributes.bucket AND o.key = object_attributes.key);
`
	_, err := executor.ExecContext(ctx, schema)
	if err != nil {
		return fmt.Errorf("migrate %s: %w", s.dialect, err)
	}
	for _, table := range []string{"objects", "object_replicas"} {
		if err := s.addColumnIfMissing(ctx, executor, table, "generation", "TEXT NOT NULL DEFAULT ''"); err != nil {
			return err
		}
	}
	if err := s.addColumnIfMissing(ctx, executor, "hooks", "headers_encrypted", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := s.addColumnIfMissing(ctx, executor, "buckets", "replication_provider_ids_json", "TEXT NOT NULL DEFAULT '[]'"); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"versioning_enabled", "INTEGER NOT NULL DEFAULT 0"},
		{"trash_enabled", "INTEGER NOT NULL DEFAULT 0"},
		{"trash_retention_days", "INTEGER NOT NULL DEFAULT 30"},
		{"object_lock_enabled", "INTEGER NOT NULL DEFAULT 0"},
		{"default_retention_mode", "TEXT NOT NULL DEFAULT ''"},
		{"default_retention_days", "INTEGER NOT NULL DEFAULT 0"},
		{"lifecycle_rules_json", "TEXT NOT NULL DEFAULT '[]'"},
		{"placement_json", "TEXT NOT NULL DEFAULT ''"},
	} {
		if err := s.addColumnIfMissing(ctx, executor, "buckets", column.name, column.definition); err != nil {
			return err
		}
	}
	if err := s.addColumnIfMissing(ctx, executor, "inventory_jobs", "remote_bucket", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"remote_capacity_bytes", "BIGINT NOT NULL DEFAULT 0"},
		{"remote_used_bytes", "BIGINT NOT NULL DEFAULT 0"},
		{"reserved_bytes", "BIGINT NOT NULL DEFAULT 0"},
		{"monthly_uploaded_bytes", "BIGINT NOT NULL DEFAULT 0"},
		{"monthly_period", "TEXT NOT NULL DEFAULT ''"},
		{"availability_status", "TEXT NOT NULL DEFAULT ''"},
		{"availability_message", "TEXT NOT NULL DEFAULT ''"},
		{"unavailable_until", "TEXT NOT NULL DEFAULT ''"},
		{"quota_source", "TEXT NOT NULL DEFAULT ''"},
		{"quota_checked_at", "TEXT NOT NULL DEFAULT ''"},
	} {
		if err := s.addColumnIfMissing(ctx, executor, "provider_accounts", column.name, column.definition); err != nil {
			return err
		}
	}
	for _, column := range []struct{ name, definition string }{
		{"checksum_sha256", "TEXT NOT NULL DEFAULT ''"},
		{"attempts", "INTEGER NOT NULL DEFAULT 0"},
		{"max_attempts", "INTEGER NOT NULL DEFAULT 5"},
		{"next_attempt_at", "TEXT NOT NULL DEFAULT ''"},
		{"failed_since", "TEXT NOT NULL DEFAULT ''"},
	} {
		if err := s.addColumnIfMissing(ctx, executor, "object_replicas", column.name, column.definition); err != nil {
			return err
		}
	}
	// The claim queries need these, on columns that older tables only have now.
	// The second also bounds the changes of all the copies of one target. Do not
	// index replicas by provider: the planner of the embedded database then
	// prefers it to the key of a row.
	for _, statement := range []string{
		`CREATE INDEX IF NOT EXISTS idx_object_replicas_new ON object_replicas(status, attempts, next_attempt_at, updated_at)`,
		`CREATE INDEX IF NOT EXISTS idx_object_replicas_due ON object_replicas(status, next_attempt_at, updated_at)`,
	} {
		if _, err := executor.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create replica index: %w", err)
		}
	}
	if err := s.addColumnIfMissing(ctx, executor, "wasm_plugin_jobs", "source_updated_at", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := s.addColumnIfMissing(ctx, executor, "wasm_plugins", "operation_policy_json", "TEXT NOT NULL DEFAULT '{}'"); err != nil {
		return err
	}
	for _, table := range []string{"objects", "object_versions", "trash_objects"} {
		if err := s.addColumnIfMissing(ctx, executor, table, "s3_etag", "TEXT NOT NULL DEFAULT ''"); err != nil {
			return err
		}
	}
	for _, table := range []string{"objects", "object_versions", "trash_objects", "multipart_uploads"} {
		if err := s.addColumnIfMissing(ctx, executor, table, "headers_json", "TEXT NOT NULL DEFAULT '{}'"); err != nil {
			return err
		}
	}
	// attributes_blob names the content that s3_etag and headers_json describe.
	// Releases that do not know these columns leave them behind on overwrite.
	if err := s.addColumnIfMissing(ctx, executor, "objects", "attributes_blob", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	for _, column := range []string{"metadata_json", "tags_json"} {
		if err := s.addColumnIfMissing(ctx, executor, "multipart_uploads", column, "TEXT NOT NULL DEFAULT '{}'"); err != nil {
			return err
		}
	}
	if s.dialect == dialectPostgres {
		// Listings order keys by the "C" collation, which needs its own indexes
		// unless the database already uses it.
		for _, statement := range []string{
			`CREATE INDEX IF NOT EXISTS idx_objects_key_binary ON objects(bucket, key COLLATE "C")`,
			`CREATE INDEX IF NOT EXISTS idx_object_versions_key_binary ON object_versions(bucket, key COLLATE "C")`,
			`CREATE INDEX IF NOT EXISTS idx_multipart_uploads_listing_binary ON multipart_uploads(bucket, key COLLATE "C")`,
		} {
			if _, err := executor.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("create listing index: %w", err)
			}
		}
	}
	return s.widenByteColumns(ctx, executor)
}

// byteColumns hold sizes that exceed 32 bits. SQLite integers are always 64-bit,
// but PostgreSQL INTEGER is not.
var byteColumns = []struct {
	table   string
	columns []string
}{
	{"provider_accounts", []string{"capacity_bytes", "used_bytes", "remote_capacity_bytes", "remote_used_bytes", "reserved_bytes", "monthly_uploaded_bytes"}},
	{"objects", []string{"size"}},
	{"object_versions", []string{"size"}},
	{"trash_objects", []string{"size"}},
	{"object_replicas", []string{"size"}},
	{"provider_reservations", []string{"bytes"}},
	{"multipart_parts", []string{"size"}},
	{"wasm_plugins", []string{"memory_limit_bytes", "max_input_bytes", "max_output_bytes"}},
	{"blob_cleanups", []string{"size"}},
}

// widenByteColumns upgrades PostgreSQL databases created by older releases. A
// column is altered only while it is still 32-bit, so it is idempotent.
func (s *Store) widenByteColumns(ctx context.Context, executor migrationExecer) error {
	if s.dialect != dialectPostgres {
		return nil
	}
	for _, entry := range byteColumns {
		for _, column := range entry.columns {
			statement := fmt.Sprintf(`DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = '%[1]s' AND column_name = '%[2]s' AND data_type = 'integer') THEN
    ALTER TABLE %[1]s ALTER COLUMN %[2]s TYPE BIGINT;
  END IF;
END $$`, entry.table, column)
			if _, err := executor.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("widen column %s.%s: %w", entry.table, column, err)
			}
		}
	}
	return nil
}

func (s *Store) addColumnIfMissing(ctx context.Context, executor migrationExecer, table, column, definition string) error {
	if s.dialect == dialectPostgres {
		_, err := executor.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", table, column, definition))
		if err != nil {
			return fmt.Errorf("add column %s.%s: %w", table, column, err)
		}
		return nil
	}
	_, err := executor.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, column, definition))
	if err == nil || strings.Contains(err.Error(), "duplicate column name") || strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return fmt.Errorf("add column %s.%s: %w", table, column, err)
}

func (s *Store) UpsertProvider(ctx context.Context, p domain.ProviderAccount) error {
	now := time.Now().UTC()
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	p.UpdatedAt = now
	settings, err := json.Marshal(p.Settings)
	if err != nil {
		return fmt.Errorf("encode provider settings: %w", err)
	}
	_, err = s.exec(ctx, `
INSERT INTO provider_accounts (id, name, kind, endpoint, region, bucket, access_key, secret_encrypted, capacity_bytes, used_bytes, remote_capacity_bytes, remote_used_bytes, reserved_bytes, monthly_uploaded_bytes, monthly_period, priority, enabled, availability_status, availability_message, unavailable_until, quota_source, quota_checked_at, settings_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
  name=excluded.name,
  kind=excluded.kind,
  endpoint=excluded.endpoint,
  region=excluded.region,
  bucket=excluded.bucket,
  access_key=excluded.access_key,
  secret_encrypted=excluded.secret_encrypted,
  capacity_bytes=excluded.capacity_bytes,
  priority=excluded.priority,
  enabled=excluded.enabled,
  settings_json=excluded.settings_json,
  updated_at=excluded.updated_at
`, p.ID, p.Name, string(p.Kind), p.Endpoint, p.Region, p.Bucket, p.AccessKey, p.SecretEncrypted, p.CapacityBytes, p.UsedBytes, p.RemoteCapacityBytes, p.RemoteUsedBytes, p.ReservedBytes, p.MonthlyUploadedBytes, p.MonthlyPeriod, p.Priority, boolToInt(p.Enabled), p.AvailabilityStatus, p.AvailabilityMessage, formatOptionalTime(p.UnavailableUntil), p.QuotaSource, formatOptionalTime(p.QuotaCheckedAt), string(settings), p.CreatedAt.Format(time.RFC3339Nano), p.UpdatedAt.Format(time.RFC3339Nano))
	if err != nil {
		return fmt.Errorf("upsert provider: %w", err)
	}
	return nil
}

func (s *Store) ListProviders(ctx context.Context, enabledOnly bool) ([]domain.ProviderAccount, error) {
	query := `SELECT id, name, kind, endpoint, region, bucket, access_key, secret_encrypted, capacity_bytes, used_bytes, remote_capacity_bytes, remote_used_bytes, reserved_bytes, monthly_uploaded_bytes, monthly_period, priority, enabled, availability_status, availability_message, unavailable_until, quota_source, quota_checked_at, settings_json, created_at, updated_at FROM provider_accounts`
	if enabledOnly {
		query += ` WHERE enabled = 1`
	}
	query += ` ORDER BY priority ASC, id ASC`
	rows, err := s.query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list providers: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.ProviderAccount
	for rows.Next() {
		p, err := scanProvider(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) GetProvider(ctx context.Context, id string) (domain.ProviderAccount, error) {
	row := s.queryRow(ctx, `SELECT id, name, kind, endpoint, region, bucket, access_key, secret_encrypted, capacity_bytes, used_bytes, remote_capacity_bytes, remote_used_bytes, reserved_bytes, monthly_uploaded_bytes, monthly_period, priority, enabled, availability_status, availability_message, unavailable_until, quota_source, quota_checked_at, settings_json, created_at, updated_at FROM provider_accounts WHERE id = ?`, id)
	p, err := scanProvider(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ProviderAccount{}, ErrNotFound
		}
		return domain.ProviderAccount{}, err
	}
	return p, nil
}

// ErrProviderInUse reports a provider that the index, a running upload or a
// pending cleanup still needs.
var ErrProviderInUse = errors.New("provider is still in use")

// DeleteProvider removes a provider that nothing needs any more. Without its
// account, referenced objects could not be read and pending cleanups would
// never delete their blobs. A provider that a bucket placement names stays too:
// the placement would be invalid.
func (s *Store) DeleteProvider(ctx context.Context, id string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// The row lock serialises with capacity reservations of new uploads.
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET updated_at = updated_at WHERE id = ?`), id); err != nil {
			return err
		}
		if err := s.requireNoPlacementUse(ctx, tx, id); err != nil {
			return err
		}
		usage, err := s.providerUsage(ctx, tx, id)
		if err != nil {
			return err
		}
		if usage != (providerReferences{}) {
			return usage.err()
		}
		_, err = tx.ExecContext(ctx, s.rebind(`DELETE FROM provider_accounts WHERE id = ?`), id)
		return err
	})
}

func (s *Store) UpsertHook(ctx context.Context, hook domain.Hook) error {
	now := time.Now().UTC()
	if hook.CreatedAt.IsZero() {
		hook.CreatedAt = now
	}
	hook.UpdatedAt = now
	events, err := json.Marshal(hook.Events)
	if err != nil {
		return fmt.Errorf("encode hook events: %w", err)
	}
	_, err = s.exec(ctx, `
INSERT INTO hooks (id, name, kind, url, method, events_json, headers_encrypted, enabled, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
  name=excluded.name,
  kind=excluded.kind,
  url=excluded.url,
  method=excluded.method,
  events_json=excluded.events_json,
  headers_encrypted=excluded.headers_encrypted,
  enabled=excluded.enabled,
  updated_at=excluded.updated_at
`, hook.ID, hook.Name, string(hook.Kind), hook.URL, hook.Method, string(events), hook.HeadersEncrypted, boolToInt(hook.Enabled), hook.CreatedAt.Format(time.RFC3339Nano), hook.UpdatedAt.Format(time.RFC3339Nano))
	if err != nil {
		return fmt.Errorf("upsert hook: %w", err)
	}
	return nil
}

func (s *Store) ListHooks(ctx context.Context, enabledOnly bool) ([]domain.Hook, error) {
	query := `SELECT id, name, kind, url, method, events_json, headers_encrypted, enabled, created_at, updated_at FROM hooks`
	if enabledOnly {
		query += ` WHERE enabled = 1`
	}
	query += ` ORDER BY id ASC`
	rows, err := s.query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list hooks: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.Hook
	for rows.Next() {
		hook, err := scanHook(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, hook)
	}
	return out, rows.Err()
}

func (s *Store) GetHook(ctx context.Context, id string) (domain.Hook, error) {
	row := s.queryRow(ctx, `SELECT id, name, kind, url, method, events_json, headers_encrypted, enabled, created_at, updated_at FROM hooks WHERE id = ?`, id)
	hook, err := scanHook(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Hook{}, ErrNotFound
		}
		return domain.Hook{}, err
	}
	return hook, nil
}

func (s *Store) DeleteHook(ctx context.Context, id string) error {
	_, err := s.exec(ctx, `DELETE FROM hooks WHERE id = ?`, id)
	return err
}

func (s *Store) CreateHookDelivery(ctx context.Context, delivery domain.HookDelivery) error {
	now := time.Now().UTC()
	if delivery.CreatedAt.IsZero() {
		delivery.CreatedAt = now
	}
	delivery.UpdatedAt = now
	if delivery.NextAttemptAt.IsZero() {
		delivery.NextAttemptAt = now
	}
	if delivery.Status == "" {
		delivery.Status = domain.HookDeliveryStatusPending
	}
	if delivery.MaxAttempts <= 0 {
		delivery.MaxAttempts = 3
	}
	_, err := s.exec(ctx, `
INSERT INTO hook_deliveries (id, hook_id, event, bucket, key, payload_json, status, attempts, max_attempts, next_attempt_at, last_status_code, last_error, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`, delivery.ID, delivery.HookID, delivery.Event, delivery.Bucket, delivery.Key, delivery.PayloadJSON, delivery.Status, delivery.Attempts, delivery.MaxAttempts, delivery.NextAttemptAt.Format(time.RFC3339Nano), delivery.LastStatusCode, delivery.LastError, delivery.CreatedAt.Format(time.RFC3339Nano), delivery.UpdatedAt.Format(time.RFC3339Nano))
	if err != nil {
		return fmt.Errorf("create hook delivery: %w", err)
	}
	return nil
}

func (s *Store) GetHookDelivery(ctx context.Context, id string) (domain.HookDelivery, error) {
	row := s.queryRow(ctx, `SELECT id, hook_id, event, bucket, key, payload_json, status, attempts, max_attempts, next_attempt_at, last_status_code, last_error, created_at, updated_at FROM hook_deliveries WHERE id = ?`, id)
	delivery, err := scanHookDelivery(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.HookDelivery{}, ErrNotFound
		}
		return domain.HookDelivery{}, err
	}
	return delivery, nil
}

func (s *Store) ListHookDeliveries(ctx context.Context, limit int) ([]domain.HookDelivery, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.query(ctx, `SELECT id, hook_id, event, bucket, key, payload_json, status, attempts, max_attempts, next_attempt_at, last_status_code, last_error, created_at, updated_at FROM hook_deliveries ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list hook deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanHookDeliveries(rows)
}

func (s *Store) ListPendingHookDeliveries(ctx context.Context, now time.Time, limit int) ([]domain.HookDelivery, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.query(ctx, `SELECT id, hook_id, event, bucket, key, payload_json, status, attempts, max_attempts, next_attempt_at, last_status_code, last_error, created_at, updated_at FROM hook_deliveries WHERE status = ? AND next_attempt_at <= ? ORDER BY next_attempt_at ASC LIMIT ?`, domain.HookDeliveryStatusPending, now.UTC().Format(time.RFC3339Nano), limit)
	if err != nil {
		return nil, fmt.Errorf("list pending hook deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanHookDeliveries(rows)
}

func (s *Store) ClaimNextHookDelivery(ctx context.Context, now time.Time) (domain.HookDelivery, bool, error) {
	rows, err := s.query(ctx, `SELECT id FROM hook_deliveries WHERE status = ? AND next_attempt_at <= ? ORDER BY next_attempt_at ASC LIMIT 5`, domain.HookDeliveryStatusPending, now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return domain.HookDelivery{}, false, fmt.Errorf("list claimable hook deliveries: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return domain.HookDelivery{}, false, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return domain.HookDelivery{}, false, err
	}
	if err := rows.Close(); err != nil {
		return domain.HookDelivery{}, false, err
	}
	for _, id := range ids {
		claimedAt := time.Now().UTC().Format(time.RFC3339Nano)
		res, err := s.exec(ctx, `UPDATE hook_deliveries SET status = ?, updated_at = ? WHERE id = ? AND status = ? AND next_attempt_at <= ?`, domain.HookDeliveryStatusRunning, claimedAt, id, domain.HookDeliveryStatusPending, now.UTC().Format(time.RFC3339Nano))
		if err != nil {
			return domain.HookDelivery{}, false, fmt.Errorf("claim hook delivery: %w", err)
		}
		changed, err := res.RowsAffected()
		if err != nil {
			return domain.HookDelivery{}, false, err
		}
		if changed == 1 {
			delivery, err := s.GetHookDelivery(ctx, id)
			return delivery, true, err
		}
	}
	return domain.HookDelivery{}, false, nil
}

func (s *Store) RecoverStaleHookDeliveries(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.exec(ctx, `UPDATE hook_deliveries SET status = ?, last_error = ?, updated_at = ? WHERE status = ? AND updated_at < ?`, domain.HookDeliveryStatusPending, "recovered after worker interruption", time.Now().UTC().Format(time.RFC3339Nano), domain.HookDeliveryStatusRunning, cutoff.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return 0, fmt.Errorf("recover stale hook deliveries: %w", err)
	}
	return res.RowsAffected()
}

func (s *Store) TouchHookDelivery(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `UPDATE hook_deliveries SET updated_at = ? WHERE id = ? AND status = ?`, time.Now().UTC().Format(time.RFC3339Nano), id, domain.HookDeliveryStatusRunning)
	if err != nil {
		return fmt.Errorf("touch hook delivery: %w", err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateHookDelivery(ctx context.Context, delivery domain.HookDelivery) error {
	delivery.UpdatedAt = time.Now().UTC()
	_, err := s.exec(ctx, `
UPDATE hook_deliveries
SET status = ?, attempts = ?, next_attempt_at = ?, last_status_code = ?, last_error = ?, updated_at = ?
WHERE id = ?
`, delivery.Status, delivery.Attempts, delivery.NextAttemptAt.UTC().Format(time.RFC3339Nano), delivery.LastStatusCode, delivery.LastError, delivery.UpdatedAt.Format(time.RFC3339Nano), delivery.ID)
	if err != nil {
		return fmt.Errorf("update hook delivery: %w", err)
	}
	return nil
}

func (s *Store) UpsertBucket(ctx context.Context, b domain.Bucket) error {
	args, err := bucketRow(b)
	if err != nil {
		return err
	}
	// A record without a placement keeps the stored one: only
	// UpdateBucketPlacement and UpdateBucket remove it.
	_, err = s.exec(ctx, bucketInsert+`
ON CONFLICT(name) DO UPDATE SET replication_enabled=excluded.replication_enabled, replication_provider_ids_json=excluded.replication_provider_ids_json, versioning_enabled=excluded.versioning_enabled, trash_enabled=excluded.trash_enabled, trash_retention_days=excluded.trash_retention_days, object_lock_enabled=excluded.object_lock_enabled, default_retention_mode=excluded.default_retention_mode, default_retention_days=excluded.default_retention_days, lifecycle_rules_json=excluded.lifecycle_rules_json, placement_json=CASE WHEN excluded.placement_json = '' THEN buckets.placement_json ELSE excluded.placement_json END, updated_at=excluded.updated_at`, args...)
	return err
}

func (s *Store) GetBucket(ctx context.Context, name string) (domain.Bucket, error) {
	var b domain.Bucket
	var replication, versioning, trash, objectLock int
	var replicationProviderIDsJSON string
	var lifecycleRulesJSON, placementJSON string
	var created, updated string
	err := s.queryRow(ctx, `SELECT name, replication_enabled, replication_provider_ids_json, versioning_enabled, trash_enabled, trash_retention_days, object_lock_enabled, default_retention_mode, default_retention_days, lifecycle_rules_json, placement_json, created_at, updated_at FROM buckets WHERE name = ?`, name).Scan(&b.Name, &replication, &replicationProviderIDsJSON, &versioning, &trash, &b.TrashRetentionDays, &objectLock, &b.DefaultRetentionMode, &b.DefaultRetentionDays, &lifecycleRulesJSON, &placementJSON, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Bucket{}, ErrNotFound
	}
	if err != nil {
		return b, err
	}
	b.ReplicationEnabled = replication == 1
	b.VersioningEnabled = versioning == 1
	b.TrashEnabled = trash == 1
	b.ObjectLockEnabled = objectLock == 1
	_ = json.Unmarshal([]byte(replicationProviderIDsJSON), &b.ReplicationProviderIDs)
	_ = json.Unmarshal([]byte(lifecycleRulesJSON), &b.LifecycleRules)
	if b.Placement, err = decodePlacement(placementJSON); err != nil {
		return domain.Bucket{}, fmt.Errorf("bucket %s: %w", name, err)
	}
	b.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	b.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	return b, nil
}

func (s *Store) ListBuckets(ctx context.Context) ([]domain.Bucket, error) {
	rows, err := s.query(ctx, `SELECT name, replication_enabled, replication_provider_ids_json, versioning_enabled, trash_enabled, trash_retention_days, object_lock_enabled, default_retention_mode, default_retention_days, lifecycle_rules_json, placement_json, created_at, updated_at FROM buckets ORDER BY name ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Bucket
	for rows.Next() {
		var b domain.Bucket
		var replication, versioning, trash, objectLock int
		var replicationProviderIDsJSON string
		var lifecycleRulesJSON, placementJSON string
		var created, updated string
		if err := rows.Scan(&b.Name, &replication, &replicationProviderIDsJSON, &versioning, &trash, &b.TrashRetentionDays, &objectLock, &b.DefaultRetentionMode, &b.DefaultRetentionDays, &lifecycleRulesJSON, &placementJSON, &created, &updated); err != nil {
			return nil, err
		}
		if b.Placement, err = decodePlacement(placementJSON); err != nil {
			return nil, fmt.Errorf("bucket %s: %w", b.Name, err)
		}
		b.ReplicationEnabled = replication == 1
		b.VersioningEnabled = versioning == 1
		b.TrashEnabled = trash == 1
		b.ObjectLockEnabled = objectLock == 1
		_ = json.Unmarshal([]byte(replicationProviderIDsJSON), &b.ReplicationProviderIDs)
		_ = json.Unmarshal([]byte(lifecycleRulesJSON), &b.LifecycleRules)
		b.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
		b.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
		out = append(out, b)
	}
	return out, rows.Err()
}

const objectInsert = `
INSERT INTO objects (bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, replica_status, generation, created_at, updated_at, s3_etag, headers_json, attributes_blob)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

const objectSelect = `SELECT bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, replica_status, generation, created_at, updated_at, s3_etag, headers_json, attributes_blob FROM objects`

func objectRow(obj domain.ObjectRecord) []any {
	return []any{obj.Bucket, obj.Key, obj.ProviderAccountID, obj.RemoteBucket, obj.RemoteKey, obj.Size, obj.ContentType, obj.ETag, obj.ChecksumSHA256, obj.ReplicaStatus, obj.Generation, obj.CreatedAt.Format(time.RFC3339Nano), obj.UpdatedAt.Format(time.RFC3339Nano), obj.S3ETag, encodeStringMap(obj.Headers), attributesBlob(obj)}
}

// attributesBlob identifies the content that the client ETag and the stored
// headers of a record describe.
func attributesBlob(obj domain.ObjectRecord) string {
	digest := sha256.Sum256([]byte(strings.Join([]string{obj.RemoteKey, obj.ETag, obj.ChecksumSHA256, strconv.FormatInt(obj.Size, 10)}, "\x00")))
	return hex.EncodeToString(digest[:16])
}

// dropForeignAttributes ignores a client ETag and headers written for other
// content, which an older release leaves in place when it overwrites a row.
func dropForeignAttributes(obj *domain.ObjectRecord, boundTo string) {
	if boundTo != attributesBlob(*obj) {
		obj.S3ETag, obj.Headers = "", nil
	}
}

func (s *Store) GetObject(ctx context.Context, bucket, key string) (domain.ObjectRecord, error) {
	row := s.queryRow(ctx, objectSelect+` WHERE bucket = ? AND key = ?`, bucket, key)
	obj, err := scanObject(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ObjectRecord{}, ErrNotFound
	}
	return obj, err
}

// GetObjectWithProvider loads the object and its provider from one database
// snapshot. The gateway hot path uses it to avoid a second round trip while
// retaining the database as the source of truth for provider configuration.
func (s *Store) GetObjectWithProvider(ctx context.Context, bucket, key string) (domain.ObjectRecord, domain.ProviderAccount, error) {
	row := s.queryRow(ctx, `
SELECT
  o.bucket, o.key, o.provider_account_id, o.remote_bucket, o.remote_key, o.size,
  o.content_type, o.etag, o.checksum_sha256, o.replica_status, o.generation, o.created_at, o.updated_at, o.s3_etag, o.headers_json, o.attributes_blob,
  p.id, p.name, p.kind, p.endpoint, p.region, p.bucket, p.access_key, p.secret_encrypted,
  p.capacity_bytes, p.used_bytes, p.remote_capacity_bytes, p.remote_used_bytes, p.reserved_bytes,
  p.monthly_uploaded_bytes, p.monthly_period, p.priority, p.enabled, p.availability_status,
  p.availability_message, p.unavailable_until, p.quota_source, p.quota_checked_at,
  p.settings_json, p.created_at, p.updated_at
FROM objects o
JOIN provider_accounts p ON p.id = o.provider_account_id
WHERE o.bucket = ? AND o.key = ?`, bucket, key)
	obj, account, err := scanObjectWithProvider(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ObjectRecord{}, domain.ProviderAccount{}, ErrNotFound
	}
	return obj, account, err
}

func (s *Store) ListObjects(ctx context.Context, bucket, prefix string, limit int) ([]domain.ObjectRecord, error) {
	return s.ListObjectsAfter(ctx, bucket, prefix, "", limit)
}

func (s *Store) ListObjectsAfter(ctx context.Context, bucket, prefix, startAfter string, limit int) ([]domain.ObjectRecord, error) {
	if limit <= 0 || limit > 1001 {
		limit = 1000
	}
	key := s.keyColumn()
	// The range lets the primary key serve the prefix; substr is what makes the
	// match literal and case-sensitive. LIKE is neither on every database.
	condition, args := `bucket = ? AND substr(key, 1, length(?)) = ? AND `+key+` > ? AND `+key+` >= ?`, []any{bucket, prefix, prefix, startAfter, prefix}
	if end, bounded := prefixEnd(prefix); bounded {
		condition, args = condition+` AND `+key+` < ?`, append(args, end)
	}
	rows, err := s.query(ctx, objectSelect+` WHERE `+condition+` ORDER BY `+key+` ASC LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.ObjectRecord
	for rows.Next() {
		obj, err := scanObject(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, obj)
	}
	return out, rows.Err()
}

func replicaUpsert(replica domain.ObjectReplica) (string, []any) {
	query, args := replicaInsert(replica)
	return query + `ON CONFLICT(bucket, key, provider_account_id) DO UPDATE SET
  remote_bucket=excluded.remote_bucket,
  remote_key=excluded.remote_key,
  size=excluded.size,
  etag=excluded.etag,
  checksum_sha256=excluded.checksum_sha256,
  status=excluded.status,
  error=excluded.error,
  attempts=excluded.attempts,
  max_attempts=excluded.max_attempts,
  next_attempt_at=excluded.next_attempt_at,
  generation=excluded.generation,
  updated_at=excluded.updated_at,
  failed_since=excluded.failed_since
`, args
}

// replicaInsert is the insert of one replica row, without a conflict clause.
func replicaInsert(replica domain.ObjectReplica) (string, []any) {
	now := time.Now().UTC()
	if replica.CreatedAt.IsZero() {
		replica.CreatedAt = now
	}
	replica.UpdatedAt = now
	if replica.MaxAttempts <= 0 {
		replica.MaxAttempts = 5
	}
	if replica.NextAttemptAt.IsZero() {
		replica.NextAttemptAt = now
	}
	return `
INSERT INTO object_replicas (bucket, key, provider_account_id, remote_bucket, remote_key, size, etag, checksum_sha256, status, error, attempts, max_attempts, next_attempt_at, generation, created_at, updated_at, failed_since)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`, []any{replica.Bucket, replica.Key, replica.ProviderAccountID, replica.RemoteBucket, replica.RemoteKey, replica.Size, replica.ETag, replica.ChecksumSHA256, replica.Status, replica.Error, replica.Attempts, replica.MaxAttempts, replica.NextAttemptAt.Format(time.RFC3339Nano), replica.Generation, replica.CreatedAt.Format(time.RFC3339Nano), replica.UpdatedAt.Format(time.RFC3339Nano), formatOptionalTime(replica.FailedSince)}
}

func (s *Store) ListObjectReplicas(ctx context.Context, bucket, key string) ([]domain.ObjectReplica, error) {
	rows, err := s.query(ctx, listObjectReplicasQuery, bucket, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.ObjectReplica
	for rows.Next() {
		replica, err := scanObjectReplica(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, replica)
	}
	return out, rows.Err()
}

// Copies that were never attempted go first, so that a failing backlog cannot
// delay them. One claim in replicaRetryShare takes the longest due copy of any
// kind instead, so that retries keep running while new copies keep arriving.
// An empty next_attempt_at sorts before every time, so it is due too.
const (
	replicaRetryShare = 4

	claimNewReplicasQuery = `SELECT bucket, key, provider_account_id FROM object_replicas WHERE status = ? AND attempts = 0 AND next_attempt_at <= ? ORDER BY next_attempt_at ASC, updated_at ASC LIMIT 5`
	claimDueReplicasQuery = `SELECT bucket, key, provider_account_id FROM object_replicas WHERE status = ? AND next_attempt_at <= ? ORDER BY next_attempt_at ASC, updated_at ASC LIMIT 5`
)

// Statements on replica rows whose query plans plans_test.go checks.
const (
	// Retries have no limit, so the counter stops growing before it could
	// overflow.
	claimReplicaQuery        = `UPDATE object_replicas SET status = ?, error = '', attempts = CASE WHEN attempts < 1000000 THEN attempts + 1 ELSE attempts END, updated_at = ? WHERE bucket = ? AND key = ? AND provider_account_id = ? AND status = ?`
	deferClaimedReplicaQuery = `UPDATE object_replicas SET status = 'pending', attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END, error = ?, next_attempt_at = ?, updated_at = ? WHERE bucket = ? AND key = ? AND provider_account_id = ? AND generation = ? AND status = 'running'`
	deferTargetReplicasQuery = `UPDATE object_replicas SET error = ?, next_attempt_at = ?, updated_at = ? WHERE provider_account_id = ? AND status = 'pending' AND next_attempt_at <= ?`
	wakeTargetReplicasQuery  = `UPDATE object_replicas SET next_attempt_at = ?, updated_at = ? WHERE provider_account_id = ? AND status = 'pending' AND next_attempt_at > ?`
	recoverStaleReplicaQuery = `UPDATE object_replicas SET status = ?, error = ?, updated_at = ? WHERE status = ? AND updated_at < ?`
	heartbeatReplicaQuery    = `UPDATE object_replicas SET updated_at = ? WHERE bucket = ? AND key = ? AND provider_account_id = ? AND status = ?`
	listObjectReplicasQuery  = `SELECT bucket, key, provider_account_id, remote_bucket, remote_key, size, etag, checksum_sha256, status, error, attempts, max_attempts, next_attempt_at, generation, created_at, updated_at, failed_since FROM object_replicas WHERE bucket = ? AND key = ? ORDER BY provider_account_id ASC`
)

func (s *Store) ClaimNextObjectReplica(ctx context.Context) (domain.ObjectReplica, bool, error) {
	queries := []string{claimNewReplicasQuery, claimDueReplicasQuery}
	if s.replicaClaims.Add(1)%replicaRetryShare == 0 {
		queries = queries[1:]
	}
	for _, query := range queries {
		replica, claimed, err := s.claimObjectReplica(ctx, query)
		if err != nil || claimed {
			return replica, claimed, err
		}
	}
	return domain.ObjectReplica{}, false, nil
}

// claimObjectReplica claims the first candidate of query that is still pending.
func (s *Store) claimObjectReplica(ctx context.Context, query string) (domain.ObjectReplica, bool, error) {
	rows, err := s.query(ctx, query, "pending", time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return domain.ObjectReplica{}, false, err
	}
	var candidates []domain.ObjectReplica
	for rows.Next() {
		var replica domain.ObjectReplica
		if err := rows.Scan(&replica.Bucket, &replica.Key, &replica.ProviderAccountID); err != nil {
			_ = rows.Close()
			return domain.ObjectReplica{}, false, err
		}
		candidates = append(candidates, replica)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return domain.ObjectReplica{}, false, err
	}
	if err := rows.Close(); err != nil {
		return domain.ObjectReplica{}, false, err
	}
	for _, candidate := range candidates {
		now := time.Now().UTC().Format(time.RFC3339Nano)
		res, err := s.exec(ctx, claimReplicaQuery, "running", now, candidate.Bucket, candidate.Key, candidate.ProviderAccountID, "pending")
		if err != nil {
			return domain.ObjectReplica{}, false, err
		}
		changed, _ := res.RowsAffected()
		if changed == 1 {
			replicas, err := s.ListObjectReplicas(ctx, candidate.Bucket, candidate.Key)
			if err != nil {
				return domain.ObjectReplica{}, false, err
			}
			for _, replica := range replicas {
				if replica.ProviderAccountID == candidate.ProviderAccountID {
					return replica, true, nil
				}
			}
		}
	}
	return domain.ObjectReplica{}, false, nil
}

// DeferObjectReplicas postpones, to until, the claimed copy and every other due
// copy of its target, which cannot take them for now. Nothing was attempted, so
// the attempt the claim counted is given back and no failure is recorded.
func (s *Store) DeferObjectReplicas(ctx context.Context, claimed domain.ObjectReplica, until time.Time, reason string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	deferred := until.UTC().Format(time.RFC3339Nano)
	if _, err := s.exec(ctx, deferClaimedReplicaQuery, reason, deferred, now, claimed.Bucket, claimed.Key, claimed.ProviderAccountID, claimed.Generation); err != nil {
		return fmt.Errorf("defer object replica: %w", err)
	}
	if _, err := s.exec(ctx, deferTargetReplicasQuery, reason, deferred, now, claimed.ProviderAccountID, now); err != nil {
		return fmt.Errorf("defer the object replicas of a provider: %w", err)
	}
	return nil
}

// WakeObjectReplicas makes every waiting copy of a target due now, and returns
// how many there were.
func (s *Store) WakeObjectReplicas(ctx context.Context, providerID string) (int64, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := s.exec(ctx, wakeTargetReplicasQuery, now, now, providerID, now)
	if err != nil {
		return 0, fmt.Errorf("wake the object replicas of a provider: %w", err)
	}
	return result.RowsAffected()
}

func (s *Store) RecoverStaleObjectReplicas(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.exec(ctx, recoverStaleReplicaQuery, "pending", "recovered after worker interruption", time.Now().UTC().Format(time.RFC3339Nano), "running", cutoff.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return 0, fmt.Errorf("recover stale object replicas: %w", err)
	}
	return res.RowsAffected()
}

func (s *Store) TouchObjectReplica(ctx context.Context, bucket, key, providerID string) error {
	res, err := s.exec(ctx, heartbeatReplicaQuery, time.Now().UTC().Format(time.RFC3339Nano), bucket, key, providerID, "running")
	if err != nil {
		return fmt.Errorf("touch object replica: %w", err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ListProviderBucketUsage(ctx context.Context) ([]domain.ProviderBucketUsage, error) {
	rows, err := s.query(ctx, `SELECT provider_account_id, bucket, COUNT(*), COALESCE(SUM(size), 0) FROM objects GROUP BY provider_account_id, bucket ORDER BY provider_account_id ASC, bucket ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.ProviderBucketUsage
	for rows.Next() {
		var usage domain.ProviderBucketUsage
		if err := rows.Scan(&usage.ProviderAccountID, &usage.Bucket, &usage.ObjectCount, &usage.Bytes); err != nil {
			return nil, err
		}
		out = append(out, usage)
	}
	return out, rows.Err()
}

func (s *Store) CreateAuditEvent(ctx context.Context, event domain.AuditEvent) error {
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now().UTC()
	}
	_, err := s.exec(ctx, auditEventInsert, auditEventRow(event)...)
	return err
}

const auditEventInsert = `INSERT INTO audit_events (id, actor, action, bucket, key, target_id, detail, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

func auditEventRow(event domain.AuditEvent) []any {
	return []any{event.ID, event.Actor, event.Action, event.Bucket, event.Key, event.TargetID, event.Detail, event.CreatedAt.Format(time.RFC3339Nano)}
}

func (s *Store) ListAuditEvents(ctx context.Context, limit int) ([]domain.AuditEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.query(ctx, `SELECT id, actor, action, bucket, key, target_id, detail, created_at FROM audit_events ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.AuditEvent
	for rows.Next() {
		var event domain.AuditEvent
		var created string
		if err := rows.Scan(&event.ID, &event.Actor, &event.Action, &event.Bucket, &event.Key, &event.TargetID, &event.Detail, &created); err != nil {
			return nil, err
		}
		event.CreatedAt = parseOptionalTime(created)
		out = append(out, event)
	}
	return out, rows.Err()
}

func (s *Store) CreateMultipartUpload(ctx context.Context, upload domain.MultipartUpload) error {
	now := time.Now().UTC()
	if upload.CreatedAt.IsZero() {
		upload.CreatedAt = now
	}
	upload.UpdatedAt = now
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.rebind(`INSERT INTO multipart_uploads (upload_id, bucket, key, content_type, created_at, updated_at, headers_json, metadata_json, tags_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`), upload.UploadID, upload.Bucket, upload.Key, upload.ContentType, upload.CreatedAt.Format(time.RFC3339Nano), upload.UpdatedAt.Format(time.RFC3339Nano), encodeStringMap(upload.Headers), encodeStringMap(upload.Metadata), encodeStringMap(upload.Tags)); err != nil {
			return err
		}
		return s.requireBucket(ctx, tx, upload.Bucket)
	})
}

func (s *Store) GetMultipartUpload(ctx context.Context, uploadID string) (domain.MultipartUpload, error) {
	var upload domain.MultipartUpload
	var created, updated, headers, metadata, tags string
	err := s.queryRow(ctx, `SELECT upload_id, bucket, key, content_type, created_at, updated_at, headers_json, metadata_json, tags_json FROM multipart_uploads WHERE upload_id = ?`, uploadID).Scan(&upload.UploadID, &upload.Bucket, &upload.Key, &upload.ContentType, &created, &updated, &headers, &metadata, &tags)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.MultipartUpload{}, ErrNotFound
	}
	if err != nil {
		return domain.MultipartUpload{}, err
	}
	upload.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	upload.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	upload.Headers, upload.Metadata, upload.Tags = decodeStringMap(headers), decodeStringMap(metadata), decodeStringMap(tags)
	return upload, nil
}

func (s *Store) ListMultipartParts(ctx context.Context, uploadID string) ([]domain.MultipartPart, error) {
	rows, err := s.query(ctx, `SELECT upload_id, part_number, path, size, etag, checksum_sha256, created_at, updated_at FROM multipart_parts WHERE upload_id = ? ORDER BY part_number ASC`, uploadID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.MultipartPart
	for rows.Next() {
		var part domain.MultipartPart
		var created, updated string
		if err := rows.Scan(&part.UploadID, &part.PartNumber, &part.Path, &part.Size, &part.ETag, &part.ChecksumSHA256, &created, &updated); err != nil {
			return nil, err
		}
		part.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
		part.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
		out = append(out, part)
	}
	return out, rows.Err()
}

func (s *Store) DeleteMultipartUpload(ctx context.Context, uploadID string) error {
	_, err := s.exec(ctx, `DELETE FROM multipart_uploads WHERE upload_id = ?`, uploadID)
	return err
}

var ErrNotFound = errors.New("not found")

type scanner interface{ Scan(dest ...any) error }

func scanProvider(row scanner) (domain.ProviderAccount, error) {
	var p domain.ProviderAccount
	var kind string
	var enabled int
	var settingsJSON string
	var created, updated, unavailableUntil, quotaCheckedAt string
	if err := row.Scan(&p.ID, &p.Name, &kind, &p.Endpoint, &p.Region, &p.Bucket, &p.AccessKey, &p.SecretEncrypted, &p.CapacityBytes, &p.UsedBytes, &p.RemoteCapacityBytes, &p.RemoteUsedBytes, &p.ReservedBytes, &p.MonthlyUploadedBytes, &p.MonthlyPeriod, &p.Priority, &enabled, &p.AvailabilityStatus, &p.AvailabilityMessage, &unavailableUntil, &p.QuotaSource, &quotaCheckedAt, &settingsJSON, &created, &updated); err != nil {
		return p, err
	}
	p.Kind = domain.ProviderKind(kind)
	p.Enabled = enabled == 1
	p.UnavailableUntil = parseOptionalTime(unavailableUntil)
	p.QuotaCheckedAt = parseOptionalTime(quotaCheckedAt)
	_ = json.Unmarshal([]byte(settingsJSON), &p.Settings)
	if p.Settings == nil {
		p.Settings = map[string]string{}
	}
	p.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	p.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	return p, nil
}

func scanObject(row scanner) (domain.ObjectRecord, error) {
	var obj domain.ObjectRecord
	var created, updated, headers, boundTo string
	if err := row.Scan(&obj.Bucket, &obj.Key, &obj.ProviderAccountID, &obj.RemoteBucket, &obj.RemoteKey, &obj.Size, &obj.ContentType, &obj.ETag, &obj.ChecksumSHA256, &obj.ReplicaStatus, &obj.Generation, &created, &updated, &obj.S3ETag, &headers, &boundTo); err != nil {
		return obj, err
	}
	obj.Headers = decodeStringMap(headers)
	dropForeignAttributes(&obj, boundTo)
	obj.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	obj.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	return obj, nil
}

func scanObjectWithProvider(row scanner) (domain.ObjectRecord, domain.ProviderAccount, error) {
	var obj domain.ObjectRecord
	var account domain.ProviderAccount
	var objectCreated, objectUpdated, objectHeaders, boundTo string
	var providerKind string
	var providerEnabled int
	var providerSettingsJSON string
	var providerCreated, providerUpdated, unavailableUntil, quotaCheckedAt string
	if err := row.Scan(
		&obj.Bucket, &obj.Key, &obj.ProviderAccountID, &obj.RemoteBucket, &obj.RemoteKey, &obj.Size,
		&obj.ContentType, &obj.ETag, &obj.ChecksumSHA256, &obj.ReplicaStatus, &obj.Generation, &objectCreated, &objectUpdated, &obj.S3ETag, &objectHeaders, &boundTo,
		&account.ID, &account.Name, &providerKind, &account.Endpoint, &account.Region, &account.Bucket,
		&account.AccessKey, &account.SecretEncrypted, &account.CapacityBytes, &account.UsedBytes,
		&account.RemoteCapacityBytes, &account.RemoteUsedBytes, &account.ReservedBytes,
		&account.MonthlyUploadedBytes, &account.MonthlyPeriod, &account.Priority, &providerEnabled,
		&account.AvailabilityStatus, &account.AvailabilityMessage, &unavailableUntil,
		&account.QuotaSource, &quotaCheckedAt, &providerSettingsJSON, &providerCreated, &providerUpdated,
	); err != nil {
		return obj, account, err
	}
	obj.Headers = decodeStringMap(objectHeaders)
	dropForeignAttributes(&obj, boundTo)
	obj.CreatedAt, _ = time.Parse(time.RFC3339Nano, objectCreated)
	obj.UpdatedAt, _ = time.Parse(time.RFC3339Nano, objectUpdated)
	account.Kind = domain.ProviderKind(providerKind)
	account.Enabled = providerEnabled == 1
	account.UnavailableUntil = parseOptionalTime(unavailableUntil)
	account.QuotaCheckedAt = parseOptionalTime(quotaCheckedAt)
	_ = json.Unmarshal([]byte(providerSettingsJSON), &account.Settings)
	if account.Settings == nil {
		account.Settings = map[string]string{}
	}
	account.CreatedAt, _ = time.Parse(time.RFC3339Nano, providerCreated)
	account.UpdatedAt, _ = time.Parse(time.RFC3339Nano, providerUpdated)
	return obj, account, nil
}

func scanObjectReplica(row scanner) (domain.ObjectReplica, error) {
	var replica domain.ObjectReplica
	var created, updated, nextAttempt, failedSince string
	if err := row.Scan(&replica.Bucket, &replica.Key, &replica.ProviderAccountID, &replica.RemoteBucket, &replica.RemoteKey, &replica.Size, &replica.ETag, &replica.ChecksumSHA256, &replica.Status, &replica.Error, &replica.Attempts, &replica.MaxAttempts, &nextAttempt, &replica.Generation, &created, &updated, &failedSince); err != nil {
		return replica, err
	}
	replica.FailedSince = parseOptionalTime(failedSince)
	replica.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	replica.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	replica.NextAttemptAt = parseOptionalTime(nextAttempt)
	return replica, nil
}

func scanHook(row scanner) (domain.Hook, error) {
	var hook domain.Hook
	var kind string
	var eventsJSON string
	var enabled int
	var created, updated string
	if err := row.Scan(&hook.ID, &hook.Name, &kind, &hook.URL, &hook.Method, &eventsJSON, &hook.HeadersEncrypted, &enabled, &created, &updated); err != nil {
		return hook, err
	}
	hook.Kind = domain.HookKind(kind)
	hook.Enabled = enabled == 1
	_ = json.Unmarshal([]byte(eventsJSON), &hook.Events)
	if hook.Events == nil {
		hook.Events = []string{}
	}
	hook.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	hook.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	return hook, nil
}

func scanHookDelivery(row scanner) (domain.HookDelivery, error) {
	var delivery domain.HookDelivery
	var nextAttemptAt, created, updated string
	if err := row.Scan(&delivery.ID, &delivery.HookID, &delivery.Event, &delivery.Bucket, &delivery.Key, &delivery.PayloadJSON, &delivery.Status, &delivery.Attempts, &delivery.MaxAttempts, &nextAttemptAt, &delivery.LastStatusCode, &delivery.LastError, &created, &updated); err != nil {
		return delivery, err
	}
	delivery.NextAttemptAt, _ = time.Parse(time.RFC3339Nano, nextAttemptAt)
	delivery.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	delivery.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	return delivery, nil
}

type rowsScanner interface {
	scanner
	Next() bool
	Err() error
}

func scanHookDeliveries(rows rowsScanner) ([]domain.HookDelivery, error) {
	var out []domain.HookDelivery
	for rows.Next() {
		delivery, err := scanHookDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, delivery)
	}
	return out, rows.Err()
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func (s *Store) CreateMigrationJob(ctx context.Context, job domain.MigrationJob) error {
	now := time.Now().UTC()
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	job.UpdatedAt = now
	if job.Status == "" {
		job.Status = domain.MigrationStatusPending
	}
	return s.execInBucket(ctx, job.Bucket, `
INSERT INTO migration_jobs (id, bucket, prefix, source_provider_id, target_provider_id, mode, status, total_objects, processed_objects, succeeded_objects, failed_objects, current_key, last_error, started_at, finished_at, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`, job.ID, job.Bucket, job.Prefix, job.SourceProviderID, job.TargetProviderID, job.Mode, job.Status, job.TotalObjects, job.ProcessedObjects, job.SucceededObjects, job.FailedObjects, job.CurrentKey, job.LastError, formatOptionalTime(job.StartedAt), formatOptionalTime(job.FinishedAt), job.CreatedAt.Format(time.RFC3339Nano), job.UpdatedAt.Format(time.RFC3339Nano))
}

func (s *Store) GetMigrationJob(ctx context.Context, id string) (domain.MigrationJob, error) {
	row := s.queryRow(ctx, `SELECT id, bucket, prefix, source_provider_id, target_provider_id, mode, status, total_objects, processed_objects, succeeded_objects, failed_objects, current_key, last_error, started_at, finished_at, created_at, updated_at FROM migration_jobs WHERE id = ?`, id)
	job, err := scanMigrationJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.MigrationJob{}, ErrNotFound
	}
	return job, err
}

func (s *Store) ListMigrationJobs(ctx context.Context, limit int) ([]domain.MigrationJob, error) {
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	rows, err := s.query(ctx, `SELECT id, bucket, prefix, source_provider_id, target_provider_id, mode, status, total_objects, processed_objects, succeeded_objects, failed_objects, current_key, last_error, started_at, finished_at, created_at, updated_at FROM migration_jobs ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.MigrationJob
	for rows.Next() {
		job, err := scanMigrationJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, job)
	}
	return out, rows.Err()
}

func (s *Store) ClaimNextMigrationJob(ctx context.Context) (domain.MigrationJob, bool, error) {
	rows, err := s.query(ctx, `SELECT id FROM migration_jobs WHERE status = ? ORDER BY created_at ASC LIMIT 5`, domain.MigrationStatusPending)
	if err != nil {
		return domain.MigrationJob{}, false, err
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return domain.MigrationJob{}, false, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return domain.MigrationJob{}, false, err
	}
	if err := rows.Close(); err != nil {
		return domain.MigrationJob{}, false, err
	}
	for _, id := range ids {
		now := time.Now().UTC().Format(time.RFC3339Nano)
		res, err := s.exec(ctx, `UPDATE migration_jobs SET status = ?, started_at = CASE WHEN started_at = '' THEN ? ELSE started_at END, updated_at = ? WHERE id = ? AND status = ?`, domain.MigrationStatusRunning, now, now, id, domain.MigrationStatusPending)
		if err != nil {
			return domain.MigrationJob{}, false, err
		}
		changed, _ := res.RowsAffected()
		if changed == 1 {
			job, err := s.GetMigrationJob(ctx, id)
			return job, true, err
		}
	}
	return domain.MigrationJob{}, false, nil
}

func (s *Store) RecoverStaleMigrationJobs(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.exec(ctx, `UPDATE migration_jobs SET status = ?, total_objects = 0, processed_objects = 0, succeeded_objects = 0, failed_objects = 0, current_key = '', finished_at = '', last_error = ?, updated_at = ? WHERE status = ? AND updated_at < ?`, domain.MigrationStatusPending, "recovered after worker interruption", time.Now().UTC().Format(time.RFC3339Nano), domain.MigrationStatusRunning, cutoff.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return 0, fmt.Errorf("recover stale migration jobs: %w", err)
	}
	return res.RowsAffected()
}

func (s *Store) TouchMigrationJob(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `UPDATE migration_jobs SET updated_at = ? WHERE id = ? AND status = ?`, time.Now().UTC().Format(time.RFC3339Nano), id, domain.MigrationStatusRunning)
	if err != nil {
		return fmt.Errorf("touch migration job: %w", err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateMigrationJob(ctx context.Context, job domain.MigrationJob) error {
	job.UpdatedAt = time.Now().UTC()
	_, err := s.exec(ctx, `
UPDATE migration_jobs SET
  status = ?, total_objects = ?, processed_objects = ?, succeeded_objects = ?, failed_objects = ?, current_key = ?, last_error = ?, started_at = ?, finished_at = ?, updated_at = ?
WHERE id = ?
`, job.Status, job.TotalObjects, job.ProcessedObjects, job.SucceededObjects, job.FailedObjects, job.CurrentKey, job.LastError, formatOptionalTime(job.StartedAt), formatOptionalTime(job.FinishedAt), job.UpdatedAt.Format(time.RFC3339Nano), job.ID)
	return err
}

func scanMigrationJob(row scanner) (domain.MigrationJob, error) {
	var job domain.MigrationJob
	var started, finished, created, updated string
	if err := row.Scan(&job.ID, &job.Bucket, &job.Prefix, &job.SourceProviderID, &job.TargetProviderID, &job.Mode, &job.Status, &job.TotalObjects, &job.ProcessedObjects, &job.SucceededObjects, &job.FailedObjects, &job.CurrentKey, &job.LastError, &started, &finished, &created, &updated); err != nil {
		return job, err
	}
	job.StartedAt = parseOptionalTime(started)
	job.FinishedAt = parseOptionalTime(finished)
	job.CreatedAt = parseOptionalTime(created)
	job.UpdatedAt = parseOptionalTime(updated)
	return job, nil
}

func formatOptionalTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func parseOptionalTime(value string) time.Time {
	if value == "" {
		return time.Time{}
	}
	parsed, _ := time.Parse(time.RFC3339Nano, value)
	return parsed
}

func encodeStringMap(value map[string]string) string {
	// A map of strings always marshals.
	encoded, _ := json.Marshal(nonNilStringMap(value))
	return string(encoded)
}

func decodeStringMap(encoded string) map[string]string {
	var value map[string]string
	if json.Unmarshal([]byte(encoded), &value) != nil || len(value) == 0 {
		return nil
	}
	return value
}

// keyColumn is the object key as listings compare and order it. S3 uses UTF-8
// binary order, which is what SQLite does; PostgreSQL would otherwise apply the
// collation of the database.
func (s *Store) keyColumn() string {
	if s.dialect == dialectPostgres {
		return `key COLLATE "C"`
	}
	return `key`
}

// prefixEnd returns the first string, in binary order, after every string that
// starts with prefix.
func prefixEnd(prefix string) (string, bool) {
	runes := []rune(prefix)
	for i := len(runes) - 1; i >= 0; i-- {
		next := runes[i] + 1
		if next >= 0xD800 && next <= 0xDFFF {
			next = 0xE000
		}
		if next <= utf8.MaxRune {
			return string(runes[:i]) + string(next), true
		}
	}
	return "", false
}
