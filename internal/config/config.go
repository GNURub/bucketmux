package config

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Server       ServerConfig       `yaml:"server"`
	Store        StoreConfig        `yaml:"store"`
	Coordination CoordinationConfig `yaml:"coordination"`
	S3           S3Config           `yaml:"s3"`
	Admin        AdminConfig        `yaml:"admin"`
	WASMPlugins  WASMPluginConfig   `yaml:"wasm_plugins"`
	Providers    []ProviderConfig   `yaml:"providers"`
	Buckets      []BucketConfig     `yaml:"buckets"`
}

type ServerConfig struct {
	Addr                  string `yaml:"addr"`
	DataDir               string `yaml:"data_dir"`
	MultipartStagingDir   string `yaml:"multipart_staging_dir"`
	DBPath                string `yaml:"db_path"`
	MasterKey             string `yaml:"master_key"`
	PublicBaseURL         string `yaml:"public_base_url"`
	MaxUploadBytes        int64  `yaml:"max_upload_bytes"`
	MaxMultipartPartBytes int64  `yaml:"max_multipart_part_bytes"`
	MaxAdminBodyBytes     int64  `yaml:"max_admin_body_bytes"`
	// MultipartUploadTTLHours is how long a multipart upload without activity
	// keeps its staged parts. Zero means 168 (seven days); a negative value
	// keeps uploads until they are completed or aborted.
	MultipartUploadTTLHours int `yaml:"multipart_upload_ttl_hours"`
	// AllowInsecureCredentials accepts the published example credentials on an
	// address other than loopback.
	AllowInsecureCredentials bool `yaml:"allow_insecure_credentials"`
}

type StoreConfig struct {
	Kind         string              `yaml:"kind"`
	SQLite       SQLiteStoreConfig   `yaml:"sqlite"`
	Postgres     PostgresStoreConfig `yaml:"postgres"`
	VectorSearch VectorSearchConfig  `yaml:"vector_search"`
}

type VectorSearchConfig struct {
	Backend        string `yaml:"backend"`
	HNSWM          int    `yaml:"hnsw_m"`
	EFConstruction int    `yaml:"ef_construction"`
	EFSearch       int    `yaml:"ef_search"`
	MaxScanTuples  int    `yaml:"max_scan_tuples"`
	MaxProfiles    int    `yaml:"max_profiles"`
}

type SQLiteStoreConfig struct {
	Path         string `yaml:"path"`
	MaxOpenConns int    `yaml:"max_open_conns"`
	MaxIdleConns int    `yaml:"max_idle_conns"`
}

type PostgresStoreConfig struct {
	DSN          string `yaml:"dsn"`
	MaxOpenConns int    `yaml:"max_open_conns"`
	MaxIdleConns int    `yaml:"max_idle_conns"`
}

type CoordinationConfig struct {
	Kind  string      `yaml:"kind"`
	Redis RedisConfig `yaml:"redis"`
}

type RedisConfig struct {
	Addr            string `yaml:"addr"`
	Password        string `yaml:"password"`
	DB              int    `yaml:"db"`
	KeyPrefix       string `yaml:"key_prefix"`
	LeaseTTLSeconds int    `yaml:"lease_ttl_seconds"`
}

type S3Config struct {
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
	Region    string `yaml:"region"`
}

type AdminConfig struct {
	Enabled  bool       `yaml:"enabled"`
	Username string     `yaml:"username"`
	Password string     `yaml:"password"`
	OIDC     OIDCConfig `yaml:"oidc"`
}

type OIDCConfig struct {
	Enabled       bool     `yaml:"enabled"`
	IssuerURL     string   `yaml:"issuer_url"`
	ClientID      string   `yaml:"client_id"`
	ClientSecret  string   `yaml:"client_secret"`
	RedirectURL   string   `yaml:"redirect_url"`
	Scopes        []string `yaml:"scopes"`
	AllowedGroups []string `yaml:"allowed_groups"`
	// AllowAnyUser makes every identity of the issuer an administrator. It is
	// required when AllowedGroups is empty.
	AllowAnyUser bool `yaml:"allow_any_user"`
	SessionHours int  `yaml:"session_hours"`
}

type WASMPluginConfig struct {
	Enabled                 bool  `yaml:"enabled"`
	MaxModuleBytes          int64 `yaml:"max_module_bytes"`
	DefaultTimeoutMillis    int   `yaml:"default_timeout_millis"`
	DefaultMemoryLimitBytes int64 `yaml:"default_memory_limit_bytes"`
	DefaultMaxInputBytes    int64 `yaml:"default_max_input_bytes"`
	DefaultMaxOutputBytes   int64 `yaml:"default_max_output_bytes"`
	DefaultMaxAttempts      int   `yaml:"default_max_attempts"`
}

type ProviderConfig struct {
	ID            string            `yaml:"id"`
	Name          string            `yaml:"name"`
	Kind          string            `yaml:"kind"`
	Endpoint      string            `yaml:"endpoint"`
	Region        string            `yaml:"region"`
	Bucket        string            `yaml:"bucket"`
	AccessKey     string            `yaml:"access_key"`
	SecretKey     string            `yaml:"secret_key"`
	CapacityBytes int64             `yaml:"capacity_bytes"`
	Priority      int               `yaml:"priority"`
	Enabled       *bool             `yaml:"enabled"`
	Settings      map[string]string `yaml:"settings"`
}

type BucketConfig struct {
	Name                   string                `yaml:"name"`
	ReplicationEnabled     bool                  `yaml:"replication_enabled"`
	ReplicationProviderIDs []string              `yaml:"replication_provider_ids"`
	VersioningEnabled      *bool                 `yaml:"versioning_enabled,omitempty"`
	TrashEnabled           *bool                 `yaml:"trash_enabled,omitempty"`
	TrashRetentionDays     *int                  `yaml:"trash_retention_days,omitempty"`
	ObjectLockEnabled      *bool                 `yaml:"object_lock_enabled,omitempty"`
	DefaultRetentionMode   *string               `yaml:"default_retention_mode,omitempty"`
	DefaultRetentionDays   *int                  `yaml:"default_retention_days,omitempty"`
	LifecycleRules         []LifecycleRuleConfig `yaml:"lifecycle_rules,omitempty"`
	// Placement restricts writes to its shards and determines their copies. A
	// bucket without it keeps the placement stored through the admin API.
	Placement *PlacementConfig `yaml:"placement,omitempty"`
}

type LifecycleRuleConfig struct {
	ID                  string `yaml:"id"`
	Prefix              string `yaml:"prefix,omitempty"`
	ExpireAfterDays     int    `yaml:"expire_after_days,omitempty"`
	PurgeTrashAfterDays int    `yaml:"purge_trash_after_days,omitempty"`
	Enabled             bool   `yaml:"enabled"`
}

func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return cfg, fmt.Errorf("read config: %w", err)
			}
		} else if err := yaml.Unmarshal(data, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config: %w", err)
		}
	}
	applyEnv(&cfg)
	cfg.Normalize()
	return cfg, cfg.Validate()
}

func Default() Config {
	return Config{
		Server: ServerConfig{
			Addr:                  ":8080",
			DataDir:               "/data",
			DBPath:                "/data/switcher.db",
			MaxUploadBytes:        5 << 30,
			MaxMultipartPartBytes: 512 << 20,
			MaxAdminBodyBytes:     1 << 20,
		},
		Store: StoreConfig{
			Kind: "sqlite", SQLite: SQLiteStoreConfig{Path: "/data/switcher.db", MaxOpenConns: 4, MaxIdleConns: 4}, Postgres: PostgresStoreConfig{MaxOpenConns: 25, MaxIdleConns: 10},
			VectorSearch: VectorSearchConfig{Backend: "auto", HNSWM: 16, EFConstruction: 64, EFSearch: 100, MaxScanTuples: 20_000, MaxProfiles: 64},
		},
		Coordination: CoordinationConfig{Kind: "database", Redis: RedisConfig{Addr: "127.0.0.1:6379", KeyPrefix: "bucketmux", LeaseTTLSeconds: 5}},
		S3:           S3Config{Region: "auto"},
		Admin:        AdminConfig{Enabled: false, Username: "admin"},
		WASMPlugins:  WASMPluginConfig{Enabled: true, MaxModuleBytes: 16 << 20, DefaultTimeoutMillis: 30_000, DefaultMemoryLimitBytes: 128 << 20, DefaultMaxInputBytes: 512 << 20, DefaultMaxOutputBytes: 512 << 20, DefaultMaxAttempts: 3},
		Buckets:      []BucketConfig{{Name: "images"}},
	}
}

func (c Config) Validate() error {
	if c.Server.Addr == "" {
		return errors.New("server.addr is required")
	}
	if c.Server.DBPath == "" {
		if (c.Store.Kind == "" || c.Store.Kind == "sqlite") && c.Store.SQLite.Path == "" {
			return errors.New("server.db_path or store.sqlite.path is required")
		}
	}
	if c.Store.Kind == "" {
		c.Store.Kind = "sqlite"
	}
	switch c.Store.Kind {
	case "sqlite":
		if c.Store.SQLite.Path == "" && c.Server.DBPath == "" {
			return errors.New("store.sqlite.path or server.db_path is required")
		}
	case "postgres":
		if strings.TrimSpace(c.Store.Postgres.DSN) == "" {
			return errors.New("store.postgres.dsn or POSTGRES_DSN is required when store.kind=postgres")
		}
	default:
		return fmt.Errorf("unknown store.kind %q", c.Store.Kind)
	}
	switch c.Store.VectorSearch.Backend {
	case "", "auto", "exact":
	case "pgvector":
		if c.Store.Kind != "postgres" {
			return errors.New("store.vector_search.backend=pgvector requires store.kind=postgres")
		}
	default:
		return fmt.Errorf("unknown store.vector_search.backend %q", c.Store.VectorSearch.Backend)
	}
	vector := c.Store.VectorSearch
	if vector.HNSWM < 2 || vector.HNSWM > 100 || vector.EFConstruction < 4 || vector.EFConstruction > 10_000 || vector.EFSearch < 1 || vector.EFSearch > 10_000 || vector.MaxScanTuples < 1 || vector.MaxProfiles < 1 || vector.MaxProfiles > 1024 {
		return errors.New("store.vector_search HNSW/search limits are outside supported bounds")
	}
	switch c.Coordination.Kind {
	case "", "database":
	case "redis":
		if strings.TrimSpace(c.Coordination.Redis.Addr) == "" {
			return errors.New("coordination.redis.addr is required when coordination.kind=redis")
		}
	default:
		return fmt.Errorf("unknown coordination.kind %q", c.Coordination.Kind)
	}
	if c.Server.MasterKey == "" {
		return errors.New("server.master_key or MASTER_KEY is required")
	}
	if c.Server.MaxUploadBytes <= 0 {
		return errors.New("server.max_upload_bytes must be greater than zero")
	}
	if c.Server.MaxMultipartPartBytes <= 0 || c.Server.MaxMultipartPartBytes > c.Server.MaxUploadBytes {
		return errors.New("server.max_multipart_part_bytes must be greater than zero and no larger than max_upload_bytes")
	}
	if c.Server.MaxAdminBodyBytes <= 0 {
		return errors.New("server.max_admin_body_bytes must be greater than zero")
	}
	if c.WASMPlugins.MaxModuleBytes <= 0 || c.WASMPlugins.DefaultTimeoutMillis <= 0 || c.WASMPlugins.DefaultMemoryLimitBytes <= 0 || c.WASMPlugins.DefaultMaxInputBytes <= 0 || c.WASMPlugins.DefaultMaxOutputBytes <= 0 || c.WASMPlugins.DefaultMaxAttempts <= 0 {
		return errors.New("wasm plugin limits must be greater than zero")
	}
	if c.WASMPlugins.MaxModuleBytes > 128<<20 || c.WASMPlugins.DefaultMemoryLimitBytes > 1<<30 || c.WASMPlugins.DefaultTimeoutMillis > 600_000 {
		return errors.New("wasm plugin defaults exceed the hard module, memory, or timeout ceiling")
	}
	if c.S3.AccessKey == "" || c.S3.SecretKey == "" {
		return errors.New("s3.access_key and s3.secret_key are required")
	}
	if c.Admin.Enabled && (c.Admin.Username == "" || c.Admin.Password == "") {
		if !c.Admin.OIDC.Enabled {
			return errors.New("admin username/password or OIDC are required when admin is enabled")
		}
	}
	if c.Admin.OIDC.Enabled {
		if c.Admin.OIDC.IssuerURL == "" || c.Admin.OIDC.ClientID == "" || c.Admin.OIDC.ClientSecret == "" || c.Admin.OIDC.RedirectURL == "" {
			return errors.New("admin OIDC issuer_url, client_id, client_secret and redirect_url are required")
		}
		for name, raw := range map[string]string{"issuer_url": c.Admin.OIDC.IssuerURL, "redirect_url": c.Admin.OIDC.RedirectURL} {
			parsed, err := url.Parse(raw)
			if err != nil || parsed.Scheme == "" || parsed.Host == "" {
				return fmt.Errorf("admin OIDC %s must be an absolute URL", name)
			}
		}
	}
	if err := c.refusePublishedCredentials(); err != nil {
		return err
	}
	if c.Admin.Enabled && c.Admin.OIDC.Enabled && !c.Admin.OIDC.AllowAnyUser && !slices.ContainsFunc(c.Admin.OIDC.AllowedGroups, func(group string) bool { return strings.TrimSpace(group) != "" }) {
		return errors.New("admin.oidc.allowed_groups (ADMIN_OIDC_ALLOWED_GROUPS) is empty, which would make every identity of the issuer an administrator; list the allowed groups, or set admin.oidc.allow_any_user (ADMIN_OIDC_ALLOW_ANY_USER=true) if that is intended")
	}
	for _, p := range c.Providers {
		if p.ID == "" || p.Kind == "" || p.Bucket == "" {
			return fmt.Errorf("provider %q must define id, kind and bucket", p.Name)
		}
	}
	for _, bucket := range c.Buckets {
		if bucket.Name == "" {
			return errors.New("every bucket must define a name")
		}
		if bucket.TrashRetentionDays != nil && *bucket.TrashRetentionDays < 0 {
			return fmt.Errorf("bucket %q trash_retention_days cannot be negative", bucket.Name)
		}
		if days := bucket.DefaultRetentionDays; days != nil && (*days < 0 || *days > domain.MaxRetentionDays) {
			return fmt.Errorf("bucket %q default_retention_days must be between 0 and %d", bucket.Name, domain.MaxRetentionDays)
		}
		if bucket.DefaultRetentionMode != nil && *bucket.DefaultRetentionMode != "" && !strings.EqualFold(*bucket.DefaultRetentionMode, "governance") && !strings.EqualFold(*bucket.DefaultRetentionMode, "compliance") {
			return fmt.Errorf("bucket %q default_retention_mode must be governance or compliance", bucket.Name)
		}
		// Longer periods overflow time.Duration, and an expiry cutoff would
		// then lie in the future.
		if days := bucket.TrashRetentionDays; days != nil && *days > domain.MaxRetentionDays {
			return fmt.Errorf("bucket %q trash_retention_days must be at most %d", bucket.Name, domain.MaxRetentionDays)
		}
		rules := make([]domain.LifecycleRule, len(bucket.LifecycleRules))
		for i, rule := range bucket.LifecycleRules {
			rules[i] = domain.LifecycleRule{ID: rule.ID, Prefix: rule.Prefix, ExpireAfterDays: rule.ExpireAfterDays, PurgeTrashAfterDays: rule.PurgeTrashAfterDays, Enabled: rule.Enabled}
		}
		if err := domain.CheckLifecycleRuleBounds(rules); err != nil {
			return fmt.Errorf("bucket %q: %w", bucket.Name, err)
		}
		if err := c.CheckBucketPlacement(bucket); err != nil {
			return fmt.Errorf("bucket %q placement: %w", bucket.Name, err)
		}
		// Rules that older releases accepted are stored already, so they only
		// warn instead of stopping the service.
		if err := domain.ValidateLifecycleRules(rules, nil); err != nil {
			log.Printf("config: bucket %q: %v; the management APIs refuse such new rules", bucket.Name, err)
		}
	}
	return nil
}

// refusePublishedCredentials rejects the credentials of the example files of
// this repository unless only this host can reach the server.
func (c Config) refusePublishedCredentials() error {
	if c.Server.AllowInsecureCredentials || loopbackOnly(c.Server.Addr) {
		return nil
	}
	var published []string
	if slices.Contains([]string{"change-me-use-a-long-random-secret", "replace-with-a-long-random-secret", "change-me-use-MASTER_KEY-env"}, c.Server.MasterKey) {
		published = append(published, "server.master_key (MASTER_KEY)")
	}
	if c.S3.SecretKey == "local-secret-key" {
		published = append(published, "s3.secret_key (S3_SECRET_KEY)")
	}
	if c.Admin.Enabled && c.Admin.Password == "change-me" {
		published = append(published, "admin.password (ADMIN_PASSWORD)")
	}
	if len(published) == 0 {
		return nil
	}
	return fmt.Errorf("%s still hold published example values and server.addr %q is reachable from other hosts; set private values, listen on a loopback address, or set server.allow_insecure_credentials (ALLOW_INSECURE_CREDENTIALS=true) for development. Provider secrets are encrypted with MASTER_KEY: if this installation already stores them under an example master key, changing it makes them unreadable, so keep it with the opt out until you have entered them again under a new key", strings.Join(published, ", "), c.Server.Addr)
}

// loopbackOnly reports whether a listen address accepts only local connections.
func loopbackOnly(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || ip != nil && ip.IsLoopback()
}

func (c *Config) Normalize() {
	if c.Server.DataDir == "" {
		c.Server.DataDir = "/data"
	}
	if c.Server.MultipartStagingDir == "" {
		c.Server.MultipartStagingDir = strings.TrimRight(c.Server.DataDir, "/") + "/multipart"
	}
	if c.Server.MaxUploadBytes == 0 {
		c.Server.MaxUploadBytes = 5 << 30
	}
	if c.Server.MaxMultipartPartBytes == 0 {
		c.Server.MaxMultipartPartBytes = 512 << 20
	}
	if c.Server.MaxAdminBodyBytes == 0 {
		c.Server.MaxAdminBodyBytes = 1 << 20
	}
	if c.Server.MultipartUploadTTLHours == 0 {
		c.Server.MultipartUploadTTLHours = 168
	}
	if c.WASMPlugins.MaxModuleBytes == 0 {
		c.WASMPlugins.MaxModuleBytes = 16 << 20
	}
	if c.WASMPlugins.DefaultTimeoutMillis == 0 {
		c.WASMPlugins.DefaultTimeoutMillis = 30_000
	}
	if c.WASMPlugins.DefaultMemoryLimitBytes == 0 {
		c.WASMPlugins.DefaultMemoryLimitBytes = 128 << 20
	}
	if c.WASMPlugins.DefaultMaxInputBytes == 0 {
		c.WASMPlugins.DefaultMaxInputBytes = 512 << 20
	}
	if c.WASMPlugins.DefaultMaxOutputBytes == 0 {
		c.WASMPlugins.DefaultMaxOutputBytes = 512 << 20
	}
	if c.WASMPlugins.DefaultMaxAttempts == 0 {
		c.WASMPlugins.DefaultMaxAttempts = 3
	}
	c.Store.Kind = strings.TrimSpace(c.Store.Kind)
	if c.Store.Kind == "" {
		c.Store.Kind = "sqlite"
	}
	if c.Store.Postgres.MaxOpenConns == 0 {
		c.Store.Postgres.MaxOpenConns = 25
	}
	if c.Store.Postgres.MaxIdleConns == 0 {
		c.Store.Postgres.MaxIdleConns = 10
	}
	c.Store.VectorSearch.Backend = strings.ToLower(strings.TrimSpace(c.Store.VectorSearch.Backend))
	if c.Store.VectorSearch.Backend == "" {
		c.Store.VectorSearch.Backend = "auto"
	}
	if c.Store.VectorSearch.HNSWM == 0 {
		c.Store.VectorSearch.HNSWM = 16
	}
	if c.Store.VectorSearch.EFConstruction == 0 {
		c.Store.VectorSearch.EFConstruction = 64
	}
	if c.Store.VectorSearch.EFSearch == 0 {
		c.Store.VectorSearch.EFSearch = 100
	}
	if c.Store.VectorSearch.MaxScanTuples == 0 {
		c.Store.VectorSearch.MaxScanTuples = 20_000
	}
	if c.Store.VectorSearch.MaxProfiles == 0 {
		c.Store.VectorSearch.MaxProfiles = 64
	}
	if c.Store.SQLite.MaxOpenConns == 0 {
		c.Store.SQLite.MaxOpenConns = 4
	}
	if c.Store.SQLite.MaxIdleConns == 0 {
		c.Store.SQLite.MaxIdleConns = 4
	}
	if c.Store.SQLite.Path == "" {
		c.Store.SQLite.Path = c.Server.DBPath
	}
	if c.Server.DBPath == "" {
		c.Server.DBPath = c.Store.SQLite.Path
	}
	c.Coordination.Kind = strings.TrimSpace(c.Coordination.Kind)
	if c.Coordination.Kind == "" {
		c.Coordination.Kind = "database"
	}
	if c.Coordination.Redis.Addr == "" {
		c.Coordination.Redis.Addr = "127.0.0.1:6379"
	}
	if c.Coordination.Redis.KeyPrefix == "" {
		c.Coordination.Redis.KeyPrefix = "bucketmux"
	}
	if c.Coordination.Redis.LeaseTTLSeconds == 0 {
		c.Coordination.Redis.LeaseTTLSeconds = 5
	}
	if len(c.Admin.OIDC.Scopes) == 0 {
		c.Admin.OIDC.Scopes = []string{"openid", "profile", "email"}
	}
	if c.Admin.OIDC.SessionHours <= 0 {
		c.Admin.OIDC.SessionHours = 8
	}
}

func applyEnv(c *Config) {
	setString(&c.Server.Addr, "ADDR")
	setString(&c.Server.DataDir, "DATA_DIR")
	setString(&c.Server.MultipartStagingDir, "MULTIPART_STAGING_DIR")
	if value := strings.TrimSpace(os.Getenv("DB_PATH")); value != "" {
		c.Server.DBPath = value
		c.Store.SQLite.Path = value
	}
	setString(&c.Server.MasterKey, "MASTER_KEY")
	setString(&c.Server.PublicBaseURL, "PUBLIC_BASE_URL")
	setInt64(&c.Server.MaxUploadBytes, "MAX_UPLOAD_BYTES")
	setInt64(&c.Server.MaxMultipartPartBytes, "MAX_MULTIPART_PART_BYTES")
	setInt64(&c.Server.MaxAdminBodyBytes, "MAX_ADMIN_BODY_BYTES")
	setInt(&c.Server.MultipartUploadTTLHours, "MULTIPART_UPLOAD_TTL_HOURS")
	if value := strings.TrimSpace(os.Getenv("ALLOW_INSECURE_CREDENTIALS")); value != "" {
		c.Server.AllowInsecureCredentials, _ = strconv.ParseBool(value)
	}
	setString(&c.Store.Kind, "STORE_KIND")
	setString(&c.Store.SQLite.Path, "SQLITE_PATH")
	setInt(&c.Store.SQLite.MaxOpenConns, "SQLITE_MAX_OPEN_CONNS")
	setInt(&c.Store.SQLite.MaxIdleConns, "SQLITE_MAX_IDLE_CONNS")
	setString(&c.Store.Postgres.DSN, "POSTGRES_DSN")
	setInt(&c.Store.Postgres.MaxOpenConns, "POSTGRES_MAX_OPEN_CONNS")
	setInt(&c.Store.Postgres.MaxIdleConns, "POSTGRES_MAX_IDLE_CONNS")
	setString(&c.Store.VectorSearch.Backend, "VECTOR_SEARCH_BACKEND")
	setInt(&c.Store.VectorSearch.HNSWM, "VECTOR_SEARCH_HNSW_M")
	setInt(&c.Store.VectorSearch.EFConstruction, "VECTOR_SEARCH_EF_CONSTRUCTION")
	setInt(&c.Store.VectorSearch.EFSearch, "VECTOR_SEARCH_EF_SEARCH")
	setInt(&c.Store.VectorSearch.MaxScanTuples, "VECTOR_SEARCH_MAX_SCAN_TUPLES")
	setInt(&c.Store.VectorSearch.MaxProfiles, "VECTOR_SEARCH_MAX_PROFILES")
	setString(&c.Coordination.Kind, "COORDINATION_KIND")
	setString(&c.Coordination.Redis.Addr, "REDIS_ADDR")
	setString(&c.Coordination.Redis.Password, "REDIS_PASSWORD")
	setInt(&c.Coordination.Redis.DB, "REDIS_DB")
	setString(&c.Coordination.Redis.KeyPrefix, "REDIS_KEY_PREFIX")
	setInt(&c.Coordination.Redis.LeaseTTLSeconds, "REDIS_LEASE_TTL_SECONDS")
	setString(&c.S3.AccessKey, "S3_ACCESS_KEY")
	setString(&c.S3.SecretKey, "S3_SECRET_KEY")
	setString(&c.S3.Region, "S3_REGION")
	setString(&c.Admin.Username, "ADMIN_USER")
	setString(&c.Admin.Password, "ADMIN_PASSWORD")
	setString(&c.Admin.OIDC.IssuerURL, "ADMIN_OIDC_ISSUER_URL")
	setString(&c.Admin.OIDC.ClientID, "ADMIN_OIDC_CLIENT_ID")
	setString(&c.Admin.OIDC.ClientSecret, "ADMIN_OIDC_CLIENT_SECRET")
	setString(&c.Admin.OIDC.RedirectURL, "ADMIN_OIDC_REDIRECT_URL")
	setInt(&c.Admin.OIDC.SessionHours, "ADMIN_OIDC_SESSION_HOURS")
	setInt64(&c.WASMPlugins.MaxModuleBytes, "WASM_PLUGIN_MAX_MODULE_BYTES")
	setInt(&c.WASMPlugins.DefaultTimeoutMillis, "WASM_PLUGIN_DEFAULT_TIMEOUT_MILLIS")
	setInt64(&c.WASMPlugins.DefaultMemoryLimitBytes, "WASM_PLUGIN_DEFAULT_MEMORY_LIMIT_BYTES")
	setInt64(&c.WASMPlugins.DefaultMaxInputBytes, "WASM_PLUGIN_DEFAULT_MAX_INPUT_BYTES")
	setInt64(&c.WASMPlugins.DefaultMaxOutputBytes, "WASM_PLUGIN_DEFAULT_MAX_OUTPUT_BYTES")
	setInt(&c.WASMPlugins.DefaultMaxAttempts, "WASM_PLUGIN_DEFAULT_MAX_ATTEMPTS")
	if value := strings.TrimSpace(os.Getenv("WASM_PLUGINS_ENABLED")); value != "" {
		c.WASMPlugins.Enabled, _ = strconv.ParseBool(value)
	}
	if value := strings.TrimSpace(os.Getenv("ADMIN_OIDC_ENABLED")); value != "" {
		c.Admin.OIDC.Enabled, _ = strconv.ParseBool(value)
	}
	if value := strings.TrimSpace(os.Getenv("ADMIN_OIDC_ALLOWED_GROUPS")); value != "" {
		c.Admin.OIDC.AllowedGroups = splitCSV(value)
	}
	if value := strings.TrimSpace(os.Getenv("ADMIN_OIDC_ALLOW_ANY_USER")); value != "" {
		c.Admin.OIDC.AllowAnyUser, _ = strconv.ParseBool(value)
	}
	if v := strings.TrimSpace(os.Getenv("ADMIN_ENABLED")); v != "" {
		parsed, err := strconv.ParseBool(v)
		if err == nil {
			c.Admin.Enabled = parsed
		}
	}
}

func setString(target *string, env string) {
	if value := strings.TrimSpace(os.Getenv(env)); value != "" {
		*target = value
	}
}

func setInt(target *int, env string) {
	if value := strings.TrimSpace(os.Getenv(env)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err == nil {
			*target = parsed
		}
	}
}

func setInt64(target *int64, env string) {
	if value := strings.TrimSpace(os.Getenv(env)); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err == nil {
			*target = parsed
		}
	}
}

func splitCSV(value string) []string {
	var result []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			result = append(result, item)
		}
	}
	return result
}
