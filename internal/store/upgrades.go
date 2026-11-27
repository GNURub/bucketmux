package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// upgradeVercelAccess records that Vercel accounts stored before private became
// the default were given the access they were using.
const upgradeVercelAccess = "vercel-access-public"

// applyDataUpgrades changes stored data once for the whole database. Each
// upgrade and its record commit together, and the record is written first, so
// replicas that start at the same time apply it once.
func (s *Store) applyDataUpgrades(ctx context.Context) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, s.rebind(`INSERT INTO schema_upgrades (name, applied_at) VALUES (?, ?) ON CONFLICT(name) DO NOTHING`), upgradeVercelAccess, time.Now().UTC().Format(time.RFC3339Nano))
		if err != nil {
			return err
		}
		if first, err := result.RowsAffected(); err != nil || first == 0 {
			return err
		}
		return s.keepVercelAccessPublic(ctx, tx)
	})
	if err != nil {
		return fmt.Errorf("apply data upgrade %s: %w", upgradeVercelAccess, err)
	}
	return nil
}

// keepVercelAccessPublic persists access=public for the accounts without an
// access setting: the releases that created them uploaded public blobs.
func (s *Store) keepVercelAccessPublic(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, s.rebind(`SELECT id, settings_json FROM provider_accounts WHERE kind = ?`), string(domain.ProviderKindVercelBlob))
	if err != nil {
		return err
	}
	changed := map[string]map[string]string{}
	for rows.Next() {
		var id, encoded string
		if err := rows.Scan(&id, &encoded); err != nil {
			_ = rows.Close()
			return err
		}
		var settings map[string]string
		if err := json.Unmarshal([]byte(encoded), &settings); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read the settings of provider %s: %w", id, err)
		}
		if strings.TrimSpace(settings["access"]) != "" {
			continue
		}
		if settings == nil {
			settings = map[string]string{}
		}
		settings["access"] = "public"
		changed[id] = settings
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for id, settings := range changed {
		encoded, err := json.Marshal(settings)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET settings_json = ?, updated_at = ? WHERE id = ?`), string(encoded), time.Now().UTC().Format(time.RFC3339Nano), id); err != nil {
			return err
		}
	}
	return nil
}
