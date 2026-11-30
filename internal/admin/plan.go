package admin

// The plan of a declarative apply: what it would destroy, weaken or make
// irreversible. It writes nothing.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

func (h *Handler) planDeclarativeConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
		return
	}
	// Decoded as apply decodes it.
	var request declarativeConfig
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeProblem(w, http.StatusBadRequest, "invalid-json", err.Error())
		return
	}
	losses, err := h.declarativeLosses(r, request)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, "plan-failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"losses": losses})
}

func (h *Handler) declarativeLosses(r *http.Request, request declarativeConfig) ([]string, error) {
	report := []string{}
	seen := map[string]bool{}
	// add reports the losses of one entry. A later entry of the same resource
	// replaces the earlier one, which this comparison does not follow.
	add := func(kind, name string, losses []string) {
		resource := fmt.Sprintf("%s %q", kind, name)
		if seen[resource] {
			losses = append(losses, "is declared more than once; only the last entry is kept")
		}
		seen[resource] = true
		if len(losses) > 0 {
			report = append(report, resource+": "+strings.Join(losses, "; "))
		}
	}
	for _, provider := range request.Providers {
		account := provider.toDomain()
		if account.ID == "" || account.Kind == "" || account.Bucket == "" {
			return nil, errors.New("every provider requires id, kind and bucket")
		}
		losses, err := h.svc.ProviderReplacementLosses(r.Context(), account, provider.SecretKey)
		if err != nil {
			return nil, err
		}
		add("provider", account.ID, losses)
	}
	for _, bucket := range request.Buckets {
		if bucket.Name == "" {
			return nil, errors.New("every bucket requires name")
		}
		current, err := h.svc.Store.GetBucket(r.Context(), bucket.Name)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return nil, err
		}
		normalizeBucketTargets(&bucket)
		// What apply would store: an omitted placement is kept.
		if bucket, err = domain.ResolvePlacement(current, bucket); err != nil {
			return nil, err
		}
		// The store defaults an omitted trash retention.
		if bucket.TrashRetentionDays <= 0 {
			bucket.TrashRetentionDays = domain.DefaultTrashRetentionDays
		}
		add("bucket", bucket.Name, domain.BucketReplacementRisks(current, bucket))
	}
	for _, hook := range request.Hooks {
		next := hook.toDomain()
		losses, err := h.svc.HookReplacementLosses(r.Context(), next)
		if err != nil {
			return nil, err
		}
		add("hook", strings.TrimSpace(next.ID), losses)
	}
	for _, plugin := range request.WASMPlugins {
		next := plugin.toDomain()
		losses, err := h.svc.WASMPluginReplacementLosses(r.Context(), next)
		if err != nil {
			return nil, err
		}
		add("wasm plugin", next.ID, losses)
	}
	return report, nil
}
