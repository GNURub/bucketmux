package admin

// Audit events of admin changes. No event carries a secret, header, URL or
// configuration value.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// audit records an event of the actor of a request. The change already happened,
// so the record outlives a canceled request.
func (h *Handler) audit(r *http.Request, event domain.AuditEvent) {
	event.Actor = app.AuditActorFromRequest(r)
	h.svc.RecordAuditEvent(context.WithoutCancel(r.Context()), event)
}

func (h *Handler) auditCredential(r *http.Request, action string, credential domain.AccessCredential) {
	h.audit(r, domain.AuditEvent{Action: action, TargetID: credential.ID, Detail: fmt.Sprintf("role=%s enabled=%t", credential.Role, credential.Enabled)})
}

// upsertHook saves a hook and records whether it was created or updated.
func (h *Handler) upsertHook(r *http.Request, hook domain.Hook) error {
	id := strings.TrimSpace(hook.ID)
	_, lookupErr := h.svc.Store.GetHook(r.Context(), id)
	if err := h.svc.UpsertHookFromAdmin(r.Context(), hook); err != nil {
		return err
	}
	action := domain.AuditActionHookUpdated
	if errors.Is(lookupErr, store.ErrNotFound) {
		action = domain.AuditActionHookCreated
	}
	h.audit(r, domain.AuditEvent{Action: action, TargetID: id, Detail: fmt.Sprintf("events=%s enabled=%t headers_sent=%t", strings.Join(hook.Events, ","), hook.Enabled, len(hook.Headers) > 0)})
	return nil
}

// upsertWASMPlugin saves a plugin and records whether it was created or updated.
func (h *Handler) upsertWASMPlugin(r *http.Request, plugin domain.WASMPlugin) error {
	_, lookupErr := h.svc.Store.GetWASMPlugin(r.Context(), plugin.ID)
	if err := h.svc.UpsertWASMPlugin(r.Context(), plugin); err != nil {
		return err
	}
	action := domain.AuditActionWASMPluginUpdated
	if errors.Is(lookupErr, store.ErrNotFound) {
		action = domain.AuditActionWASMPluginCreated
	}
	detail := fmt.Sprintf("enabled=%t", plugin.Enabled)
	if stored, err := h.svc.Store.GetWASMPlugin(r.Context(), plugin.ID); err == nil {
		detail += " module_sha256=" + stored.ModuleSHA256
	}
	h.audit(r, domain.AuditEvent{Action: action, TargetID: plugin.ID, Detail: detail})
	return nil
}
