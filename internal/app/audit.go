package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func (s *Service) RecordAuditEvent(ctx context.Context, event domain.AuditEvent) {
	if event.ID == "" {
		event.ID = newAuditID()
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now().UTC()
	}
	_ = s.Store.CreateAuditEvent(ctx, event)
}

type auditActorKey struct{}

// WithAuditActor records the identity that was authenticated for a request.
func WithAuditActor(ctx context.Context, actor string) context.Context {
	return context.WithValue(ctx, auditActorKey{}, actor)
}

// AuditActorFromRequest names who made a request: the authenticated identity
// when one was recorded.
func AuditActorFromRequest(r *http.Request) string {
	if actor, ok := r.Context().Value(auditActorKey{}).(string); ok && actor != "" {
		return actor
	}
	if user, _, ok := r.BasicAuth(); ok && user != "" {
		return user
	}
	return "admin"
}

func newAuditID() string {
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return fmt.Sprintf("audit-%d", time.Now().UnixNano())
	}
	return "audit-" + hex.EncodeToString(bytes[:])
}
