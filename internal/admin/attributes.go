package admin

// Bucket notifications, object tags and the attributes of admin uploads. They
// go through the same app.Service paths and validation as the S3 API.

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

// notificationTarget is one notification with the events that share its hook and
// filters. An Id appears once per distinct combination of them.
type notificationTarget struct {
	ID     string   `json:"id"`
	HookID string   `json:"hook_id"`
	Events []string `json:"events"`
	Prefix string   `json:"prefix,omitempty"`
	Suffix string   `json:"suffix,omitempty"`
}

// settings identifies everything of an entry but its events.
func (t notificationTarget) settings() [4]string {
	return [4]string{t.ID, t.HookID, t.Prefix, t.Suffix}
}

func (h *Handler) bucketNotifications(w http.ResponseWriter, r *http.Request, bucket string) {
	switch r.Method {
	case http.MethodGet:
	case http.MethodPut:
		var request struct {
			// An omitted list must not remove every notification.
			Notifications *[]notificationTarget `json:"notifications"`
		}
		if !decodeStrictJSON(w, r, &request) {
			return
		}
		if request.Notifications == nil {
			writeProblem(w, http.StatusBadRequest, "invalid-notifications", "notifications is required; send an empty list to remove them")
			return
		}
		flat, err := flattenNotifications(*request.Notifications)
		if err != nil {
			writeProblem(w, http.StatusBadRequest, "invalid-notifications", err.Error())
			return
		}
		if !h.saveNotifications(w, r, bucket, flat) {
			return
		}
	case http.MethodDelete:
		if !h.saveNotifications(w, r, bucket, nil) {
			return
		}
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
		return
	}
	stored, err := h.svc.BucketNotifications(r.Context(), bucket)
	if err != nil {
		writeProtectionError(w, err)
		return
	}
	targets := []notificationTarget{}
	for _, notification := range stored {
		entry := notificationTarget{ID: notification.ID, HookID: notification.HookID, Prefix: notification.Prefix, Suffix: notification.Suffix}
		index := slices.IndexFunc(targets, func(target notificationTarget) bool { return target.settings() == entry.settings() })
		if index < 0 {
			targets = append(targets, entry)
			index = len(targets) - 1
		}
		targets[index].Events = append(targets[index].Events, notification.Event)
	}
	writeJSON(w, http.StatusOK, map[string]any{"bucket": bucket, "notifications": targets})
}

func flattenNotifications(targets []notificationTarget) ([]domain.BucketNotification, error) {
	var flat []domain.BucketNotification
	seen := map[[4]string]bool{}
	for _, target := range targets {
		if target.ID == "" || len(target.Events) == 0 {
			return nil, errors.New("every notification needs an id and at least one event")
		}
		// The service rejects one event with different settings.
		if seen[target.settings()] {
			return nil, fmt.Errorf("notification %q is declared twice", target.ID)
		}
		seen[target.settings()] = true
		for _, event := range target.Events {
			flat = append(flat, domain.BucketNotification{ID: target.ID, HookID: target.HookID, Event: event, Prefix: target.Prefix, Suffix: target.Suffix})
		}
	}
	return flat, nil
}

func (h *Handler) saveNotifications(w http.ResponseWriter, r *http.Request, bucket string, notifications []domain.BucketNotification) bool {
	if err := h.svc.SetBucketNotifications(r.Context(), bucket, notifications); err != nil {
		writeProtectionError(w, err)
		return false
	}
	described := make([]string, len(notifications))
	for i, notification := range notifications {
		described[i] = fmt.Sprintf("%s: %s to hook %s (prefix %q, suffix %q)", notification.ID, notification.Event, notification.HookID, notification.Prefix, notification.Suffix)
	}
	detail := "removed all"
	if len(described) > 0 {
		detail = strings.Join(described, "; ")
	}
	h.audit(r, domain.AuditEvent{Action: domain.AuditActionBucketNotificationsSet, Bucket: bucket, Detail: detail})
	return true
}

func (h *Handler) objectTags(w http.ResponseWriter, r *http.Request) {
	var request struct {
		objectReference
		// An omitted set must not remove every tag.
		Tags *map[string]string `json:"tags"`
	}
	switch r.Method {
	case http.MethodGet:
		reference, object, ok := h.protectedObject(w, r)
		if ok {
			writeTags(w, reference, object.VersionID, object.Tags)
		}
		return
	case http.MethodPut, http.MethodDelete:
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
		return
	}
	if !decodeStrictJSON(w, r, &request) {
		return
	}
	tags := map[string]string{}
	if r.Method == http.MethodPut {
		if request.Tags == nil {
			writeProblem(w, http.StatusBadRequest, "invalid-tags", "tags is required; use DELETE to remove them")
			return
		}
		tags = *request.Tags
	}
	if !request.valid() {
		writeProblem(w, http.StatusBadRequest, "missing-object", "bucket and key are required")
		return
	}
	if err := h.svc.UpdateObjectTags(r.Context(), request.Bucket, request.Key, request.VersionID, tags); err != nil {
		writeProtectionError(w, err)
		return
	}
	// Tag values may be sensitive, so only their number is recorded.
	h.auditObject(r, domain.AuditActionObjectTagsSet, request.objectReference, fmt.Sprintf("%d tags", len(tags)))
	writeTags(w, request.objectReference, request.VersionID, tags)
}

func writeTags(w http.ResponseWriter, reference objectReference, versionID string, tags map[string]string) {
	if tags == nil {
		tags = map[string]string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"bucket": reference.Bucket, "key": reference.Key, "version_id": versionID, "tags": tags})
}

// uploadAttributes reads the repeated "metadata" and "tag" fields of an upload
// form, each as name=value.
func uploadAttributes(form map[string][]string) (map[string]string, map[string]string, error) {
	pairs := func(field string, normalize func(string) string) (map[string]string, error) {
		var out map[string]string
		for _, raw := range form[field] {
			name, value, ok := strings.Cut(raw, "=")
			name = normalize(name)
			if _, repeated := out[name]; !ok || name == "" || repeated {
				return nil, fmt.Errorf("every %s field must be name=value with a unique name", field)
			}
			if out == nil {
				out = map[string]string{}
			}
			out[name] = value
		}
		return out, nil
	}
	// Metadata is served as x-amz-meta- headers, whose names are lower case.
	metadata, err := pairs("metadata", strings.ToLower)
	if err != nil {
		return nil, nil, err
	}
	for name, value := range metadata {
		if !validHeaderName(name) || strings.ContainsFunc(value, func(char rune) bool { return char != '\t' && (char < ' ' || char == 0x7f) }) {
			return nil, nil, errors.New("metadata names must be HTTP header tokens and values must not hold control characters")
		}
	}
	tags, err := pairs("tag", func(name string) string { return name })
	if err != nil {
		return nil, nil, err
	}
	if err := app.ValidateObjectTags(tags); err != nil {
		return nil, nil, err
	}
	return metadata, tags, nil
}

func validHeaderName(name string) bool {
	return !strings.ContainsFunc(name, func(char rune) bool {
		allowed := char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", char)
		return !allowed
	})
}
