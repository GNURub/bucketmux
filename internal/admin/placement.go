package admin

import (
	"encoding/json"
	"net/http"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

// bucketPlacement reads, replaces or removes the placement of a bucket. The
// response reports its copy sets and what is wrong with it now.
func (h *Handler) bucketPlacement(w http.ResponseWriter, r *http.Request, name string) {
	switch r.Method {
	case http.MethodGet:
	case http.MethodDelete:
		if !h.setBucketPlacement(w, r, name, nil, nil) {
			return
		}
	case http.MethodPut:
		// Raw values tell an absent field from an explicit null.
		var request struct {
			Placement                      json.RawMessage `json:"placement"`
			Expected                       json.RawMessage `json:"expected"`
			ExpectedReplicationProviderIDs *[]string       `json:"expected_replication_provider_ids"`
			DryRun                         bool            `json:"dry_run"`
		}
		if !decodeStrictJSON(w, r, &request) {
			return
		}
		if request.Placement == nil {
			writeProblem(w, http.StatusBadRequest, "invalid-placement", "placement is required; send null to remove it")
			return
		}
		var placement *domain.BucketPlacement
		if err := json.Unmarshal(request.Placement, &placement); err != nil {
			writeProblem(w, http.StatusBadRequest, "invalid-placement", err.Error())
			return
		}
		if request.DryRun {
			h.placementLosses(w, r, name, placement)
			return
		}
		expected := &app.PlacementExpectation{ReplicationProviderIDs: request.ExpectedReplicationProviderIDs}
		if request.Expected != nil {
			expected.CheckPlacement = true
			if err := json.Unmarshal(request.Expected, &expected.Placement); err != nil {
				writeProblem(w, http.StatusBadRequest, "invalid-placement", "expected: "+err.Error())
				return
			}
		}
		if !h.setBucketPlacement(w, r, name, placement, expected) {
			return
		}
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
		return
	}
	report, err := h.svc.BucketPlacementReport(r.Context(), name)
	if err != nil {
		writeProtectionError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// placementLosses reports what replacing the placement of a bucket with next,
// nil to remove it, would lose, and writes nothing.
func (h *Handler) placementLosses(w http.ResponseWriter, r *http.Request, name string, next *domain.BucketPlacement) {
	report, err := h.svc.BucketPlacementReport(r.Context(), name)
	if err != nil {
		writeProtectionError(w, err)
		return
	}
	before := domain.Bucket{Placement: report.Placement, ReplicationProviderIDs: report.ReplicationProviderIDs}
	// Removing a placement keeps the replication targets.
	after := domain.Bucket{Placement: next.Normalized(), ReplicationProviderIDs: report.ReplicationProviderIDs}
	if next != nil {
		if err := after.Placement.Validate(); err != nil {
			writeProblem(w, http.StatusBadRequest, "invalid-placement", err.Error())
			return
		}
		after.ReplicationProviderIDs = after.Placement.ReplicaProviders()
	}
	losses := domain.ProtectionLosses(before, after)
	if losses == nil {
		losses = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"losses": losses})
}

func (h *Handler) setBucketPlacement(w http.ResponseWriter, r *http.Request, name string, placement *domain.BucketPlacement, expected *app.PlacementExpectation) bool {
	if _, err := h.svc.SetBucketPlacement(r.Context(), name, placement, expected); err != nil {
		writeProtectionError(w, err)
		return false
	}
	detail := "removed"
	if placement != nil {
		encoded, _ := json.Marshal(placement.Normalized())
		detail = string(encoded)
	}
	h.audit(r, domain.AuditEvent{Action: domain.AuditActionBucketPlacementSet, Bucket: name, Detail: detail})
	return true
}
