package app

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

// credentialFailurePause is how long writes avoid a provider that refused one.
const credentialFailurePause = 5 * time.Minute

func (s *Service) ValidateProvider(ctx context.Context, account domain.ProviderAccount) (domain.ProviderValidation, error) {
	if strings.TrimSpace(account.ID) == "" || account.Kind == "" || strings.TrimSpace(account.Bucket) == "" {
		return domain.ProviderValidation{}, fmt.Errorf("provider id, kind and bucket are required")
	}
	if account.CapacityBytes < 0 {
		return domain.ProviderValidation{}, fmt.Errorf("provider capacity_bytes cannot be negative")
	}
	if err := validateProviderSettings(account.Kind, account.Settings); err != nil {
		return domain.ProviderValidation{}, err
	}
	decrypted, err := s.decryptAccount(account)
	if err != nil {
		return domain.ProviderValidation{}, err
	}
	adapter, ok := s.Providers.Get(decrypted.Kind)
	if !ok {
		return domain.ProviderValidation{}, fmt.Errorf("provider kind %s is not registered", decrypted.Kind)
	}
	capabilities := domain.ProviderCapabilities{}
	if reporter, ok := adapter.(provider.CapabilityReporter); ok {
		capabilities = reporter.Capabilities(decrypted)
	} else {
		_, capabilities.ListObjects = adapter.(provider.ObjectLister)
		_, capabilities.DiscoverBuckets = adapter.(provider.BucketDiscoverer)
		_, capabilities.RemoteQuota = adapter.(provider.QuotaReporter)
	}
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	health := adapter.Health(checkCtx, decrypted)
	return domain.ProviderValidation{ProviderAccountID: account.ID, Health: health, Capabilities: capabilities}, nil
}

func validateProviderSettings(kind domain.ProviderKind, settings map[string]string) error {
	if value := strings.TrimSpace(settings["multipart_part_size_bytes"]); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed < 5<<20 || parsed > 4000<<20 {
			return fmt.Errorf("provider setting multipart_part_size_bytes must be between 5 MiB and 4000 MiB")
		}
	}
	oneOf := func(key string, allowed ...string) error {
		value := strings.ToLower(strings.TrimSpace(settings[key]))
		if value == "" || slices.Contains(allowed, value) {
			return nil
		}
		return fmt.Errorf("provider setting %s must be %s", key, strings.Join(allowed, " or "))
	}
	var err error
	switch kind {
	case domain.ProviderKindVercelBlob:
		err = oneOf("access", "private", "public")
	case domain.ProviderKindCloudinary:
		err = oneOf("delivery_type", "upload", "authenticated")
	}
	if err != nil {
		return err
	}
	for _, key := range []string{"max_object_size_bytes", "min_free_bytes", "quota_margin_bytes", "monthly_upload_quota_bytes", "multipart_threshold_bytes", "request_timeout_seconds", "response_header_timeout_seconds", "stall_timeout_seconds"} {
		value := strings.TrimSpace(settings[key])
		if value == "" {
			continue
		}
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed < 0 {
			return fmt.Errorf("provider setting %s must be a non-negative integer", key)
		}
	}
	if value := strings.TrimSpace(settings["quota_alert_threshold_percent"]); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > 100 {
			return fmt.Errorf("provider setting quota_alert_threshold_percent must be between 1 and 100")
		}
	}
	if value := strings.TrimSpace(settings["cost_per_gb_month"]); value != "" {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || parsed < 0 {
			return fmt.Errorf("provider setting cost_per_gb_month must be a non-negative number")
		}
	}
	return nil
}

func (s *Service) recordProviderHealth(ctx context.Context, account domain.ProviderAccount, health domain.ProviderHealth) {
	degradedKey := "provider-degraded:" + account.ID
	credentialKey := "provider-credentials:" + account.ID
	if health.Status == domain.ProviderHealthHealthy {
		_ = s.Store.ClearProviderUnavailable(ctx, account.ID)
		_ = s.Store.ResolveAlert(ctx, degradedKey)
		_ = s.Store.ResolveAlert(ctx, credentialKey)
		s.wakeReplicas(ctx, account.ID)
		// A disabled account keeps its alerts.
		if account.Enabled {
			s.resolvePlacementTargetAlerts(ctx, account.ID)
		}
		return
	}
	status := "unavailable"
	alertType := domain.AlertTypeProviderDegraded
	alertKey := degradedKey
	if strings.Contains(strings.ToLower(health.Message), "credential") || strings.Contains(strings.ToLower(health.Message), "authentication") {
		status, alertType, alertKey = "credentials", domain.AlertTypeCredentialsInvalid, credentialKey
	}
	_ = s.Store.MarkProviderUnavailable(ctx, account.ID, status, health.Message, time.Time{})
	s.raiseAlert(ctx, domain.Alert{DedupeKey: alertKey, Type: alertType, Severity: domain.AlertSeverityCritical, ProviderAccountID: account.ID, Message: health.Message})
}

func (s *Service) recordProviderWriteFailure(ctx context.Context, account domain.ProviderAccount, cause error) {
	kind, retryAfter, ok := provider.Failure(cause)
	if !ok || kind == provider.FailurePermanent {
		return
	}
	status := string(kind)
	// An exhausted quota lasts until usage is reconciled. Every other failure
	// expires: a refusal may concern one object only, and a broken provider
	// simply fails over again on its next attempt.
	var until time.Time
	if kind != provider.FailureQuota {
		if retryAfter <= 0 {
			switch kind {
			case provider.FailureThrottled:
				retryAfter = time.Minute
			case provider.FailureCredentials:
				retryAfter = credentialFailurePause
			default:
				retryAfter = 30 * time.Second
			}
		}
		until = time.Now().UTC().Add(retryAfter)
	}
	_ = s.Store.MarkProviderUnavailable(ctx, account.ID, status, cause.Error(), until)
	alertType, severity := domain.AlertTypeProviderDegraded, domain.AlertSeverityWarning
	switch kind {
	case provider.FailureQuota:
		alertType, severity = domain.AlertTypeQuotaExhausted, domain.AlertSeverityCritical
	case provider.FailureCredentials:
		alertType, severity = domain.AlertTypeCredentialsInvalid, domain.AlertSeverityCritical
	}
	s.raiseAlert(ctx, domain.Alert{DedupeKey: "provider-write:" + account.ID + ":" + string(kind), Type: alertType, Severity: severity, ProviderAccountID: account.ID, Message: cause.Error()})
}
