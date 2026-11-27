package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/gnurub/bucketmux/internal/domain"
)

const (
	providerHealthPath = "/admin/api/provider-health"
	providerQuotasPath = "/admin/api/provider-quotas"
)

func (c *adminCLI) health(ctx context.Context, args []string) error {
	flags := newAdminFlags("health")
	table := flags.Bool("table", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	return list(ctx, c, adminRequest{method: http.MethodGet, path: providerHealthPath}, *table,
		[]string{"PROVIDER", "STATUS", "LATENCY_MS", "MESSAGE"},
		func(items []domain.ProviderHealth) [][]string {
			rows := make([][]string, 0, len(items))
			for _, h := range items {
				rows = append(rows, []string{h.ProviderAccountID, h.Status, strconv.FormatInt(h.LatencyMillis, 10), h.Message})
			}
			return rows
		})
}

func (c *adminCLI) quotas(ctx context.Context, args []string) error {
	flags := newAdminFlags("quotas")
	table := flags.Bool("table", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	return list(ctx, c, adminRequest{method: http.MethodGet, path: providerQuotasPath}, *table,
		[]string{"PROVIDER", "CAPACITY_BYTES", "USED_BYTES", "AVAILABLE_BYTES", "SOURCE", "RELIABLE"},
		func(items []domain.ProviderQuota) [][]string {
			rows := make([][]string, 0, len(items))
			for _, q := range items {
				rows = append(rows, []string{q.ProviderAccountID, strconv.FormatInt(q.CapacityBytes, 10), strconv.FormatInt(q.UsedBytes, 10), strconv.FormatInt(q.AvailableBytes, 10), q.Source, strconv.FormatBool(q.Reliable)})
			}
			return rows
		})
}

func (c *adminCLI) status(ctx context.Context, args []string) error {
	if err := endOfCommand(args); err != nil {
		return err
	}
	var health, quotas json.RawMessage
	if err := c.get(ctx, providerHealthPath, &health); err != nil {
		return err
	}
	if err := c.get(ctx, providerQuotasPath, &quotas); err != nil {
		return err
	}
	return c.printJSON(map[string]json.RawMessage{"provider_health": health, "provider_quotas": quotas})
}
