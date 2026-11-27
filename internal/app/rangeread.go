package app

import (
	"context"
	"io"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

// RangeSelector picks the bytes to read from an object, given its indexed
// record. It reports false to read the whole object. The range it returns must
// lie within the object.
type RangeSelector func(domain.ObjectRecord) (offset, length int64, ok bool)

// ObjectContent is the content of an object, or of a part of it.
type ObjectContent struct {
	Body   io.ReadCloser
	Object domain.ObjectRecord
	// Partial reports that Body starts at the selected offset and holds the
	// selected bytes only. Otherwise it holds the whole object, either because
	// no range was selected or because the provider cannot read ranges.
	Partial bool
}

// readBlob reads record from a provider, asking for the selected range when the
// adapter can read one. indexed is what the selector judges.
func readBlob(ctx context.Context, adapter provider.Adapter, account domain.ProviderAccount, record, indexed domain.ObjectRecord, selected RangeSelector) (ObjectContent, error) {
	if ranged, ok := adapter.(provider.RangeReader); ok && selected != nil {
		if offset, length, wanted := selected(indexed); wanted {
			body, served, err := ranged.GetRange(ctx, account, record, offset, length)
			return ObjectContent{Body: body, Object: served, Partial: err == nil}, err
		}
	}
	body, served, err := adapter.Get(ctx, account, record)
	return ObjectContent{Body: body, Object: served}, err
}
