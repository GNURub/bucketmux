package store

import (
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestPersistentObjectAttributeDetection(t *testing.T) {
	cases := []domain.ObjectRecord{
		{Metadata: map[string]string{"key": "value"}},
		{Tags: map[string]string{"key": "value"}},
		{VersionID: "v1"},
		{RetentionMode: "GOVERNANCE"},
		{RetainUntil: time.Now().Add(time.Hour)},
		{LegalHold: true},
	}
	if hasPersistentAttributes(domain.ObjectRecord{}) {
		t.Fatal("empty object unexpectedly requires an attributes record")
	}
	for index, object := range cases {
		if !hasPersistentAttributes(object) {
			t.Fatalf("case %d was not detected: %+v", index, object)
		}
	}
}
