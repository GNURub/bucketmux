package domain

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func shards(ids ...string) []PlacementShard {
	out := make([]PlacementShard, len(ids))
	for i, id := range ids {
		out[i] = PlacementShard{Provider: id, Weight: 1}
	}
	return out
}

func ring() *BucketPlacement {
	return &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("r2-a", "s3-a"), Replicas: []PlacementReplicaRule{{To: []string{"r2-b", "s3-b"}}}}
}

func paired() *BucketPlacement {
	return &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("r2-a", "s3-a"), Replicas: []PlacementReplicaRule{{From: []string{"r2-a"}, To: []string{"r2-b"}}, {From: []string{"s3-a"}, To: []string{"s3-b"}}}}
}

func TestPlacementJSONDefaultsWeightAndRefusesUnknownFields(t *testing.T) {
	var decoded BucketPlacement
	if err := json.Unmarshal([]byte(`{"shards":[{"provider":"a"},{"provider":"b","weight":7}]}`), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Shards) != 2 || decoded.Shards[0].Weight != 1 || decoded.Shards[1].Weight != 7 {
		t.Fatalf("shards=%+v", decoded.Shards)
	}
	if err := json.Unmarshal([]byte(`{"shards":[{"provider":"a","weight":0}]}`), &decoded); err != nil {
		t.Fatal(err)
	}
	if err := decoded.Normalized().Validate(); err == nil {
		t.Fatal("an explicit weight of 0 must not become 1")
	}
	for _, mistyped := range []string{
		`{"shards":[{"provider":"a"}],"replica":[{"to":["b"]}]}`,
		`{"shards":[{"provider":"a","wieght":3}]}`,
		`{"shards":[{"provider":"a"}],"replicas":[{"form":["a"],"to":["b"]}]}`,
		`{"shards":[{"provider":"a"}],"write_back":{}}`,
	} {
		if err := json.Unmarshal([]byte(mistyped), &decoded); err == nil {
			t.Fatalf("%s must be refused", mistyped)
		}
	}
	var bucket Bucket
	if err := json.Unmarshal([]byte(`{"name":"b","placement":null}`), &bucket); err != nil || bucket.Placement != nil {
		t.Fatalf("placement=%+v err=%v", bucket.Placement, err)
	}
}

func TestPlacementNormalizedAndEqual(t *testing.T) {
	got := (&BucketPlacement{Shards: []PlacementShard{{Provider: " a ", Weight: 2}}, Replicas: []PlacementReplicaRule{{From: []string{}, To: []string{" b "}}}}).Normalized()
	if got.Strategy != PlacementStrategyRendezvous || got.Shards[0].Provider != "a" || got.Replicas[0].From != nil || got.Replicas[0].To[0] != "b" {
		t.Fatalf("normalized=%+v", got)
	}
	var none *BucketPlacement
	if none.Normalized() != nil || !none.Equal(nil) || none.Equal(ring()) || ring().Equal(nil) {
		t.Fatal("nil placements compare wrongly")
	}
	if !ring().Equal(ring()) || ring().Equal(paired()) {
		t.Fatal("Equal is wrong")
	}
}

func TestPlacementTargets(t *testing.T) {
	overlapping := &BucketPlacement{Shards: shards("a", "b"), Replicas: []PlacementReplicaRule{{From: []string{"a"}, To: []string{"b", "c"}}, {From: []string{"a", "b"}, To: []string{"c", "d"}}}}
	for name, tt := range map[string]struct {
		placement *BucketPlacement
		primary   string
		want      []string
	}{
		"all shards":                 {ring(), "r2-a", []string{"r2-b", "s3-b"}},
		"paired first":               {paired(), "r2-a", []string{"r2-b"}},
		"paired second":              {paired(), "s3-a", []string{"s3-b"}},
		"union without duplicates":   {overlapping, "a", []string{"b", "c", "d"}},
		"never the primary, chained": {overlapping, "b", []string{"c", "d"}},
		"not a shard":                {ring(), "r2-b", nil},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tt.placement.ReplicaTargets(tt.primary); !slices.Equal(got, tt.want) {
				t.Fatalf("targets=%v, want %v", got, tt.want)
			}
		})
	}
	if got := paired().ReplicaProviders(); !slices.Equal(got, []string{"r2-b", "s3-b"}) {
		t.Fatalf("mirror=%v", got)
	}
	if got := (&BucketPlacement{Shards: shards("a")}).ReplicaProviders(); got == nil || len(got) != 0 {
		t.Fatalf("mirror=%#v, want an empty list", got)
	}
}

func TestPlacementValidate(t *testing.T) {
	rules := func(r ...PlacementReplicaRule) *BucketPlacement {
		return &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("a", "b"), Replicas: r}
	}
	rule := func(from, to string) PlacementReplicaRule {
		split := func(v string) []string {
			if v == "" {
				return nil
			}
			return strings.Split(v, ",")
		}
		return PlacementReplicaRule{From: split(from), To: split(to)}
	}
	weighted := func(weight int) *BucketPlacement {
		return &BucketPlacement{Strategy: PlacementStrategyPriority, Shards: []PlacementShard{{Provider: "a", Weight: weight}}}
	}
	for name, tt := range map[string]struct {
		placement *BucketPlacement
		want      string
	}{
		"ring of all shards":        {ring(), ""},
		"paired":                    {paired(), ""},
		"ring with explicit from":   {rules(rule("a", "b"), rule("b", "a")), ""},
		"no replicas":               {weighted(1000), ""},
		"unknown strategy":          {&BucketPlacement{Strategy: "random", Shards: shards("a")}, "strategy"},
		"no shards":                 {&BucketPlacement{Strategy: PlacementStrategyRendezvous}, "at least one shard"},
		"empty shard id":            {&BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("")}, "provider"},
		"duplicate shard":           {&BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("a", "a")}, "more than once"},
		"weight zero":               {weighted(0), "weight"},
		"weight too large":          {weighted(1001), "weight"},
		"from not a shard":          {rules(rule("c", "d")), "not a shard"},
		"empty to":                  {rules(rule("a", "")), "to"},
		"empty id in to":            {rules(PlacementReplicaRule{To: []string{""}}), "empty"},
		"duplicate to":              {rules(rule("a", "c,c")), "more than once"},
		"duplicate from":            {rules(rule("a,a", "c")), "more than once"},
		"to overlaps from":          {rules(rule("a", "a")), "both"},
		"all shards copy to shards": {rules(rule("", "b")), "from"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tt.placement.Validate()
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Fatalf("err=%v, want %q", err, tt.want)
			}
		})
	}
}

func account(id string, kind ProviderKind, endpoint, bucket string, settings ...string) ProviderAccount {
	values := map[string]string{}
	for i := 0; i+1 < len(settings); i += 2 {
		values[settings[i]] = settings[i+1]
	}
	return ProviderAccount{ID: id, Kind: kind, Endpoint: endpoint, Bucket: bucket, Settings: values}
}

func TestPlacementProvidersMustExistAndNotBeStaging(t *testing.T) {
	placement := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("a"), Replicas: []PlacementReplicaRule{{To: []string{"b"}}}}
	known := []ProviderAccount{account("a", ProviderKindLocal, "", "x"), account("b", ProviderKindLocal, "", "x", "role", " Staging ")}
	if got := strings.Join(CheckPlacementProviders(placement, known, "/data", true), "; "); !strings.Contains(got, `"b"`) || !strings.Contains(got, "staging") {
		t.Fatalf("staging target: %q", got)
	}
	staged := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("b")}
	if got := CheckPlacementProviders(staged, known, "/data", true); len(got) == 0 {
		t.Fatal("a staging shard must be refused")
	}
	if got := strings.Join(CheckPlacementProviders(placement, known[:1], "/data", true), "; "); !strings.Contains(got, "does not exist") {
		t.Fatalf("missing provider: %q", got)
	}
	// The configuration file does not list providers added through the API.
	if got := CheckPlacementProviders(placement, known[:1], "/data", false); len(got) != 0 {
		t.Fatalf("unknown providers must be skipped: %v", got)
	}
}

func TestPlacementRefusesCopiesOnTheSameStorage(t *testing.T) {
	const r2 = "https://abc.r2.cloudflarestorage.com"
	vercel := func(id, token string, settings ...string) ProviderAccount {
		a := account(id, ProviderKindVercelBlob, "", id, settings...)
		a.SecretKey = token
		return a
	}
	azure := func(id, name, endpoint, container string) ProviderAccount {
		a := account(id, ProviderKindAzureBlob, endpoint, container)
		a.AccessKey = name
		return a
	}
	region := func(a ProviderAccount, value string) ProviderAccount { a.Region = value; return a }
	for name, tt := range map[string]struct {
		a, b ProviderAccount
		same bool
	}{
		"s3 same endpoint and bucket":    {account("a", ProviderKindS3Compat, r2, "media"), account("b", ProviderKindS3Compat, "HTTPS://ABC.R2.CLOUDFLARESTORAGE.COM.:443/", "media"), true},
		"s3 region only differs":         {region(account("a", ProviderKindS3Compat, r2, "media"), "auto"), region(account("b", ProviderKindS3Compat, r2, "media"), "us-east-1"), true},
		"s3 aws regional host":           {account("a", ProviderKindS3Compat, "https://s3.amazonaws.com", "media"), account("b", ProviderKindS3Compat, "https://s3.eu-west-1.amazonaws.com", "media"), true},
		"s3 other bucket":                {account("a", ProviderKindS3Compat, r2, "media"), account("b", ProviderKindS3Compat, r2, "media-2"), false},
		"s3 other account host":          {account("a", ProviderKindS3Compat, r2, "media"), account("b", ProviderKindS3Compat, "https://def.r2.cloudflarestorage.com", "media"), false},
		"s3 other port":                  {account("a", ProviderKindS3Compat, "http://minio:9000", "media"), account("b", ProviderKindS3Compat, "http://minio:9001", "media"), false},
		"s3 other endpoint path":         {account("a", ProviderKindS3Compat, "https://proxy.test/one", "media"), account("b", ProviderKindS3Compat, "https://proxy.test/two", "media"), false},
		"s3 without endpoint":            {account("a", ProviderKindS3Compat, "", "media"), account("b", ProviderKindS3Compat, "", "media"), false},
		"kinds differ":                   {account("a", ProviderKindS3Compat, r2, "media"), account("b", ProviderKindAzureBlob, r2, "media"), false},
		"local same path":                {account("a", ProviderKindLocal, "", "x", "path", "/data/objects/shared"), account("b", ProviderKindLocal, "", "y", "root_path", "objects/shared/"), true},
		"local path is a default root":   {account("a", ProviderKindLocal, "", "x"), account("b", ProviderKindLocal, "", "x", "path", "objects/a"), true},
		"local default roots":            {account("a", ProviderKindLocal, "", "x"), account("b", ProviderKindLocal, "", "x"), false},
		"azure same account, container":  {azure("a", "acct", "", "c"), azure("b", "acct", "https://acct.blob.core.windows.net/", "c"), true},
		"azure other container":          {azure("a", "acct", "", "c"), azure("b", "acct", "", "d"), false},
		"azure other account":            {azure("a", "acct", "", "c"), azure("b", "other", "", "c"), false},
		"cloudinary same cloud":          {account("a", ProviderKindCloudinary, "", "demo"), account("b", ProviderKindCloudinary, "", "ignored", "cloud_name", "demo"), true},
		"cloudinary other cloud":         {account("a", ProviderKindCloudinary, "", "demo"), account("b", ProviderKindCloudinary, "", "other"), false},
		"vercel same store in the token": {vercel("a", "vercel_blob_rw_Store1_x"), vercel("b", "unused", "store_id", "store1"), true},
		"vercel other store":             {vercel("a", "vercel_blob_rw_Store1_x"), vercel("b", "vercel_blob_rw_Store2_x"), false},
		"vercel unknown stores":          {vercel("a", ""), vercel("b", ""), false},
	} {
		t.Run(name, func(t *testing.T) {
			accounts := []ProviderAccount{tt.a, tt.b}
			// As two targets of one shard, and as a shard and its target.
			for _, placement := range []*BucketPlacement{
				{Strategy: PlacementStrategyRendezvous, Shards: shards("p"), Replicas: []PlacementReplicaRule{{To: []string{"a", "b"}}}},
				{Strategy: PlacementStrategyRendezvous, Shards: shards("a"), Replicas: []PlacementReplicaRule{{To: []string{"b"}}}},
			} {
				problems := CheckPlacementProviders(placement, append(accounts, account("p", ProviderKindLocal, "", "p")), "/data", true)
				if got := strings.Contains(strings.Join(problems, "; "), "same storage"); got != tt.same {
					t.Fatalf("problems=%v, want same storage %v", problems, tt.same)
				}
			}
		})
	}
	// Providers that never hold copies of the same object may share storage.
	placement := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("a", "b")}
	same := []ProviderAccount{account("a", ProviderKindS3Compat, r2, "m"), account("b", ProviderKindS3Compat, r2, "m")}
	if got := CheckPlacementProviders(placement, same, "/data", true); len(got) != 0 {
		t.Fatalf("problems=%v", got)
	}
}

func TestPlacementWarnsAboutSharedFailureDomains(t *testing.T) {
	const host = "https://s3.example.test"
	placement := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("a"), Replicas: []PlacementReplicaRule{{To: []string{"b"}}}}
	for name, tt := range map[string]struct {
		a, b  ProviderAccount
		warns bool
	}{
		"same host":               {account("a", ProviderKindS3Compat, host, "1"), account("b", ProviderKindS3Compat, host, "2"), true},
		"other hosts":             {account("a", ProviderKindS3Compat, "https://a.example.test", "1"), account("b", ProviderKindS3Compat, "https://b.example.test", "2"), false},
		"declared apart":          {account("a", ProviderKindS3Compat, host, "1", "failure_domain", "eu"), account("b", ProviderKindS3Compat, host, "2", "failure_domain", "us"), false},
		"declared together":       {account("a", ProviderKindS3Compat, "https://a.test", "1", "failure_domain", "eu"), account("b", ProviderKindS3Compat, "https://b.test", "2", "failure_domain", "EU"), true},
		"local disks of one host": {account("a", ProviderKindLocal, "", "1"), account("b", ProviderKindLocal, "", "2"), true},
		"unknown":                 {account("a", ProviderKindS3Compat, "", "1"), account("b", ProviderKindS3Compat, "", "2"), false},
	} {
		t.Run(name, func(t *testing.T) {
			warnings := PlacementWarnings(placement, []ProviderAccount{tt.a, tt.b}, "/data")
			if got := strings.Contains(strings.Join(warnings, "; "), "failure domain"); got != tt.warns {
				t.Fatalf("warnings=%v, want %v", warnings, tt.warns)
			}
		})
	}
	single := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("a")}
	if got := PlacementWarnings(single, []ProviderAccount{account("a", ProviderKindLocal, "", "1")}, "/data"); len(got) != 0 {
		t.Fatalf("a single copy has nothing to share: %v", got)
	}
}

func TestResolvePlacement(t *testing.T) {
	mirror := []string{"r2-b", "s3-b"}
	withPlacement := Bucket{Name: "b", Placement: ring(), ReplicationEnabled: true, ReplicationProviderIDs: mirror}
	diverged := Bucket{Name: "b", Placement: ring(), ReplicationProviderIDs: []string{"r2-b", "added-by-an-older-release"}}
	legacy := Bucket{Name: "b", ReplicationEnabled: true, ReplicationProviderIDs: []string{"old"}}
	pairedWithout := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("r2-a"), Replicas: []PlacementReplicaRule{{To: []string{"r2-b"}}}}
	for name, tt := range map[string]struct {
		current, next Bucket
		placement     *BucketPlacement
		targets       []string
		refused       bool
	}{
		"no placement stays legacy":      {current: legacy, next: Bucket{ReplicationProviderIDs: []string{"x"}}, targets: []string{"x"}},
		"new placement mirrors":          {current: Bucket{}, next: Bucket{Placement: ring()}, placement: ring(), targets: mirror},
		"empty targets contradict none":  {current: Bucket{}, next: Bucket{Placement: ring(), ReplicationProviderIDs: []string{}}, placement: ring(), targets: mirror},
		"mirrored targets are accepted":  {current: Bucket{}, next: Bucket{Placement: ring(), ReplicationProviderIDs: []string{"s3-b", "r2-b"}}, placement: ring(), targets: mirror},
		"both settings are refused":      {current: Bucket{}, next: Bucket{Placement: ring(), ReplicationProviderIDs: []string{"x"}}, refused: true},
		"legacy targets plus placement":  {current: legacy, next: Bucket{Placement: ring(), ReplicationProviderIDs: []string{"old"}}, refused: true},
		"omitted placement is kept":      {current: withPlacement, next: Bucket{}, placement: ring(), targets: mirror},
		"omitted, targets echoed":        {current: withPlacement, next: Bucket{ReplicationProviderIDs: mirror}, placement: ring(), targets: mirror},
		"legacy edit is refused":         {current: withPlacement, next: Bucket{ReplicationProviderIDs: []string{"x"}}, refused: true},
		"legacy clear is refused":        {current: withPlacement, next: Bucket{ReplicationProviderIDs: []string{}}, refused: true},
		"legacy subset is refused":       {current: withPlacement, next: Bucket{ReplicationProviderIDs: mirror[:1]}, refused: true},
		"new placement, stale echo":      {current: withPlacement, next: Bucket{Placement: pairedWithout, ReplicationProviderIDs: mirror}, placement: pairedWithout, targets: []string{"r2-b"}},
		"diverged targets are untouched": {current: diverged, next: Bucket{ReplicationProviderIDs: diverged.ReplicationProviderIDs}, placement: ring(), targets: diverged.ReplicationProviderIDs},
		"diverged, omitted":              {current: diverged, next: Bucket{}, placement: ring(), targets: diverged.ReplicationProviderIDs},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := ResolvePlacement(tt.current, tt.next)
			if tt.refused {
				if err == nil {
					t.Fatalf("accepted: %+v", got)
				}
				return
			}
			if err != nil || !got.Placement.Equal(tt.placement) && (got.Placement != nil || tt.placement != nil) || !slices.Equal(got.ReplicationProviderIDs, tt.targets) {
				t.Fatalf("placement=%+v targets=%v err=%v", got.Placement, got.ReplicationProviderIDs, err)
			}
			if got.Placement != nil && got.ReplicationEnabled != (len(tt.targets) > 0) {
				t.Fatalf("replication_enabled=%v", got.ReplicationEnabled)
			}
		})
	}
}

func TestPlacementLosses(t *testing.T) {
	with := func(p *BucketPlacement, targets ...string) Bucket {
		return Bucket{Placement: p, ReplicationProviderIDs: targets}
	}
	onlyFirst := &BucketPlacement{Strategy: PlacementStrategyRendezvous, Shards: shards("r2-a"), Replicas: []PlacementReplicaRule{{To: []string{"r2-b", "s3-b"}}}}
	reweighted := ring()
	reweighted.Strategy, reweighted.Shards[0].Weight = PlacementStrategyPriority, 9
	for name, tt := range map[string]struct {
		current, next Bucket
		wants         []string
	}{
		"removal":                     {with(ring()), with(nil), []string{"placement is removed", "r2-a", "s3-a"}},
		"shard removed":               {with(ring()), with(onlyFirst), []string{`shard "s3-a" is removed`}},
		"weaker per shard":            {with(ring(), "r2-b", "s3-b"), with(paired(), "r2-b", "s3-b"), []string{`primary is "r2-a" are no longer copied to s3-b`, `primary is "s3-a" are no longer copied to r2-b`}},
		"weaker than legacy targets":  {with(nil, "r2-b", "s3-b"), with(paired(), "r2-b", "s3-b"), []string{`primary is "r2-a" are no longer copied to s3-b`}},
		"legacy targets dropped":      {with(nil, "old"), with(ring(), "r2-b", "s3-b"), []string{"replication to old stops", "no longer copied to old"}},
		"stronger":                    {with(paired(), "r2-b", "s3-b"), with(ring(), "r2-b", "s3-b"), nil},
		"first placement":             {with(nil), with(ring(), "r2-b", "s3-b"), nil},
		"weights and strategy":        {with(ring()), with(reweighted), nil},
		"shard added":                 {with(onlyFirst), with(ring()), nil},
		"nothing without a placement": {with(nil, "a"), with(nil, "a"), nil},
	} {
		t.Run(name, func(t *testing.T) {
			got := strings.Join(ProtectionLosses(tt.current, tt.next), "; ")
			if len(tt.wants) == 0 && got != "" {
				t.Fatalf("losses=%q, want none", got)
			}
			for _, want := range tt.wants {
				if !strings.Contains(got, want) {
					t.Fatalf("losses=%q, want %q", got, want)
				}
			}
		})
	}
}
