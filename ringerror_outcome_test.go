// Copyright 2026 Boeger IT Sh.p.k
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package ringwire

import (
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func errorPayload(t *testing.T, members ...bson.E) []byte {
	t.Helper()
	raw, err := bson.Marshal(bson.D(members))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestDecodeRingErrorReadsWriteOutcome: write_outcome is the last member, after detail, and the
// decoder keeps its word, on UNAVAILABLE and on any other registered code.
func TestDecodeRingErrorReadsWriteOutcome(t *testing.T) {
	for _, word := range []string{"not_applied", "applied", "unknown"} {
		t.Run("UNAVAILABLE "+word, func(t *testing.T) {
			raw := errorPayload(t, bson.E{Key: "code", Value: int32(CodeUnavailable)}, bson.E{Key: "message", Value: "the write was not ordered here"},
				bson.E{Key: "write_outcome", Value: word})
			refusal, err := DecodeRingError(raw)
			if err != nil {
				t.Fatalf("DecodeRingError refused a payload with write_outcome %q: %v", word, err)
			}
			if got := refusal.WriteOutcome; got != WriteOutcome(word) {
				t.Fatalf("WriteOutcome is %q, want %q", got, word)
			}
		})
	}
	t.Run("NOT_OWNER with a detail and the member after it", func(t *testing.T) {
		detail := errorPayload(t, bson.E{Key: "owner", Value: "node-b"}, bson.E{Key: "owner_addr", Value: "192.0.2.2:4433"},
			bson.E{Key: "epoch", Value: int64(4)}, bson.E{Key: "slot", Value: int32(5737)})
		raw := errorPayload(t, bson.E{Key: "code", Value: int32(CodeNotOwner)}, bson.E{Key: "message", Value: "slot 5737 belongs to node-b"},
			bson.E{Key: "detail", Value: bson.Raw(detail)}, bson.E{Key: "write_outcome", Value: "not_applied"})
		refusal, err := DecodeRingError(raw)
		if err != nil {
			t.Fatalf("DecodeRingError refused a NOT_OWNER with write_outcome after detail: %v", err)
		}
		if refusal.Detail == nil || refusal.Detail.Owner != "node-b" || refusal.WriteOutcome != WriteNotApplied {
			t.Fatalf("decoded %+v, want the detail and the word kept", refusal)
		}
	})
	t.Run("a payload re-encodes to the same bytes", func(t *testing.T) {
		raw := errorPayload(t, bson.E{Key: "code", Value: int32(CodeUnavailable)}, bson.E{Key: "message", Value: "applied, not synced"},
			bson.E{Key: "write_outcome", Value: "unknown"})
		refusal, err := DecodeRingError(raw)
		if err != nil {
			t.Fatal(err)
		}
		again, err := EncodeRingError(refusal)
		if err != nil {
			t.Fatalf("EncodeRingError: %v", err)
		}
		if !reflect.DeepEqual(again, raw) {
			t.Fatalf("re-encoded to %x, want %x", again, raw)
		}
	})
}

// TestAMalformedWriteOutcomeIsRefusedByName: a wrong type, an empty string, a word outside the
// three and a member that is not last are each refused, and the refusal names write_outcome.
func TestAMalformedWriteOutcomeIsRefusedByName(t *testing.T) {
	code := bson.E{Key: "code", Value: int32(CodeUnavailable)}
	message := bson.E{Key: "message", Value: "the write was not ordered here"}
	detail := errorPayload(t, bson.E{Key: "owner", Value: "node-b"}, bson.E{Key: "owner_addr", Value: "192.0.2.2:4433"},
		bson.E{Key: "epoch", Value: int64(4)}, bson.E{Key: "slot", Value: int32(5737)})
	cases := []struct {
		name string
		raw  []byte
	}{
		{"a word outside the three", errorPayload(t, code, message, bson.E{Key: "write_outcome", Value: "maybe"})},
		{"applied_degraded", errorPayload(t, code, message, bson.E{Key: "write_outcome", Value: "applied_degraded"})},
		{"empty", errorPayload(t, code, message, bson.E{Key: "write_outcome", Value: ""})},
		{"not a string", errorPayload(t, code, message, bson.E{Key: "write_outcome", Value: int32(1)})},
		{"before detail", errorPayload(t, bson.E{Key: "code", Value: int32(CodeNotOwner)}, message,
			bson.E{Key: "write_outcome", Value: "not_applied"}, bson.E{Key: "detail", Value: bson.Raw(detail)})},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := DecodeRingError(c.raw)
			if err == nil {
				t.Fatal("DecodeRingError accepted the payload")
			}
			if !strings.Contains(err.Error(), "write_outcome") {
				t.Fatalf("the refusal is %q, want it to name write_outcome", err)
			}
		})
	}
}

// TestAnOlderShapeStillDecodes: a frame without the member decodes as it always did, with no word.
func TestAnOlderShapeStillDecodes(t *testing.T) {
	raw := errorPayload(t, bson.E{Key: "code", Value: int32(CodeUnavailable)}, bson.E{Key: "message", Value: "the cluster cannot answer here and now"})
	refusal, err := DecodeRingError(raw)
	if err != nil {
		t.Fatalf("DecodeRingError refused a frame with no write_outcome: %v", err)
	}
	if refusal.Code != CodeUnavailable || refusal.Message != "the cluster cannot answer here and now" {
		t.Fatalf("decoded %+v", refusal)
	}
	if refusal.WriteOutcome != "" {
		t.Fatalf("WriteOutcome is %q, want empty: an absent member is never a word", refusal.WriteOutcome)
	}
}
