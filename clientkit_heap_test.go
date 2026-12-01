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
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"testing"
)

// TestHeapPushArgFrozenBytes pins one arg byte for byte, independent of the encoder it wraps (the same bytes
// next's cluster/wire test pins). Decoded by hand: length 39; int64 "p" = 5; string "e" = "e1"; binary "v" = the
// 5 bytes of the empty document 05 00 00 00 00; terminator.
func TestHeapPushArgFrozenBytes(t *testing.T) {
	const want = "270000001270000500000000000000026500030000006531000576000500000000050000000000"
	got, err := HeapPushArg(5, "e1", []byte{5, 0, 0, 0, 0})
	if err != nil || hex.EncodeToString(got) != want {
		t.Fatalf("HeapPushArg(5, e1, empty doc) = %x, %v; frozen bytes are %s", got, err, want)
	}
	again, err := EncodeHeapPushArg(5, "e1", []byte{5, 0, 0, 0, 0})
	if err != nil || !bytes.Equal(again, got) {
		t.Fatalf("EncodeHeapPushArg and HeapPushArg differ: %x, %v", again, err)
	}
}

// TestHeapPushArgRefusals: [GUARD the lowest int64 priority, an empty or overlong or non-UTF-8 entry id and an
// empty element are each refused with a VerbArgRefusal that says nothing was written].
func TestHeapPushArgRefusals(t *testing.T) {
	element := []byte{5, 0, 0, 0, 0}
	cases := []struct {
		name     string
		priority int64
		entry    string
		element  []byte
		want     string
	}{
		{"the lowest priority", math.MinInt64, "e1", element, "must be between"},
		{"an empty entry id", 1, "", element, "must be 1 to"},
		{"an entry id of 1025 bytes", 1, strings.Repeat("e", 1025), element, "must be 1 to"},
		{"an entry id that is not UTF-8", 1, "\xff", element, "UTF-8"},
		{"an empty element", 1, "e1", nil, "at least 1 byte"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := HeapPushArg(c.priority, c.entry, c.element)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != CodeInvalidArgument ||
				!strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "Nothing was written") {
				t.Fatalf("got %v, want an INVALID_ARGUMENT naming %q and saying nothing was written", err, c.want)
			}
		})
	}
	for _, priority := range []int64{math.MinInt64 + 1, -7, 0, math.MaxInt64} {
		if _, err := HeapPushArg(priority, "e1", element); err != nil {
			t.Errorf("priority %d refused: %v", priority, err)
		}
	}
}
