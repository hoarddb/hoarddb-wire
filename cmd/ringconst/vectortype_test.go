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

package main

import (
	"os"
	"path/filepath"
	"testing"
)

// The committed vector-type.json is what this module generates, so a row a driver reads is a
// verdict of the wire codec at this commit. HOARDDB_VECTOR_TYPE_UPDATE=1 rewrites it first.
func TestVectorTypeRowsAreAFreshGeneration(t *testing.T) {
	dir, err := ringConstantsDir()
	if err != nil {
		t.Fatalf("finding clients/testdata/driver-vectors: %v", err)
	}
	if os.Getenv(vectorTypeUpdateVar) != "" {
		if _, err := writeVectorType(dir); err != nil {
			t.Fatalf("writing %s: %v", vectorTypeFileName, err)
		}
	}
	if err := checkVectorType(filepath.Join(dir, vectorTypeFileName)); err != nil {
		t.Fatal(err)
	}
}

// The rows cover both verdicts of a word and every reason a value is refused: a file that
// lost a kind would let a driver drop that check unseen.
func TestVectorTypeRowsCoverEveryVerdict(t *testing.T) {
	file, err := currentVectorType()
	if err != nil {
		t.Fatal(err)
	}
	words := map[string]int{}
	for _, row := range file.Words {
		switch {
		case row.Accepted && row.Dimensions == 0:
			words["bare"]++
		case row.Accepted:
			words["dimensioned"]++
		default:
			words[row.Refusal]++
		}
		if row.Refusal == vectorRefusalSpelling && row.Canonical == "" {
			t.Errorf("word row %q is a spelling refusal with no canonical word", row.Word)
		}
	}
	for _, kind := range []string{"bare", "dimensioned", vectorRefusalSpelling, vectorRefusalRange} {
		if words[kind] == 0 {
			t.Errorf("no word row of kind %s", kind)
		}
	}
	reasons := map[string]int{}
	for _, row := range file.Values {
		reasons[row.Reason]++
	}
	for _, reason := range []string{"", vectorReasonSubtype, vectorReasonEmpty, vectorReasonLength, vectorReasonDimension, vectorReasonNonFinite} {
		if reasons[reason] == 0 {
			t.Errorf("no value row with reason %q", reason)
		}
	}
	if file.MaxDimensions != 4096 || file.MinDimensions != 1 {
		t.Errorf("the file declares %d to %d dimensions; want 1 to 4096", file.MinDimensions, file.MaxDimensions)
	}
}
