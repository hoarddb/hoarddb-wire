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
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

// committedVectorsPath is clients/testdata/driver-vectors/v1.json, found from this test's own directory.
const committedVectorsPath = "../../testdata/driver-vectors/v1.json"

// committedVectors reads the committed corpus.
func committedVectors(t *testing.T) []byte {
	t.Helper()
	committed, err := os.ReadFile(filepath.FromSlash(committedVectorsPath))
	if err != nil {
		t.Fatalf("reading the committed vectors %s: %v", committedVectorsPath, err)
	}
	return committed
}

// ringVectorBytes decodes one payload_hex of a named row.
func ringVectorBytes(t *testing.T, name, text string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(text)
	if err != nil {
		t.Fatalf("vector %q: %v", name, err)
	}
	return raw
}

// ringGroupVectors reads the committed file's ring group once.
func ringGroupVectors(t *testing.T) []vector {
	t.Helper()
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	var rows []vector
	for _, row := range file.Vectors {
		if row.Group == ringGroup {
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		t.Fatalf("the committed vectors hold no %q rows", ringGroup)
	}
	return rows
}
