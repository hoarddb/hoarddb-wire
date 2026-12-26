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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// refusalRow is one row of a refusalTexts table, read from source so the
// comparison does not need the server's package (the driver must not import
// it: clients/ is Apache-2.0 and the server is BSL 1.1).
type refusalRow struct {
	code string
	cond string
	kind string
	text string
	line int
}

// refusalRowsAwaitingTheServerTree are the conditions this module copies from a server branch
// that is not in this tree yet, as "Code.Condition". A row leaves this list when the server's
// table gains it: the test fails for a listed row the server serves, and from then on the row is
// held to the server's text like every other. It is empty while both sides are in step.
var refusalRowsAwaitingTheServerTree = map[string]bool{}

// refusalRowKey names a row the way a reader looks it up: code and condition.
func refusalRowKey(row refusalRow) string { return row.code + "." + row.cond }

// TestRefusalTextsMatchTheServersTable holds clients/wire's copy of the
// server's refusal texts to hoardDB/cluster/text.go: every condition and text
// there must appear here byte for byte, and the driver must add no condition
// the server does not serve, so a server text change cannot leave a driver
// telling a developer to set a key the server no longer has.
func TestRefusalTextsMatchTheServersTable(t *testing.T) {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("working directory: %v", err)
	}
	root := dir
	for {
		if _, statErr := os.Stat(filepath.Join(root, "hoardDB", "go.mod")); statErr == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Skipf("skipped: no hoardDB/go.mod above %s, so this module is being tested outside the hoardDB repository and the server table it copies is not here", dir)
		}
		root = parent
	}
	serverPath := filepath.Join(root, "hoardDB", "cluster", "text.go")
	driverPath := filepath.Join(dir, "text.go")
	server := parseRefusalTexts(t, serverPath)
	driver := parseRefusalTexts(t, driverPath)

	inDriver := make(map[string]refusalRow, len(driver))
	for _, row := range driver {
		inDriver[refusalRowKey(row)] = row
	}
	inServerRows := make(map[string]refusalRow, len(server))
	for _, row := range server {
		inServerRows[refusalRowKey(row)] = row
	}

	keys := make([]string, 0, len(server))
	for _, row := range server {
		keys = append(keys, refusalRowKey(row))
	}
	sort.Strings(keys)
	for _, key := range keys {
		got := inServerRows[key]
		want, ok := inDriver[key]
		if !ok {
			t.Errorf("%s has no condition %s %s, which %s:%d serves: %s",
				driverPath, got.code, got.cond, serverPath, got.line, refusalExcerpt(got.text))
			continue
		}
		if want.text != got.text || want.kind != got.kind {
			t.Errorf("%s.%s drifts from %s:%d\n server (%s): %s\n driver (%s): %s",
				got.code, got.cond, serverPath, got.line, got.kind, got.text,
				want.kind, want.text)
		}
	}
	for _, row := range driver {
		key := refusalRowKey(row)
		if refusalRowsAwaitingTheServerTree[key] {
			if _, served := inServerRows[key]; served {
				t.Errorf("%s serves %s now: take it out of refusalRowsAwaitingTheServerTree", serverPath, key)
			}
			continue
		}
		if _, ok := inServerRows[key]; !ok {
			t.Errorf("%s:%d serves %s %s, which %s has no row for; the driver must not invent a condition",
				driverPath, row.line, row.code, row.cond, serverPath)
		}
	}
}

// refusalExcerpt shortens a text for a report to its opening words.
func refusalExcerpt(text string) string {
	const limit = 160
	if len(text) <= limit {
		return text
	}
	cut := text[:limit]
	if i := strings.LastIndexByte(cut, ' '); i > 0 {
		cut = cut[:i]
	}
	return cut + "…"
}

// parseRefusalTexts reads the refusalTexts table out of a Go source file. It
// reads the syntax tree rather than the package: the server's table belongs
// to a BSL package this Apache-2.0 module must not import.
func parseRefusalTexts(t *testing.T, path string) []refusalRow {
	t.Helper()
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	var table *ast.CompositeLit
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range value.Names {
				if name.Name == "refusalTexts" {
					table, _ = value.Values[i].(*ast.CompositeLit)
				}
			}
		}
	}
	if table == nil {
		t.Fatalf("%s declares no refusalTexts table", path)
	}
	var rows []refusalRow
	for _, codeEntry := range table.Elts {
		codePair, ok := codeEntry.(*ast.KeyValueExpr)
		if !ok {
			t.Fatalf("%s: a code entry is not a key/value pair", path)
		}
		code, ok := codePair.Key.(*ast.Ident)
		if !ok {
			t.Fatalf("%s: a code key is not an identifier", path)
		}
		conditions, ok := codePair.Value.(*ast.CompositeLit)
		if !ok {
			t.Fatalf("%s: %s's entries are not a composite literal", path, code.Name)
		}
		for _, condEntry := range conditions.Elts {
			condPair, ok := condEntry.(*ast.KeyValueExpr)
			if !ok {
				t.Fatalf("%s: a condition entry is not a key/value pair", path)
			}
			cond, ok := condPair.Key.(*ast.Ident)
			if !ok {
				t.Fatalf("%s: a condition key is not an identifier", path)
			}
			entry, ok := condPair.Value.(*ast.CompositeLit)
			if !ok || len(entry.Elts) != 2 {
				t.Fatalf("%s: %s.%s is not a two-field conditionText", path, code.Name, cond.Name)
			}
			kind, ok := entry.Elts[0].(*ast.Ident)
			if !ok {
				t.Fatalf("%s: %s.%s's kind is not an identifier", path, code.Name, cond.Name)
			}
			literal, ok := entry.Elts[1].(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				t.Fatalf("%s: %s.%s's text is not a string literal", path, code.Name, cond.Name)
			}
			text, err := strconv.Unquote(literal.Value)
			if err != nil {
				t.Fatalf("%s: unquoting %s.%s: %v", path, code.Name, cond.Name, err)
			}
			rows = append(rows, refusalRow{
				code: code.Name,
				cond: cond.Name,
				kind: kind.Name,
				text: text,
				line: files.Position(cond.Pos()).Line,
			})
		}
	}
	if len(rows) == 0 {
		t.Fatalf("%s's refusalTexts table has no rows; the test read nothing", path)
	}
	return rows
}
