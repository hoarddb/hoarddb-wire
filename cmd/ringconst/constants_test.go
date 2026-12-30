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

// The gate of slice X2 of the Python and Node.js ring drivers
// (ring-py-node-drivers-build.md, section 2): clients/testdata/driver-vectors/ring-constants.json
// carries every class, verb, operator code, trailer bit, aggregate kind, nearest metric,
// refusal code, limit, word and canonical document of clients/wire, so a driver in a
// language that cannot import the Go module reads the numbers from one file instead of
// transcribing them. Nothing here reads the generator: the tables below are this test's own
// transcription of the wire, which is what makes a changed byte fail by name.

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// wireSourceModule is the module path of the wire contract clients/wire holds.
const wireSourceModule = "github.com/hoarddb/hoarddb-wire"

// ringConstantsPath is clients/testdata/driver-vectors/ring-constants.json, found from this
// test's own directory (clients/wire/cmd/ringconst) so the working directory the go tool
// picks does not matter.
func ringConstantsPath(t *testing.T) string {
	t.Helper()
	dir, err := ringConstantsDir()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, ringConstantsFileName)
}

// ringConstantsDir is clients/testdata/driver-vectors, found from this test's own directory.
func ringConstantsDir() (string, error) {
	here, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("cannot find this test's directory: %w", err)
	}
	return filepath.Join(here, "..", "..", "testdata", "driver-vectors"), nil
}

// TestMain rewrites the committed constants file before any test reads it when
// HOARDDB_RING_CONSTANTS_UPDATE=1, so the one command that writes the file is also the one
// that reads it: a regeneration run exits 0, with every test holding the file it just wrote.
func TestMain(m *testing.M) {
	if os.Getenv(ringConstantsUpdateVar) == "1" {
		if err := rewriteCommittedRingConstants(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

// rewriteCommittedRingConstants writes the file the tests read and says where it went.
func rewriteCommittedRingConstants() error {
	sourceDir, err := wireSourceDirPath()
	if err != nil {
		return err
	}
	dir, err := ringConstantsDir()
	if err != nil {
		return err
	}
	written, err := writeRingConstants(sourceDir, dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "wrote %s\n", written)
	return nil
}

// wireSourceDir is the source of the wire module this tool sits in: clients/wire, two directories
// above this test's own. The tool reads the tree it is part of, so no go command and no replace line
// is involved.
func wireSourceDir(t *testing.T) string {
	t.Helper()
	dir, err := wireSourceDirPath()
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// wireSourceDirPath is wireSourceDir without a test to fail, for the write TestMain makes
// before any test runs.
func wireSourceDirPath() (string, error) {
	here, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("cannot find this test's directory: %w", err)
	}
	return filepath.Join(here, "..", ".."), nil
}

// The file as this test reads it. The shapes are the driver-facing contract, so they are
// restated here rather than taken from the generator: a member the generator renames is a
// member every driver's reader would miss.

type constantsNumber struct {
	Name  string `json:"name"`
	Value int64  `json:"value"`
}

type constantsCode struct {
	Value int64  `json:"value"`
	Name  string `json:"name"`
	Exit  int    `json:"exit"`
	Ring  bool   `json:"ring"`
}

type constantsMember struct {
	Name             string `json:"name"`
	Type             string `json:"type"`
	Optional         bool   `json:"optional"`
	WrittenWhenEmpty bool   `json:"written_when_empty"`
	Element          string `json:"element"`
	ElementDocument  string `json:"element_document"`
}

type constantsDocument struct {
	Name    string            `json:"name"`
	Members []constantsMember `json:"members"`
}

type constantsWord struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type constantsFile struct {
	Format          string            `json:"format"`
	License         string            `json:"license"`
	Source          string            `json:"source"`
	Opcodes         []constantsNumber `json:"opcodes"`
	WriteClasses    []constantsNumber `json:"write_classes"`
	ReadClasses     []constantsNumber `json:"read_classes"`
	Verbs           []constantsNumber `json:"verbs"`
	UpdateOperators []constantsNumber `json:"update_operators"`
	KeyTags         []constantsNumber `json:"key_tags"`
	Trailer         struct {
		GuardBit    int               `json:"guard_bit"`
		ReturnMask  int               `json:"return_mask"`
		ReturnShift int               `json:"return_shift"`
		ReturnModes []constantsNumber `json:"return_modes"`
	} `json:"trailer"`
	AggregateKinds []constantsNumber          `json:"aggregate_kinds"`
	Metrics        []constantsNumber          `json:"metrics"`
	Codes          []constantsCode            `json:"codes"`
	Limits         []constantsNumber          `json:"limits"`
	Words          map[string][]constantsWord `json:"words"`
	TypeWords      struct {
		Scalar   []string          `json:"scalar"`
		Store    []string          `json:"store"`
		Synonyms map[string]string `json:"synonyms"`
	} `json:"type_words"`
	ValueRules struct {
		SlotMin           int    `json:"slot_min"`
		SlotMax           int    `json:"slot_max"`
		PortMin           int    `json:"port_min"`
		PortMax           int    `json:"port_max"`
		BucketID          string `json:"bucket_id"`
		FieldNameMaxBytes int    `json:"field_name_max_bytes"`
		WitnessOnlyOnJoin bool   `json:"witness_only_on_join"`
	} `json:"value_rules"`
	Documents []constantsDocument `json:"documents"`
}

// loadRingConstants reads the committed file and refuses an empty one.
func loadRingConstants(t *testing.T) constantsFile {
	t.Helper()
	path := ringConstantsPath(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v. That file is slice X2's deliverable: it holds the numbers and the document tables of clients/wire, and every driver reads it instead of importing the Go module", path, err)
	}
	var file constantsFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("%s is not the constants document: %v", path, err)
	}
	return file
}

// checkNumberFamily holds one family of numbers to the wire: every constant this test names
// has exactly that value, and the family carries nothing this test does not name, so a
// constant added to clients/wire is added here too.
func checkNumberFamily(t *testing.T, family string, rows []constantsNumber, want map[string]int64) {
	t.Helper()
	got := make(map[string]int64, len(rows))
	for _, row := range rows {
		got[row.Name] = row.Value
	}
	for name, value := range want {
		have, ok := got[name]
		if !ok {
			t.Errorf("%s has no row for %s (%d): every number of clients/wire is in the file, or a driver writes a number it cannot check", family, name, value)
			continue
		}
		if have != value {
			t.Errorf("%s: %s is %d in the file and %d on the wire", family, name, have, value)
		}
	}
	for name, value := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("%s carries %s (%d) and this test's table of the wire does not name it: a changed number, or a new one, is a new row here too", family, name, value)
		}
	}
}

// TestRingConstantsMatchTheWireModule is slice X2's Red: every class, verb, operator,
// trailer bit, aggregate kind, metric, code, limit and document table of clients/wire is in
// the file.
func TestRingConstantsMatchTheWireModule(t *testing.T) {
	file := loadRingConstants(t)

	if file.Format != "hoarddb-ring-constants/1" {
		t.Errorf("format is %q, want hoarddb-ring-constants/1: a driver reads the format before it reads a number", file.Format)
	}
	if file.License != "Apache-2.0" {
		t.Errorf("license is %q, want Apache-2.0: the file ships beside v1.json under clients/", file.License)
	}
	if file.Source != wireSourceModule {
		t.Errorf("source is %q, want %q: a driver's reader says what the numbers came from", file.Source, wireSourceModule)
	}

	for _, family := range []struct {
		name string
		rows []constantsNumber
		want map[string]int64
	}{
		{"opcodes", file.Opcodes, map[string]int64{
			"OpRingList": 0xDA, "OpRingCount": 0xDB, "OpRingKeyed": 0xDC, "OpRingAdmin": 0xDD,
			"OpRingTopology": 0xDE, "OpRingReply": 0xDF, "OpRingBatch": 0xE0, "OpRingGetMany": 0xE1,
		}},
		{"write_classes", file.WriteClasses, map[string]int64{
			"OpInsert": 0x01, "OpUpdate": 0x02, "OpUpsert": 0x03, "OpDelete": 0x04, "OpStoreVerb": 0x05,
			"OpClaim": 0x06, "OpAck": 0x07, "OpRelease": 0x08, "OpExtend": 0x09,
		}},
		{"read_classes", file.ReadClasses, map[string]int64{
			"RingClassGet": 0x81, "RingClassPeek": 0x82, "RingClassStoreList": 0x83, "RingClassStoreCount": 0x84,
			"RingClassLeaseGet": 0x87, "RingClassStoreGet": 0x88, "RingClassGetFields": 0x89,
			"RingClassNearest": 0x8A, "RingClassAggregate": 0x8B,
		}},
		{"verbs", file.Verbs, map[string]int64{
			"VerbPush": 1, "VerbPop": 2, "VerbTake": 3, "VerbPut": 4, "VerbInc": 5, "VerbPushMany": 6, "VerbPutMany": 7,
		}},
		{"update_operators", file.UpdateOperators, map[string]int64{
			"UpdateSet": 0x01, "UpdateUnset": 0x02, "UpdateInc": 0x03, "UpdateMul": 0x04, "UpdatePush": 0x05,
			"UpdateAddToSet": 0x06, "UpdateMin": 0x07, "UpdateMax": 0x08, "UpdateRenameTo": 0x09,
		}},
		{"key_tags", file.KeyTags, map[string]int64{
			"TagNull": 0x10, "TagBool": 0x20, "TagNumber": 0x30, "TagDateTime": 0x40,
			"TagString": 0x50, "TagBinary": 0x60, "TagObjectID": 0x70,
		}},
		{"aggregate_kinds", file.AggregateKinds, map[string]int64{
			"AggregateReadDescribe": 0, "AggregateReadSum": 1, "AggregateReadSumBy": 2, "AggregateReadCountBy": 3,
			"AggregateReadBucketSum": 4, "AggregateReadBucketSumBy": 5, "AggregateReadBucketCountBy": 6,
		}},
		{"metrics", file.Metrics, map[string]int64{
			"RingMetricCosine": 0x01, "RingMetricDot": 0x02, "RingMetricL2": 0x03,
		}},
	} {
		t.Run(family.name, func(t *testing.T) {
			checkNumberFamily(t, family.name, family.rows, family.want)
		})
	}

	t.Run("trailer", func(t *testing.T) {
		// opcodec_guard.go: the byte that ends every update and delete form. Bit 0 says a
		// guard section follows, and bits 1 and 2 hold the return mode.
		if file.Trailer.GuardBit != 0x01 {
			t.Errorf("trailer.guard_bit is %#x, want 0x01", file.Trailer.GuardBit)
		}
		if file.Trailer.ReturnMask != 0x06 {
			t.Errorf("trailer.return_mask is %#x, want 0x06", file.Trailer.ReturnMask)
		}
		if file.Trailer.ReturnShift != 1 {
			t.Errorf("trailer.return_shift is %d, want 1: opcodec_guard.go writes op.Return << 1 and reads it back as (trailer & mask) >> 1, and exports no constant for the shift", file.Trailer.ReturnShift)
		}
		checkNumberFamily(t, "trailer.return_modes", file.Trailer.ReturnModes, map[string]int64{
			"ReturnNone": 0, "ReturnAfter": 1, "ReturnBefore": 2,
		})
		if guard, mask := file.Trailer.GuardBit, file.Trailer.ReturnMask; guard&mask != 0 {
			t.Errorf("trailer.guard_bit %#x and trailer.return_mask %#x overlap", guard, mask)
		}
		for _, mode := range file.Trailer.ReturnModes {
			if bits := int(mode.Value) << file.Trailer.ReturnShift; bits&^file.Trailer.ReturnMask != 0 {
				t.Errorf("trailer mode %s %d shifted by %d sets bits outside the mask %#x", mode.Name, mode.Value, file.Trailer.ReturnShift, file.Trailer.ReturnMask)
			}
		}
	})

	t.Run("codes", func(t *testing.T) {
		// code.go: the 7 legacy numbers and the 32 ring codes 0x12 to 0x31, with the exit
		// status the CLI uses (2 a mistake the caller can correct, 8 a condition that clears
		// by retrying, 0 node to node only).
		type codeRow struct {
			value int64
			name  string
			exit  int
		}
		want := []codeRow{
			{0x01, "NOT_FOUND", 2}, {0x03, "PERMISSION_DENIED", 2}, {0x04, "INVALID_ARGUMENT", 2},
			{0x06, "UNAVAILABLE", 8}, {0x0E, "RESULT_TOO_LARGE", 2}, {0x0F, "DUPLICATE_KEY", 2}, {0x10, "FIELD_TYPE", 2},
			{0x12, "DOCUMENT_EXISTS", 2}, {0x13, "NOT_OWNER", 8}, {0x14, "STALE_EPOCH", 8},
			{0x15, "OWNER_DOWN", 8}, {0x16, "NO_QUORUM", 8}, {0x17, "RF_UNSUPPORTED", 2},
			{0x18, "LEASE_LAPSED", 8}, {0x19, "EPOCH_FENCED", 0}, {0x1A, "SEQ_GAP", 0},
			{0x1B, "LOG_BELOW_HORIZON", 8}, {0x1C, "STATE_MOVED", 8}, {0x1D, "CONFLICT", 8},
			{0x1E, "CLUSTER_MISMATCH", 2}, {0x1F, "NOT_A_DATA_NODE", 2}, {0x20, "SCHEMA_NOT_CURRENT", 8},
			{0x21, "BUCKET_DROPPING", 8}, {0x22, "DECL_UNAVAILABLE", 8}, {0x23, "BUCKET_EXISTS", 2},
			{0x24, "RESERVED_NAME", 2}, {0x25, "BUCKET_ID_COLLISION", 8}, {0x26, "SEED_NOT_HELD", 2},
			{0x27, "REPLACE_TARGET_HAS_DATA", 8}, {0x28, "MINT_FAILED", 8}, {0x29, "CORRUPT_KEY", 2},
			{0x2A, "SEED_HELD", 8}, {0x2B, "USER_EXISTS", 2}, {0x2C, "STOPPING", 8},
			{0x2D, "SNAPSHOT_ENDED", 2}, {0x2E, "CLAIM_EXPIRED", 8}, {0x2F, "CLAIM_PENDING", 8},
			{0x30, "ENCRYPTION_KEY_LOST", 2}, {0x31, "VALUE_UNREADABLE", 2},
		}
		if len(file.Codes) != len(want) {
			t.Errorf("codes holds %d rows, want %d: a driver has one error class per code and the range is fixed", len(file.Codes), len(want))
		}
		got := make(map[int64]constantsCode, len(file.Codes))
		for _, code := range file.Codes {
			got[code.Value] = code
		}
		for _, row := range want {
			code, ok := got[row.value]
			if !ok {
				t.Errorf("codes has no row for %#02x %s", row.value, row.name)
				continue
			}
			if code.Name != row.name {
				t.Errorf("code %#02x is %s in the file and %s on the wire", row.value, code.Name, row.name)
			}
			if code.Exit != row.exit {
				t.Errorf("code %s exits %d in the file and %d on the wire", row.name, code.Exit, row.exit)
			}
			if want := row.value >= 0x12; code.Ring != want {
				t.Errorf("code %s has ring %v, want %v: 0x12 to 0x31 are this design's, 0x01 to 0x10 the product's", row.name, code.Ring, want)
			}
		}
		for value, code := range got {
			if value < 0x01 || value > 0x31 {
				t.Errorf("codes carries %#02x %s, outside the registered range 0x01 to 0x31", value, code.Name)
			}
		}
	})

	t.Run("type_words", func(t *testing.T) {
		// design section 2a: the canonical scalar words, the six store words and the
		// synonyms the wire refuses. A driver's writer reads them from the file; a word
		// the wire adds, drops or respells must fail here until the file catches up.
		scalars, stores, synonyms := wireTypeWordsOf(t, wireSourceDir(t))
		if got := strings.Join(file.TypeWords.Scalar, ","); got != strings.Join(scalars, ",") {
			t.Errorf("type_words.scalar is %q and clients/wire declares %q, in that order", got, strings.Join(scalars, ","))
		}
		if got := strings.Join(file.TypeWords.Store, ","); got != strings.Join(stores, ",") {
			t.Errorf("type_words.store is %q and clients/wire declares %q, in that order", got, strings.Join(stores, ","))
		}
		if !maps.Equal(file.TypeWords.Synonyms, synonyms) {
			t.Errorf("type_words.synonyms is %v and clients/wire refuses %v: a driver accepts the canonical word and refuses the synonym by name", file.TypeWords.Synonyms, synonyms)
		}
	})

	t.Run("value_rules", func(t *testing.T) {
		// design section 2a: the rules a driver implements by hand, named here so two
		// drivers refuse the same argument.
		rules := file.ValueRules
		if want := int64(rules.SlotMax) + 1; want != limitValuesOf(t, file)["Slots"] {
			t.Errorf("value_rules.slot_max is %d, which is not one below the limit Slots %d: a slot is 0 to Slots-1", rules.SlotMax, want)
		}
		if rules.SlotMin != 0 {
			t.Errorf("value_rules.slot_min is %d, want 0", rules.SlotMin)
		}
		if rules.PortMin != 1 || rules.PortMax != 65535 {
			t.Errorf("value_rules port range is %d to %d, want 1 to 65535 (a join's data_addr)", rules.PortMin, rules.PortMax)
		}
		if rules.FieldNameMaxBytes != 255 {
			t.Errorf("value_rules.field_name_max_bytes is %d, want 255: a declared name and type word sit behind one byte of length", rules.FieldNameMaxBytes)
		}
		if !strings.Contains(rules.BucketID, "16") || !strings.Contains(rules.BucketID, "hex") {
			t.Errorf("value_rules.bucket_id is %q, want the 16 hex digits a bucket_id member carries", rules.BucketID)
		}
		if !rules.WitnessOnlyOnJoin {
			t.Error("value_rules.witness_only_on_join is false, and only a join takes witness")
		}
	})

	t.Run("documents", func(t *testing.T) {
		// design section 2a: every canonical document of clients/wire is in the file, with
		// each member's name, order, BSON type, optional flag, empty-array rule and element
		// type. The wire's source names the documents, so a document added there fails until
		// the file carries it, and transcribedDocuments below is this test's own table of the
		// members, so a changed type or flag fails by document and member.
		declared := wireDocumentsOf(t, wireSourceDir(t))
		if len(file.Documents) != len(declared) {
			t.Errorf("documents holds %d tables and clients/wire declares %d documents: every struct with a bson tag is a command's document", len(file.Documents), len(declared))
		}
		carried := make(map[string]bool, len(file.Documents))
		for _, document := range file.Documents {
			carried[document.Name] = true
			if _, ok := declared[document.Name]; !ok {
				t.Errorf("documents carries %s, which is not a document of clients/wire", document.Name)
				continue
			}
			want, ok := transcribedDocuments[document.Name]
			if !ok {
				t.Errorf("documents carries %s and transcribedDocuments has no table for it: add clients/wire's members there, so a driver's reader is held to them", document.Name)
				continue
			}
			checkDocumentMembers(t, document, want)
		}
		for _, name := range slices.Sorted(maps.Keys(transcribedDocuments)) {
			want := transcribedDocuments[name]
			names := make([]string, len(want))
			for index, member := range want {
				names[index] = member.Name
			}
			declaredNames, ok := declared[name]
			if !ok {
				t.Errorf("transcribedDocuments names %s and clients/wire declares no such document", name)
				continue
			}
			if strings.Join(names, ",") != strings.Join(declaredNames, ",") {
				t.Errorf("%s is transcribed with members %v and clients/wire writes %v, in that order: a member the wire adds, drops or moves is a member there too", name, names, declaredNames)
			}
			if !carried[name] {
				t.Errorf("documents has no table for %s, a document of clients/wire", name)
			}
		}
	})

	t.Run("census", func(t *testing.T) {
		// Every exported constant of clients/wire is in the file: a constant that is not is
		// a number a driver cannot obtain, because no driver can import the Go module.
		numbers := map[string]int64{}
		for _, family := range [][]constantsNumber{file.Opcodes, file.WriteClasses, file.ReadClasses, file.Verbs,
			file.UpdateOperators, file.KeyTags, file.Trailer.ReturnModes, file.AggregateKinds, file.Metrics, file.Limits} {
			for _, row := range family {
				numbers[row.Name] = row.Value
			}
		}
		codes := make(map[string]int64, len(file.Codes))
		for _, code := range file.Codes {
			codes[codeWord(code.Name)] = code.Value
		}
		words := map[string]string{}
		for _, family := range file.Words {
			for _, row := range family {
				words[row.Name] = row.Value
			}
		}
		census := wireConstantCensus(t, wireSourceDir(t))
		for name, constant := range census {
			if constant.Kind == token.INT {
				if value, ok := numbers[name]; ok {
					if constant.Known && value != constant.Number {
						t.Errorf("%s is %d in the file and %d in clients/wire", name, value, constant.Number)
					}
					continue
				}
				if want, ok := codeOf(codes, name); ok {
					if constant.Known && want != constant.Number {
						t.Errorf("the constant %s is %d in clients/wire and the codes row it names is %d: a driver's error class carries the wire's number", name, constant.Number, want)
					}
					continue
				}
				t.Errorf("the file carries no row for the constant %s: %s", name, constant.describe())
				continue
			}
			if value, ok := words[name]; ok {
				if constant.Known && value != constant.Text {
					t.Errorf("%s is %q in the file and %q in clients/wire", name, value, constant.Text)
				}
				continue
			}
			t.Errorf("the file carries no word for the constant %s: %s", name, constant.describe())
		}
		for name := range numbers {
			if _, ok := census[name]; !ok {
				t.Errorf("the file carries the number %s and clients/wire declares no constant of that name", name)
			}
		}
	})
}

// codeOf returns the number the codes table carries for a Code* constant of the wire, and
// false for any other constant: only that family is a refusal code, so a constant that
// happens to share a code's number still needs a row of its own.
func codeOf(codes map[string]int64, name string) (int64, bool) {
	word, ok := strings.CutPrefix(name, "Code")
	if !ok || word == "" {
		return 0, false
	}
	value, ok := codes[codeWord(word)]
	return value, ok
}

// codeWord normalises a name for that lookup: the wire spells a code CodeNotFound and the
// file spells it NOT_FOUND, so case and underscores do not count.
func codeWord(name string) string {
	return strings.ToLower(strings.ReplaceAll(name, "_", ""))
}

// wireTypeWordsOf returns the declared scalar words, the six store words and the refused
// synonyms from the three unexported variables clients/wire keeps them in: the package does
// not export them and no driver may import it, so the test reads the module's source the way
// the generator does, and a word added to the wire fails until the file carries it.
func wireTypeWordsOf(t *testing.T, dir string) ([]string, []string, map[string]string) {
	t.Helper()
	var scalars, stores []string
	var synonyms map[string]string
	for _, file := range wireSourceFiles(t, dir) {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.VAR {
				continue
			}
			for _, spec := range gen.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for index, name := range valueSpec.Names {
					switch name.Name {
					case "adminScalarWords":
						scalars = wireStringListOf(t, valueSpec, index)
					case "adminStoreWords":
						stores = wireStringListOf(t, valueSpec, index)
					case "adminSynonyms":
						synonyms = wireStringMapOf(t, valueSpec, index)
					}
				}
			}
		}
	}
	if len(scalars) == 0 || len(stores) == 0 || len(synonyms) == 0 {
		t.Fatalf("read %d scalar words, %d store words and %d synonyms from %s: clients/wire declares adminScalarWords, adminStoreWords and adminSynonyms, which the file carries", len(scalars), len(stores), len(synonyms), dir)
	}
	return scalars, stores, synonyms
}

// wireTypeWordValueOf returns the value of one name of a var specification.
func wireTypeWordValueOf(spec *ast.ValueSpec, index int) ast.Expr {
	switch {
	case len(spec.Values) == len(spec.Names):
		return spec.Values[index]
	case len(spec.Values) == 1:
		return spec.Values[0]
	}
	return nil
}

// wireStringListOf reads a []string composite literal.
func wireStringListOf(t *testing.T, spec *ast.ValueSpec, index int) []string {
	t.Helper()
	literal, ok := wireTypeWordValueOf(spec, index).(*ast.CompositeLit)
	if !ok {
		t.Fatalf("%s is not a []string literal, and the ring constants carry its words", spec.Names[index].Name)
	}
	words := make([]string, 0, len(literal.Elts))
	for _, element := range literal.Elts {
		words = append(words, wireWordOf(t, element))
	}
	return words
}

// wireStringMapOf reads a map[string]string composite literal.
func wireStringMapOf(t *testing.T, spec *ast.ValueSpec, index int) map[string]string {
	t.Helper()
	literal, ok := wireTypeWordValueOf(spec, index).(*ast.CompositeLit)
	if !ok {
		t.Fatalf("%s is not a map[string]string literal, and the ring constants carry its synonyms", spec.Names[index].Name)
	}
	pairs := make(map[string]string, len(literal.Elts))
	for _, element := range literal.Elts {
		pair, ok := element.(*ast.KeyValueExpr)
		if !ok {
			t.Fatalf("%s holds an element that is not a key and a value", spec.Names[index].Name)
		}
		pairs[wireWordOf(t, pair.Key)] = wireWordOf(t, pair.Value)
	}
	return pairs
}

// wireWordOf unquotes one string literal of the wire's source.
func wireWordOf(t *testing.T, expr ast.Expr) string {
	t.Helper()
	literal, ok := expr.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		t.Fatal("a type word is not a string literal, and the ring constants carry the wire's words")
	}
	text, err := strconv.Unquote(literal.Value)
	if err != nil {
		t.Fatalf("unquoting %s: %v", literal.Value, err)
	}
	return text
}

// limitValuesOf returns the limit rows by name.
func limitValuesOf(t *testing.T, file constantsFile) map[string]int64 {
	t.Helper()
	limits := make(map[string]int64, len(file.Limits))
	for _, limit := range file.Limits {
		limits[limit.Name] = limit.Value
	}
	return limits
}

// checkDocumentMembers holds one document table in the file to this test's transcription of
// the wire, member by member and in the order the wire writes them.
func checkDocumentMembers(t *testing.T, document constantsDocument, want []wireMember) {
	t.Helper()
	if len(document.Members) != len(want) {
		t.Errorf("document %s has %d members and clients/wire writes %d: a member the wire adds or drops is a member in the file too", document.Name, len(document.Members), len(want))
	}
	for index, member := range want {
		if index >= len(document.Members) {
			t.Errorf("document %s has no member at position %d, where the wire writes %s (%s)", document.Name, index, member.Name, member.Type)
			continue
		}
		got := document.Members[index]
		if got.Name != member.Name {
			t.Errorf("document %s has %q at position %d and the wire writes %q there: a driver's writer follows the order", document.Name, got.Name, index, member.Name)
			continue
		}
		if got.Type != member.Type {
			t.Errorf("document %s.%s is type %q and the wire writes %q: a driver writes the BSON type the table names", document.Name, got.Name, got.Type, member.Type)
		}
		if got.Optional != member.Optional {
			t.Errorf("document %s.%s has optional %v and the wire says %v: an optional member is absent, not written false or empty", document.Name, got.Name, got.Optional, member.Optional)
		}
		if got.WrittenWhenEmpty != member.WrittenWhenEmpty {
			t.Errorf("document %s.%s has written_when_empty %v and the wire says %v: a required array the command may leave empty is written even when empty", document.Name, got.Name, got.WrittenWhenEmpty, member.WrittenWhenEmpty)
		}
		if got.Element != member.Element {
			t.Errorf("document %s.%s holds elements of %q and the wire writes %q", document.Name, got.Name, got.Element, member.Element)
		}
		if got.ElementDocument != member.ElementDocument {
			t.Errorf("document %s.%s holds %q entries and the wire writes %q", document.Name, got.Name, got.ElementDocument, member.ElementDocument)
		}
	}
}

// sourceConstant is one exported constant of the wire module's source. The value is carried
// when the declaration gives a literal; a constant built from other constants is carried as
// unknown, because this census asks whether the file has a row, and the row's value is the
// generator's to read from the package.
type sourceConstant struct {
	Kind   token.Token
	Known  bool
	Number int64
	Text   string
}

func (c sourceConstant) describe() string {
	if c.Kind == token.STRING {
		return "a word, " + strconv.Quote(c.Text)
	}
	if c.Known {
		return "a number, " + strconv.FormatInt(c.Number, 10)
	}
	return "a number the declaration computes"
}

// wireConstantCensus reads every exported constant of the wire module's source by name.
func wireConstantCensus(t *testing.T, dir string) map[string]sourceConstant {
	t.Helper()
	census := map[string]sourceConstant{}
	for _, file := range wireSourceFiles(t, dir) {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for index, name := range valueSpec.Names {
					if !name.IsExported() || censusSkips(name.Name) {
						continue
					}
					census[name.Name] = sourceConstantOf(valueSpec, index)
				}
			}
		}
	}
	if len(census) == 0 {
		t.Fatalf("read no constants from %s, so this census checked nothing", dir)
	}
	return census
}

// censusSkips names the families the drivers do not carry: text.go's refusal conditions and
// message kinds. A condition's text crosses the wire inside an error message, and a message
// kind is the server's own routing, so neither is a number or a word of the codec.
func censusSkips(name string) bool {
	return strings.HasPrefix(name, "Cond") || strings.HasPrefix(name, "Kind")
}

// sourceConstantOf reads the value of one name of a const specification.
func sourceConstantOf(spec *ast.ValueSpec, index int) sourceConstant {
	var value ast.Expr
	switch {
	case len(spec.Values) == len(spec.Names):
		value = spec.Values[index]
	case len(spec.Values) == 1:
		value = spec.Values[0]
	default:
		return sourceConstant{Kind: token.INT}
	}
	literal, ok := value.(*ast.BasicLit)
	if !ok {
		return sourceConstant{Kind: token.INT}
	}
	switch literal.Kind {
	case token.INT:
		number, err := strconv.ParseInt(literal.Value, 0, 64)
		if err != nil {
			return sourceConstant{Kind: token.INT}
		}
		return sourceConstant{Kind: token.INT, Known: true, Number: number}
	case token.STRING:
		text, err := strconv.Unquote(literal.Value)
		if err != nil {
			return sourceConstant{Kind: token.STRING}
		}
		return sourceConstant{Kind: token.STRING, Known: true, Text: text}
	}
	return sourceConstant{Kind: token.INT}
}

// wireMember is one member of a canonical document, as this test transcribes the wire: the
// bson name, the BSON type the bytes carry, whether the member is absent rather than written
// false or empty, whether a required array is written even when empty, and what an array holds.
type wireMember struct {
	Name             string
	Type             string
	Optional         bool
	WrittenWhenEmpty bool
	Element          string
	ElementDocument  string
}

// transcribedDocuments is this test's own table of every canonical document of clients/wire,
// written from design section 2a rather than read from the wire's Go types or from the
// generator: a driver's writer and reader follow it, so a wrong type word, a missing
// optional, a lost empty-array rule or a changed element type fails here by name.
var transcribedDocuments = map[string][]wireMember{
	"ElementArgDoc": {
		{"v", "binary", false, false, "", ""},
	},
	"ElementsArgDoc": {
		{"vs", "array", false, true, "binary", ""},
	},
	"HeapElementsArgDoc": {
		{"es", "array", false, true, "document", "HeapPushArgDoc"},
	},
	"KeyedElementsArgDoc": {
		{"kvs", "array", false, true, "document", "PutArgDoc"},
	},
	"HeapPushArgDoc": {
		{"p", "int64", false, false, "", ""},
		{"e", "string", false, false, "", ""},
		{"v", "binary", false, false, "", ""},
	},
	"IncArgDoc": {
		{"k", "string", false, false, "", ""},
		{"v", "binary", false, false, "", ""},
		{"r", "bool", true, false, "", ""},
	},
	"PopArgDoc": {
		{"n", "int32", false, false, "", ""},
	},
	"PutArgDoc": {
		{"k", "string", false, false, "", ""},
		{"v", "binary", false, false, "", ""},
	},
	"RingReplyDoc": {
		{"write_outcome", "string", true, false, "", ""},
		{"copies_confirmed", "int32", true, false, "", ""},
		{"served_by", "string", true, false, "", ""},
		{"position", "string", true, false, "", ""},
		{"id", "any", true, false, "", ""},
		{"found", "bool", true, false, "", ""},
		{"elements", "array", true, false, "binary", ""},
		{"keys", "array", true, false, "string", ""},
		{"priorities", "array", true, false, "int64", ""},
		{"scores", "array", true, false, "double", ""},
		{"scanned", "int32", true, false, "", ""},
		{"skipped", "int32", true, false, "", ""},
		{"entries", "binary", true, false, "", ""},
		{"lease", "binary", true, false, "", ""},
		{"count", "int64", true, false, "", ""},
		{"more", "bool", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
		{"deduped", "bool", true, false, "", ""},
		{"kinds", "array", true, false, "string", ""},
		{"reason", "string", true, false, "", ""},
		{"guard_field", "string", true, false, "", ""},
		{"document", "binary", true, false, "", ""},
		{"document_truncated", "bool", true, false, "", ""},
		{"epoch", "int64", true, false, "", ""},
		{"state_seq", "int64", true, false, "", ""},
		{"outcome", "string", true, false, "", ""},
		{"answers", "array", true, false, "document", "ringAnswer"},
		{"expanded", "array", true, false, "binary", ""},
		{"expand_filtered", "int32", true, false, "", ""},
		{"served_from", "string", true, false, "", ""},
		{"aggregate", "binary", true, false, "", ""},
		{"filtered_after_index", "array", true, false, "string", ""},
	},
	"TakeKeyArgDoc": {
		{"k", "string", false, false, "", ""},
	},
	"adminAggregateDoc": {
		{"store", "string", false, false, "", ""},
		{"kind", "string", false, false, "", ""},
		{"field", "string", true, false, "", ""},
		{"by", "string", true, false, "", ""},
	},
	"adminAlterDatabaseDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"rf", "int32", true, false, "", ""},
		{"durability", "string", true, false, "", ""},
	},
	"adminSyncDatabaseDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
	},
	"adminDropDatabaseDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"confirm", "string", false, false, "", ""},
	},
	"adminDropDatabaseReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database_id", "int64", false, false, "", ""},
		{"state", "string", false, false, "", ""},
		{"grants_kept", "int32", false, false, "", ""},
		{"logins_kept", "int32", false, false, "", ""},
	},
	"adminSyncDatabaseReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database_id", "int64", false, false, "", ""},
		{"synced_nodes", "int32", false, false, "", ""},
	},
	"adminAlterDatabaseReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database_id", "int64", false, false, "", ""},
		{"rf", "int32", false, false, "", ""},
		{"was_rf", "int32", false, false, "", ""},
		{"copies_ready", "int32", false, false, "", ""},
		{"copies_total", "int32", false, false, "", ""},
		{"durability", "string", true, false, "", ""},
		{"synced_nodes", "int32", true, false, "", ""},
	},
	"adminAlterDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"bucket", "string", false, false, "", ""},
		{"add", "array", false, true, "document", "adminFieldDoc"},
		{"drop", "array", false, true, "string", ""},
		{"indexes", "array", true, false, "document", "adminIndexDoc"},
		{"drop_indexes", "array", true, false, "string", ""},
		{"expire_field", "string", true, false, "", ""},
		{"drop_expire", "bool", true, false, "", ""},
		{"add_index", "array", true, false, "document", "adminFieldIndexDoc"},
	},
	"adminBucketReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"bucket_id", "string", false, false, "", ""},
		{"state", "string", false, false, "", ""},
		{"decl_version", "int64", false, false, "", ""},
		{"schema_version_seen", "int64", false, false, "", ""},
		{"fields", "array", false, true, "document", "adminReplyFieldDoc"},
		{"indexes", "array", true, false, "document", "adminReplyIndexDoc"},
		{"aggregates", "array", true, false, "document", "adminReplyAggregateDoc"},
		{"expire_field", "string", true, false, "", ""},
		{"expire_stores", "array", true, false, "document", "adminExpirePathDoc"},
		{"expire_pending", "int64", true, false, "", ""},
		{"expire_pending_more", "bool", true, false, "", ""},
		{"global_indexes", "array", true, false, "string", ""},
		{"ordered_built", "int32", true, false, "", ""},
	},
	"adminCatchUpDoc": {
		{"pairs_behind", "int64", false, false, "", ""},
		{"held", "int64", false, false, "", ""},
		{"seeding", "int64", false, false, "", ""},
		{"checked", "bool", false, false, "", ""},
	},
	"adminCreateBucketDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"fields", "array", false, true, "document", "adminFieldDoc"},
		{"indexes", "array", true, false, "document", "adminIndexDoc"},
		{"aggregates", "array", true, false, "document", "adminAggregateDoc"},
		{"expire_field", "string", true, false, "", ""},
		{"expire_paths", "array", true, false, "document", "adminExpirePathDoc"},
	},
	"adminCreateDatabaseDoc": {
		{"cmd", "string", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"rf", "int32", true, false, "", ""},
		{"storage", "string", true, false, "", ""},
		{"durability", "string", true, false, "", ""},
		{"encryption", "bool", true, false, "", ""},
	},
	"adminDatabaseReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database_id", "int64", false, false, "", ""},
		{"rf", "int32", false, false, "", ""},
		{"storage", "string", false, false, "", ""},
		{"durability", "string", true, false, "", ""},
		{"encryption", "bool", true, false, "", ""},
	},
	"adminDatabasesReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"databases", "array", false, true, "document", "adminListedDatabaseDoc"},
		{"more", "bool", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
	},
	"adminDescribeDatabaseReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"database_id", "int64", false, false, "", ""},
		{"rf", "int32", false, false, "", ""},
		{"storage", "string", false, false, "", ""},
		{"durability", "string", true, false, "", ""},
		{"encryption", "bool", true, false, "", ""},
		{"buckets", "array", false, true, "document", "adminListedDoc"},
		{"more", "bool", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
		{"memory_bytes", "int64", true, false, "", ""},
		{"memory_cap_bytes", "int64", true, false, "", ""},
		{"copies_ready", "int32", true, false, "", ""},
		{"copies_total", "int32", true, false, "", ""},
	},
	"adminDescribeDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"bucket", "string", false, false, "", ""},
	},
	"adminDropDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"bucket", "string", false, false, "", ""},
		{"confirm", "string", false, false, "", ""},
		{"expect_bucket_id", "string", true, false, "", ""},
	},
	"adminDropReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"bucket_id", "string", false, false, "", ""},
		{"state", "string", false, false, "", ""},
	},
	"adminExpirePathDoc": {
		{"field", "string", false, false, "", ""},
		{"path", "string", false, false, "", ""},
	},
	"adminFieldDoc": {
		{"name", "string", false, false, "", ""},
		{"type", "string", false, false, "", ""},
		{"index", "string", true, false, "", ""},
		{"of", "string", true, false, "", ""},
	},
	"adminHostDoc": {
		{"cpus", "int32", false, false, "", ""},
		{"host_cpus", "int32", true, false, "", ""},
		{"load_1", "double", true, false, "", ""},
		{"load_5", "double", true, false, "", ""},
		{"load_15", "double", true, false, "", ""},
		{"mem_used", "int64", true, false, "", ""},
		{"mem_total", "int64", true, false, "", ""},
		{"mem_source", "string", true, false, "", ""},
		{"process_used", "int64", true, false, "", ""},
		{"process_limit", "int64", true, false, "", ""},
	},
	"adminListReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"buckets", "array", false, true, "document", "adminListedDoc"},
		{"more", "bool", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
	},
	"adminListedDatabaseDoc": {
		{"name", "string", false, false, "", ""},
		{"database_id", "int64", false, false, "", ""},
		{"rf", "int32", false, false, "", ""},
		{"encryption", "bool", true, false, "", ""},
	},
	"adminListedDoc": {
		{"name", "string", false, false, "", ""},
		{"bucket_id", "string", false, false, "", ""},
		{"state", "string", false, false, "", ""},
	},
	"adminMemberJoinDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"data_addr", "string", false, false, "", ""},
		{"witness", "bool", true, false, "", ""},
		{"key_id", "string", true, false, "", ""},
	},
	"adminMemberNodeDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
	},
	"adminFinalizeDoc": {
		{"cmd", "string", false, false, "", ""},
		{"to", "int32", false, false, "", ""},
	},
	"adminAlterClusterDoc": {
		{"cmd", "string", false, false, "", ""},
		{"set", "document", true, false, "", "adminClusterSetDoc"},
		{"reset", "array", true, false, "string", ""},
	},
	"adminClusterSetDoc": {
		{"stale_reads", "bool", true, false, "", ""},
		{"heartbeat_ms", "int64", true, false, "", ""},
		{"step_down_ms", "int64", true, false, "", ""},
		{"failover_ms", "int64", true, false, "", ""},
		{"dead_ms", "int64", true, false, "", ""},
		{"probe_interval_ms", "int64", true, false, "", ""},
		{"probe_timeout_ms", "int64", true, false, "", ""},
		{"probe_failures", "int32", true, false, "", ""},
	},
	"adminClusterSettingsReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"state_seq", "int64", false, false, "", ""},
		{"settings", "array", false, true, "document", "adminSettingValueRowDoc"},
	},
	"adminSettingValueRowDoc": {
		{"key", "string", false, false, "", ""},
		{"value", "any", false, false, "", ""},
		{"default", "any", false, false, "", ""},
		{"source", "string", false, false, "", ""},
	},
	"adminMembersReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"state_seq", "int64", false, false, "", ""},
		{"members", "array", false, true, "document", "adminMemberRowDoc"},
	},
	"adminMemberRowDoc": {
		{"id", "string", false, false, "", ""},
		{"state", "string", false, false, "", ""},
		{"down_ms", "int64", true, false, "", ""},
		{"down_ms_minimum", "bool", true, false, "", ""},
	},
	"adminMemberLeaveDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"cancel", "bool", true, false, "", ""},
	},
	"adminClusterReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"state_seq", "int64", false, false, "", ""},
		{"settings", "array", false, true, "document", "adminSettingsRowDoc"},
	},
	"adminDumpOpenDoc": {
		{"cmd", "string", false, false, "", ""},
		{"databases", "array", true, false, "string", ""},
	},
	"adminDumpSnapshotDoc": {
		{"cmd", "string", false, false, "", ""},
		{"snapshot", "binary", false, false, "", ""},
	},
	"adminDumpOpenReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"snapshot", "binary", false, false, "", ""},
		{"snapshot_epoch", "int64", false, false, "", ""},
		{"nodes", "int32", false, false, "", ""},
		{"expires_ms", "int64", false, false, "", ""},
		{"idle_ms", "int32", false, false, "", ""},
	},
	"adminDumpKeepaliveReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"nodes", "int32", false, false, "", ""},
		{"expires_ms", "int64", false, false, "", ""},
	},
	"adminDumpCloseReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"nodes", "int32", false, false, "", ""},
	},
	"adminSettingsRowDoc": {
		{"key", "string", false, false, "", ""},
		{"value", "any", false, false, "", ""},
		{"was", "any", false, false, "", ""},
		{"default", "any", false, false, "", ""},
		{"source", "string", false, false, "", ""},
	},
	"adminMemberRemoveDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"accept_loss", "bool", true, false, "", ""},
	},
	"adminUpgradeMemberDoc": {
		{"node_id", "string", false, false, "", ""},
		{"build", "string", false, false, "", ""},
		{"min", "int32", false, false, "", ""},
		{"max", "int32", false, false, "", ""},
		{"ready", "bool", false, false, "", ""},
		{"reason", "string", false, false, "", ""},
	},
	"adminUpgradeReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"cluster_version", "int32", false, false, "", ""},
		{"next_version", "int32", true, false, "", ""},
		{"common_version", "int32", true, false, "", ""},
		{"omitted", "int32", false, false, "", ""},
		{"ready", "int32", false, false, "", ""},
		{"total", "int32", false, false, "", ""},
		{"members", "array", false, true, "document", "adminUpgradeMemberDoc"},
	},
	"adminJoinTokenDoc": {
		{"cmd", "string", false, false, "", ""},
		{"witness", "bool", true, false, "", ""},
		{"ttl_seconds", "int64", true, false, "", ""},
		{"list", "bool", true, false, "", ""},
		{"revoke", "string", true, false, "", ""},
	},
	"adminMemberReplaceDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"data_addr", "string", true, false, "", ""},
		{"accept_loss", "bool", true, false, "", ""},
		{"key_id", "string", true, false, "", ""},
	},
	"adminMemberReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"epoch", "int64", false, false, "", ""},
		{"state_seq", "int64", false, false, "", ""},
		{"result", "string", false, false, "", ""},
	},
	"adminNodeReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"node_id", "string", false, false, "", ""},
		{"version", "string", false, false, "", ""},
		{"uptime_ms", "int64", false, false, "", ""},
		{"member_state", "string", false, false, "", ""},
		{"members", "int32", false, false, "", ""},
		{"voters", "int32", false, false, "", ""},
		{"epoch", "int64", false, false, "", ""},
		{"leader", "string", false, false, "", ""},
		{"default_rf", "int32", false, false, "", ""},
		{"serving", "string", false, false, "", ""},
		{"state_range", "string", true, false, "", ""},
		{"refused_peers", "array", true, false, "string", ""},
		{"key_id", "string", true, false, "", ""},
		{"cluster_identity", "string", true, false, "", ""},
		{"cluster_version", "int32", true, false, "", ""},
		{"password_key", "string", true, false, "", ""},
		{"catch_up", "document", true, false, "", "adminCatchUpDoc"},
		{"stale_reads", "bool", true, false, "", ""},
		{"waiting", "int64", true, false, "", ""},
		{"waiting_for", "string", true, false, "", ""},
		{"waiting_left_ms", "int64", true, false, "", ""},
		{"waiting_members", "array", true, false, "document", "adminWaitingMemberDoc"},
		{"host", "document", true, false, "", "adminHostDoc"},
	},
	"adminNodeRequestDoc": {
		{"cmd", "string", false, false, "", ""},
	},
	"adminWaitingMemberDoc": {
		{"member", "string", false, false, "", ""},
		{"pairs", "int64", false, false, "", ""},
		{"left_ms", "int64", false, false, "", ""},
	},
	"adminReplyAggregateDoc": {
		{"store", "string", false, false, "", ""},
		{"id", "int32", false, false, "", ""},
		{"kind", "string", false, false, "", ""},
		{"field", "string", true, false, "", ""},
		{"by", "string", true, false, "", ""},
		{"state", "string", false, false, "", ""},
	},
	"adminReplyFieldDoc": {
		{"id", "int32", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"type", "string", false, false, "", ""},
		{"index", "string", true, false, "", ""},
		{"index_state", "string", true, false, "", ""},
		{"index_built", "int32", true, false, "", ""},
		{"index_failure", "string", true, false, "", ""},
		{"of", "string", true, false, "", ""},
	},
	"adminIndexKindDoc": {
		{"bucket", "string", false, false, "", ""},
		{"fields", "array", false, true, "string", ""},
		{"desc", "array", true, false, "string", ""},
	},
	"adminCreateGlobalIndexDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"kinds", "array", false, true, "document", "adminIndexKindDoc"},
	},
	"adminGlobalIndexReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"state", "string", false, false, "", ""},
		{"kinds", "array", false, true, "document", "adminIndexKindDoc"},
	},
	"adminIndexDoc": {
		{"name", "string", false, false, "", ""},
		{"components", "array", false, true, "document", "adminIndexComponentDoc"},
	},
	"adminIndexComponentDoc": {
		{"field", "string", false, false, "", ""},
		{"desc", "bool", true, false, "", ""},
	},
	"adminFieldIndexDoc": {
		{"field", "string", false, false, "", ""},
		{"unique", "bool", true, false, "", ""},
	},
	"adminReplyIndexDoc": {
		{"id", "int32", false, false, "", ""},
		{"name", "string", false, false, "", ""},
		{"components", "array", false, true, "document", "adminIndexComponentDoc"},
		{"state", "string", false, false, "", ""},
	},
	"adminSeedRowDoc": {
		{"database", "string", false, false, "", ""},
		{"slot", "int32", false, false, "", ""},
		{"state", "string", false, false, "", ""},
		{"source", "string", false, false, "", ""},
		{"bytes_done", "int64", false, false, "", ""},
		{"bytes_known", "int64", false, false, "", ""},
		{"entries", "int64", false, false, "", ""},
		{"idle_ms", "int64", false, false, "", ""},
		{"refusal", "string", false, false, "", ""},
	},
	"adminSeedingActionDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"slot", "int32", false, false, "", ""},
		{"anyway", "bool", true, false, "", ""},
	},
	"adminSeedingActionReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"slot", "int32", false, false, "", ""},
	},
	"adminSeedingStatusDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", true, false, "", ""},
		{"slot", "int32", true, false, "", ""},
		{"limit", "int32", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
	},
	"adminSeedingStatusReplyDoc": {
		{"cmd", "string", false, false, "", ""},
		{"rows", "array", false, true, "document", "adminSeedRowDoc"},
		{"more", "bool", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
	},
	"adminShowDatabasesDoc": {
		{"cmd", "string", false, false, "", ""},
		{"limit", "int32", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
	},
	"adminShowDoc": {
		{"cmd", "string", false, false, "", ""},
		{"database", "string", false, false, "", ""},
		{"limit", "int32", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
	},
	"leaseLapsedDetailDoc": {
		{"node", "string", false, false, "", ""},
		{"lapsed_ms", "int64", false, false, "", ""},
	},
	"noQuorumDetailDoc": {
		{"voters", "int32", false, false, "", ""},
		{"answered", "int32", false, false, "", ""},
	},
	"notFoundDetailDoc": {
		{"expired", "bool", false, false, "", ""},
	},
	"notOwnerDetailDoc": {
		{"owner", "string", false, false, "", ""},
		{"owner_addr", "string", false, false, "", ""},
		{"epoch", "int64", false, false, "", ""},
		{"slot", "int32", false, false, "", ""},
	},
	"ownerDownDetailDoc": {
		{"owner", "string", false, false, "", ""},
		{"missing_slots", "int32", false, false, "", ""},
	},
	"rfUnsupportedDetailDoc": {
		{"rf", "int32", false, false, "", ""},
		{"voters", "int32", false, false, "", ""},
		{"data_members", "int32", false, false, "", ""},
	},
	"ringAnswer": {
		{"reply", "binary", true, false, "", ""},
		{"error", "binary", true, false, "", ""},
	},
	"ringCountDoc": {
		{"database", "string", false, false, "", ""},
		{"bucket", "string", false, false, "", ""},
		{"filter", "document", true, false, "", ""},
		{"by", "string", true, false, "", ""},
		{"range", "document", true, false, "", ""},
	},
	"ringErrorDoc": {
		{"code", "int32", false, false, "", ""},
		{"message", "string", false, false, "", ""},
		{"detail", "document", true, false, "", ""},
		{"write_outcome", "string", true, false, "", ""},
	},
	"ringExpandDoc": {
		{"field", "string", true, false, "", ""},
		{"database", "string", true, false, "", ""},
		{"bucket", "string", true, false, "", ""},
		{"fields", "array", true, false, "string", ""},
		{"where", "document", true, false, "", ""},
	},
	"ringListDoc": {
		{"database", "string", false, false, "", ""},
		{"bucket", "string", false, false, "", ""},
		{"filter", "document", true, false, "", ""},
		{"fields", "array", true, false, "string", ""},
		{"sort", "array", true, false, "document", ""},
		{"by", "string", true, false, "", ""},
		{"range", "document", true, false, "", ""},
		{"reverse", "bool", true, false, "", ""},
		{"limit", "int32", true, false, "", ""},
		{"cursor", "binary", true, false, "", ""},
		{"epoch", "int64", true, false, "", ""},
		{"local", "bool", true, false, "", ""},
		{"expand", "array", true, false, "document", "ringExpandDoc"},
		{"snapshot", "binary", true, false, "", ""},
	},
	"ringOptionsDoc": {
		{"local", "bool", true, false, "", ""},
		{"expand", "array", true, false, "document", "ringExpandDoc"},
		{"snapshot", "binary", true, false, "", ""},
	},
	"staleEpochDetailDoc": {
		{"epoch", "int64", false, false, "", ""},
		{"owner", "string", false, false, "", ""},
		{"owner_addr", "string", false, false, "", ""},
	},
}

// wireDocumentsOf returns every document of the wire module's source by type name, with its
// bson member names in declaration order: the order the canonical layout writes.
func wireDocumentsOf(t *testing.T, dir string) map[string][]string {
	t.Helper()
	documents := map[string][]string{}
	for _, file := range wireSourceFiles(t, dir) {
		ast.Inspect(file, func(node ast.Node) bool {
			spec, ok := node.(*ast.TypeSpec)
			if !ok {
				return true
			}
			structType, ok := spec.Type.(*ast.StructType)
			if !ok {
				return true
			}
			var names []string
			for _, field := range structType.Fields.List {
				if field.Tag == nil {
					continue
				}
				if member := bsonNameOf(field.Tag.Value); member != "" {
					names = append(names, member)
				}
			}
			if len(names) > 0 {
				documents[spec.Name.Name] = names
			}
			return true
		})
	}
	if len(documents) == 0 {
		t.Fatalf("read no documents from %s, so this census checked nothing", dir)
	}
	return documents
}

// bsonNameOf returns the bson member name of a struct tag, or "" when the tag names none.
func bsonNameOf(tag string) string {
	text, err := strconv.Unquote(tag)
	if err != nil {
		return ""
	}
	const marker = `bson:"`
	at := strings.Index(text, marker)
	if at < 0 {
		return ""
	}
	rest := text[at+len(marker):]
	end := strings.Index(rest, `"`)
	if end < 0 {
		return ""
	}
	name, _, _ := strings.Cut(rest[:end], ",")
	if name == "-" {
		return ""
	}
	return name
}

// wireSourceFiles parses the wire module's non-test sources.
func wireSourceFiles(t *testing.T, dir string) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the wire module's source in %s: %v", dir, err)
	}
	fset := token.NewFileSet()
	files := make([]*ast.File, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			t.Fatalf("parsing %s of the wire module: %v", name, err)
		}
		files = append(files, file)
	}
	return files
}

// TestRingConstantsAreAFreshGeneration holds the committed file to a generation from
// clients/wire at this commit, and holds the writer and the check to their contract: a file
// just written passes, and a drifted or a missing file is refused with the fix.
func TestRingConstantsAreAFreshGeneration(t *testing.T) {
	sourceDir := wireSourceDir(t)
	committed := ringConstantsPath(t)
	if err := checkRingConstants(sourceDir, committed); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	written, err := writeRingConstants(sourceDir, outDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkRingConstants(sourceDir, written); err != nil {
		t.Fatalf("a file just written does not check: %v", err)
	}
	if err := os.WriteFile(written, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkRingConstants(sourceDir, written); err == nil {
		t.Fatal("a drifted constants file passed the check")
	}
	if err := checkRingConstants(sourceDir, filepath.Join(outDir, "absent.json")); err == nil {
		t.Fatal("a missing constants file passed the check")
	}
}
