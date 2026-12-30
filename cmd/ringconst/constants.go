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

// ring-constants.json is the numbers and the document tables of clients/wire as data
// (ring-py-node-drivers-design.md, section 2): a driver in Python or Node.js cannot import
// the Go module, so every class, verb, operator code, trailer bit, aggregate kind, metric,
// refusal code, limit and word it writes, and the member order of every canonical document,
// is read from this one file beside v1.json instead of transcribed from the handbook. The
// precedent is consume-constants.json.
//
// Every value is read from hoarddb-wire's exported constants, so a changed number changes
// the file; the numbers the package does not export (the two trailer constants) and the
// declared type words are read from the module's source. The test in
// ring_constants_test.go holds the file to its own transcription of the wire and censuses
// the module's exported constants, so a constant added there fails until the file carries
// it. The Go test is the file's only gate: `make vectors-check` reads v1.json alone.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// ringConstantsFileName is the file beside v1.json that holds the wire's numbers.
const ringConstantsFileName = "ring-constants.json"

// ringConstantsFormat is the file's format, so a driver refuses a file it does not know.
const ringConstantsFormat = "hoarddb-ring-constants/1"

// ringConstantsUpdateVar regenerates the committed file:
//
//	HOARDDB_RING_CONSTANTS_UPDATE=1 go test ./cmd/ringconst -run RingConstants
//
// A generator flag would need main.go, which this slice does not own; the test that reads
// the file is also the one that rewrites it, so one command can never write a different
// file from the one it checks.
const ringConstantsUpdateVar = "HOARDDB_RING_CONSTANTS_UPDATE"

// ringConstant is one named number of the wire.
type ringConstant struct {
	Name  string `json:"name"`
	Value int64  `json:"value"`
}

// ringCode is one refusal code: its number, the name every driver's error class carries,
// the CLI's exit status, and whether this design registered it (0x12 to 0x2A) or the
// product did (0x01 to 0x10).
type ringCode struct {
	Value int64  `json:"value"`
	Name  string `json:"name"`
	Exit  int    `json:"exit"`
	Ring  bool   `json:"ring"`
}

// ringTrailer is the byte that ends every update and delete form: bit 0 says a guard
// section follows, bits 1 and 2 hold the return mode.
type ringTrailer struct {
	GuardBit    int            `json:"guard_bit"`
	ReturnMask  int            `json:"return_mask"`
	ReturnShift int            `json:"return_shift"`
	ReturnModes []ringConstant `json:"return_modes"`
}

// ringWord is one named word of the wire: a command, a storage word, a serving state, a
// write outcome, a type word, or a synonym the wire refuses in favour of its canonical word.
type ringWord struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// ringMember is one member of a canonical document. Type is the BSON type the wire writes
// (string, bool, int32, int64, double, binary, document, array, or any for a type-tagged
// value); Element and ElementDocument say what an array holds; Optional means the member is
// absent rather than written false or empty; WrittenWhenEmpty means an array is written even
// when it has no entries, because the command's own rules let it be empty.
type ringMember struct {
	Name             string `json:"name"`
	Type             string `json:"type"`
	Optional         bool   `json:"optional,omitempty"`
	WrittenWhenEmpty bool   `json:"written_when_empty,omitempty"`
	// PresentZeroWritten marks an optional scalar the wire holds as a pointer: nil is absent
	// and a present zero (a limit of 0, a count of 0, false) is written, where any other
	// optional member is absent at its zero and refused when written there.
	PresentZeroWritten bool   `json:"present_zero_written,omitempty"`
	Element            string `json:"element,omitempty"`
	ElementDocument    string `json:"element_document,omitempty"`
}

// ringDocument is one canonical document: its type name in clients/wire and its members in
// the order the wire writes them.
type ringDocument struct {
	Name    string       `json:"name"`
	Members []ringMember `json:"members"`
}

// ringValueRules are the argument rules a driver implements by hand, named here so two
// drivers refuse the same argument with the same words.
type ringValueRules struct {
	SlotMin           int    `json:"slot_min"`
	SlotMax           int    `json:"slot_max"`
	PortMin           int    `json:"port_min"`
	PortMax           int    `json:"port_max"`
	BucketID          string `json:"bucket_id"`
	FieldNameMaxBytes int    `json:"field_name_max_bytes"`
	WitnessOnlyOnJoin bool   `json:"witness_only_on_join"`
}

// ringTypeWords are the canonical type words a create_bucket or alter_bucket may carry, the
// store words, and the synonyms the wire refuses in favour of their canonical word.
type ringTypeWords struct {
	Scalar   []string          `json:"scalar"`
	Store    []string          `json:"store"`
	Synonyms map[string]string `json:"synonyms"`
}

// ringConstants is the file's content.
type ringConstants struct {
	Format          string                `json:"format"`
	License         string                `json:"license"`
	Source          string                `json:"source"`
	Opcodes         []ringConstant        `json:"opcodes"`
	WriteClasses    []ringConstant        `json:"write_classes"`
	ReadClasses     []ringConstant        `json:"read_classes"`
	Verbs           []ringConstant        `json:"verbs"`
	UpdateOperators []ringConstant        `json:"update_operators"`
	KeyTags         []ringConstant        `json:"key_tags"`
	Trailer         ringTrailer           `json:"trailer"`
	AggregateKinds  []ringConstant        `json:"aggregate_kinds"`
	Metrics         []ringConstant        `json:"metrics"`
	Codes           []ringCode            `json:"codes"`
	Limits          []ringConstant        `json:"limits"`
	Words           map[string][]ringWord `json:"words"`
	TypeWords       ringTypeWords         `json:"type_words"`
	ValueRules      ringValueRules        `json:"value_rules"`
	Documents       []ringDocument        `json:"documents"`
}

// currentRingConstants builds the file's content. sourceDir is the wire module's source,
// read for the two trailer constants, the declared type words and the document tables.
func currentRingConstants(sourceDir string) (ringConstants, error) {
	source, err := readWireSource(sourceDir)
	if err != nil {
		return ringConstants{}, err
	}
	guardBit, err := source.wireInt("opTrailerGuard")
	if err != nil {
		return ringConstants{}, err
	}
	returnMask, err := source.wireInt("opTrailerReturn")
	if err != nil {
		return ringConstants{}, err
	}
	fieldNameMax, err := source.wireInt("ringMaxFieldWord")
	if err != nil {
		return ringConstants{}, err
	}
	typeWords, err := source.wireTypeWords()
	if err != nil {
		return ringConstants{}, err
	}

	codes := make([]ringCode, 0, 34)
	for _, code := range ringwire.Codes() {
		codes = append(codes, ringCode{Value: int64(code), Name: code.String(), Exit: code.Exit(), Ring: code >= ringwire.CodeDocumentExists})
	}

	return ringConstants{
		Format:  ringConstantsFormat,
		License: "Apache-2.0",
		Source:  "github.com/hoarddb/hoarddb-wire",
		Opcodes: []ringConstant{
			{"OpRingList", ringwire.OpRingList}, {"OpRingCount", ringwire.OpRingCount},
			{"OpRingKeyed", ringwire.OpRingKeyed}, {"OpRingAdmin", ringwire.OpRingAdmin},
			{"OpRingTopology", ringwire.OpRingTopology}, {"OpRingReply", ringwire.OpRingReply},
			{"OpRingBatch", ringwire.OpRingBatch}, {"OpRingGetMany", ringwire.OpRingGetMany},
		},
		WriteClasses: []ringConstant{
			{"OpInsert", int64(ringwire.OpInsert)}, {"OpUpdate", int64(ringwire.OpUpdate)},
			{"OpUpsert", int64(ringwire.OpUpsert)}, {"OpDelete", int64(ringwire.OpDelete)},
			{"OpStoreVerb", int64(ringwire.OpStoreVerb)}, {"OpClaim", int64(ringwire.OpClaim)},
			{"OpAck", int64(ringwire.OpAck)}, {"OpRelease", int64(ringwire.OpRelease)},
			{"OpExtend", int64(ringwire.OpExtend)},
		},
		ReadClasses: []ringConstant{
			{"RingClassGet", int64(ringwire.RingClassGet)}, {"RingClassPeek", int64(ringwire.RingClassPeek)},
			{"RingClassStoreList", int64(ringwire.RingClassStoreList)}, {"RingClassStoreCount", int64(ringwire.RingClassStoreCount)},
			{"RingClassLeaseGet", int64(ringwire.RingClassLeaseGet)}, {"RingClassStoreGet", int64(ringwire.RingClassStoreGet)},
			{"RingClassGetFields", int64(ringwire.RingClassGetFields)}, {"RingClassNearest", int64(ringwire.RingClassNearest)},
			{"RingClassAggregate", int64(ringwire.RingClassAggregate)},
		},
		Verbs: []ringConstant{
			{"VerbPush", int64(ringwire.VerbPush)}, {"VerbPop", int64(ringwire.VerbPop)},
			{"VerbTake", int64(ringwire.VerbTake)}, {"VerbPut", int64(ringwire.VerbPut)},
			{"VerbInc", int64(ringwire.VerbInc)}, {"VerbPushMany", int64(ringwire.VerbPushMany)},
			{"VerbPutMany", int64(ringwire.VerbPutMany)},
		},
		UpdateOperators: []ringConstant{
			{"UpdateSet", int64(ringwire.UpdateSet)}, {"UpdateUnset", int64(ringwire.UpdateUnset)},
			{"UpdateInc", int64(ringwire.UpdateInc)}, {"UpdateMul", int64(ringwire.UpdateMul)},
			{"UpdatePush", int64(ringwire.UpdatePush)}, {"UpdateAddToSet", int64(ringwire.UpdateAddToSet)},
			{"UpdateMin", int64(ringwire.UpdateMin)}, {"UpdateMax", int64(ringwire.UpdateMax)},
			{"UpdateRenameTo", int64(ringwire.UpdateRenameTo)},
		},
		KeyTags: []ringConstant{
			{"TagNull", int64(ringwire.TagNull)}, {"TagBool", int64(ringwire.TagBool)},
			{"TagNumber", int64(ringwire.TagNumber)}, {"TagDateTime", int64(ringwire.TagDateTime)},
			{"TagString", int64(ringwire.TagString)}, {"TagBinary", int64(ringwire.TagBinary)},
			{"TagObjectID", int64(ringwire.TagObjectID)},
		},
		Trailer: ringTrailer{
			GuardBit:   int(guardBit),
			ReturnMask: int(returnMask),
			// opcodec_guard.go:opcodecAppendTrailer writes the mode as op.Return << 1, and
			// reads it back as (trailer & mask) >> 1. The module exports no constant for the
			// shift (only the mask, read above), so it is stated here.
			ReturnShift: 1,
			ReturnModes: []ringConstant{
				{"ReturnNone", int64(ringwire.ReturnNone)}, {"ReturnAfter", int64(ringwire.ReturnAfter)},
				{"ReturnBefore", int64(ringwire.ReturnBefore)},
			},
		},
		AggregateKinds: []ringConstant{
			{"AggregateReadDescribe", int64(ringwire.AggregateReadDescribe)},
			{"AggregateReadSum", int64(ringwire.AggregateReadSum)},
			{"AggregateReadSumBy", int64(ringwire.AggregateReadSumBy)},
			{"AggregateReadCountBy", int64(ringwire.AggregateReadCountBy)},
			{"AggregateReadBucketSum", int64(ringwire.AggregateReadBucketSum)},
			{"AggregateReadBucketSumBy", int64(ringwire.AggregateReadBucketSumBy)},
			{"AggregateReadBucketCountBy", int64(ringwire.AggregateReadBucketCountBy)},
		},
		Metrics: []ringConstant{
			{"RingMetricCosine", int64(ringwire.RingMetricCosine)}, {"RingMetricDot", int64(ringwire.RingMetricDot)},
			{"RingMetricL2", int64(ringwire.RingMetricL2)},
		},
		Codes: codes,
		Limits: []ringConstant{
			{"AggregateMaxLimit", ringwire.AggregateMaxLimit},
			{"Argon2HashLen", ringwire.Argon2HashLen},
			{"BucketAggregateMaxLimit", ringwire.BucketAggregateMaxLimit},
			{"CredentialIterations", ringwire.CredentialIterations},
			{"CredentialMemoryKiB", ringwire.CredentialMemoryKiB},
			{"CredentialParallelism", ringwire.CredentialParallelism},
			{"CredentialSaltLen", ringwire.CredentialSaltLen},
			{"DefaultPageLimit", ringwire.DefaultPageLimit},
			{"HeaderLen", ringwire.HeaderLen},
			{"JoinTokenMaxTTL", ringwire.JoinTokenMaxTTL},
			{"JoinTokenMinTTL", ringwire.JoinTokenMinTTL},
			{"MaxAdminRefusedPeers", ringwire.MaxAdminRefusedPeers},
			{"MaxAfter", ringwire.MaxAfter},
			{"MaxAggregateFilterBytes", ringwire.MaxAggregateFilterBytes},
			{"MaxBatchOps", ringwire.MaxBatchOps},
			{"MaxEncodedID", ringwire.MaxEncodedID},
			{"MaxDumpDatabases", ringwire.MaxDumpDatabases},
			{"MaxExpandFields", ringwire.MaxExpandFields},
			{"MaxFields", ringwire.MaxFields},
			{"MaxGetManyKeys", ringwire.MaxGetManyKeys},
			{"MaxGuardTerms", ringwire.MaxGuardTerms},
			{"MaxManyElements", ringwire.MaxManyElements},
			{"MaxMemberResult", ringwire.MaxMemberResult},
			{"MaxName", ringwire.MaxName},
			{"MaxNearestName", ringwire.MaxNearestName},
			{"MaxNearestVector", ringwire.MaxNearestVector},
			{"MaxNodeText", ringwire.MaxNodeText},
			{"MaxOptionsTrailer", ringwire.MaxOptionsTrailer},
			{"MaxPageLimit", ringwire.MaxPageLimit},
			{"MaxPeek", ringwire.MaxPeek},
			{"MaxPeekCount", ringwire.MaxPeekCount},
			{"MaxSaltLen", ringwire.MaxSaltLen},
			{"ScramKeyLen", ringwire.ScramKeyLen},
			{"MaxRingErrorPayload", ringwire.MaxRingErrorPayload},
			{"MaxSortKeys", ringwire.MaxSortKeys},
			{"MaxSortCursor", ringwire.MaxSortCursor},
			{"MaxSubScanBody", ringwire.MaxSubScanBody},
			{"MaxUserFields", ringwire.MaxUserFields},
			{"MaxVectorDimensions", ringwire.MaxVectorDimensions},
			{"MaxUserGrants", ringwire.MaxUserGrants},
			{"MaxUserResult", ringwire.MaxUserResult},
			{"MaxTokenResult", ringwire.MaxTokenResult},
			{"MaxUsers", ringwire.MaxUsers},
			{"MaxVerbArgBytes", ringwire.MaxVerbArgBytes},
			{"MaxVerbKeyBytes", ringwire.MaxVerbKeyBytes},
			{"MinSaltLen", ringwire.MinSaltLen},
			{"RequestIDLen", ringwire.RequestIDLen},
			{"RingPrologueLen", ringwire.RingPrologueLen},
			{"SeedingCursorMax", ringwire.SeedingCursorMax},
			{"SeedingMaxPage", ringwire.SeedingMaxPage},
			{"SeedingMaxRefusal", ringwire.SeedingMaxRefusal},
			{"Slots", ringwire.Slots},
			{"VerbArgDepth", ringwire.VerbArgDepth},
		},
		Words: map[string][]ringWord{
			"admin_command": {
				{"AdminCreateDatabase", ringwire.AdminCreateDatabase}, {"AdminCreateBucket", ringwire.AdminCreateBucket},
				{"AdminAlterBucket", ringwire.AdminAlterBucket}, {"AdminDropBucket", ringwire.AdminDropBucket},
				{"AdminDescribeBucket", ringwire.AdminDescribeBucket}, {"AdminShowBuckets", ringwire.AdminShowBuckets},
				{"AdminShowDatabases", ringwire.AdminShowDatabases}, {"AdminDescribeDatabase", ringwire.AdminDescribeDatabase},
				{"AdminDescribeNode", ringwire.AdminDescribeNode}, {"AdminAlterDatabase", ringwire.AdminAlterDatabase},
				{"AdminSyncDatabase", ringwire.AdminSyncDatabase}, {"AdminDropDatabase", ringwire.AdminDropDatabase},
				{"AdminDumpOpen", ringwire.AdminDumpOpen}, {"AdminDumpKeepalive", ringwire.AdminDumpKeepalive},
				{"AdminDumpClose", ringwire.AdminDumpClose}, {"AdminCreateGlobalIndex", ringwire.AdminCreateGlobalIndex},
				{"AdminJoin", ringwire.AdminJoin},
				{"AdminPromote", ringwire.AdminPromote}, {"AdminLeave", ringwire.AdminLeave},
				{"AdminRemoveNode", ringwire.AdminRemoveNode}, {"AdminReplaceNode", ringwire.AdminReplaceNode},
				{"AdminJoinToken", ringwire.AdminJoinToken},
				{"AdminSeedingStatus", ringwire.AdminSeedingStatus}, {"AdminSeedingRetry", ringwire.AdminSeedingRetry},
				{"AdminSeedingForget", ringwire.AdminSeedingForget},
				{"AdminUpgradeStatus", ringwire.AdminUpgradeStatus}, {"AdminFinalize", ringwire.AdminFinalize},
				{"AdminAlterCluster", ringwire.AdminAlterCluster},
				{"AdminShowClusterSettings", ringwire.AdminShowClusterSettings},
				{"AdminShowMembers", ringwire.AdminShowMembers},
				{"AdminCreateUser", ringwire.AdminCreateUser}, {"AdminAlterUser", ringwire.AdminAlterUser},
				{"AdminDropUser", ringwire.AdminDropUser}, {"AdminGrantRole", ringwire.AdminGrantRole},
				{"AdminRevokeRole", ringwire.AdminRevokeRole}, {"AdminShowUsers", ringwire.AdminShowUsers},
				{"AdminDescribeUser", ringwire.AdminDescribeUser},
			},
			"storage": {
				{"AdminStorageDisk", ringwire.AdminStorageDisk}, {"AdminStorageMemory", ringwire.AdminStorageMemory},
			},
			"durability": {
				{"AdminDurabilityDurable", ringwire.AdminDurabilityDurable}, {"AdminDurabilityBuffered", ringwire.AdminDurabilityBuffered},
			},
			"index": {
				{"AdminIndexIndexed", ringwire.AdminIndexIndexed}, {"AdminIndexUnique", ringwire.AdminIndexUnique},
			},
			"index_state": {
				{"AdminIndexReady", ringwire.AdminIndexReady}, {"AdminIndexBuilding", ringwire.AdminIndexBuilding},
				{"AdminIndexConflicted", ringwire.AdminIndexConflicted}, {"AdminIndexDropping", ringwire.AdminIndexDropping},
			},
			"serving": {
				{"ServingOK", ringwire.ServingOK}, {"ServingNoQuorum", ringwire.ServingNoQuorum},
				{"ServingLeaseLapsed", ringwire.ServingLeaseLapsed}, {"ServingEpochBehind", ringwire.ServingEpochBehind},
				{"ServingReplaying", ringwire.ServingReplaying}, {"ServingDiverged", ringwire.ServingDiverged},
				{"ServingStopping", ringwire.ServingStopping},
			},
			"password_key": {
				{"PasswordKeyHeld", ringwire.PasswordKeyHeld}, {"PasswordKeyFetching", ringwire.PasswordKeyFetching},
				{"PasswordKeyNoneYet", ringwire.PasswordKeyNoneYet}, {"PasswordKeyWitness", ringwire.PasswordKeyWitness},
			},
			"write_outcome": {
				{"OutcomeApplied", ringwire.OutcomeApplied}, {"OutcomeAppliedDegraded", ringwire.OutcomeAppliedDegraded},
				{"OutcomeNotApplied", ringwire.OutcomeNotApplied}, {"OutcomeUnknown", ringwire.OutcomeUnknown},
			},
			"error_write_outcome": {
				{"WriteNotApplied", string(ringwire.WriteNotApplied)}, {"WriteApplied", string(ringwire.WriteApplied)},
				{"WriteUnknown", string(ringwire.WriteUnknown)},
			},
			"batch_outcome": {
				{"BatchOK", ringwire.BatchOK}, {"BatchPartial", ringwire.BatchPartial},
			},
			"not_applied_reason": {
				{"ReasonGuard", ringwire.ReasonGuard},
			},
			"credential_algo": {
				{"CredentialAlgo", ringwire.CredentialAlgo},
			},
			"seed_state": {
				{"SeedPlacing", string(ringwire.SeedPlacing)}, {"SeedSeeding", string(ringwire.SeedSeeding)},
				{"SeedStalled", string(ringwire.SeedStalled)}, {"SeedReady", string(ringwire.SeedReady)},
				{"SeedRetired", string(ringwire.SeedRetired)}, {"SeedRetiring", string(ringwire.SeedRetiring)},
			},
		},
		TypeWords: typeWords,
		ValueRules: ringValueRules{
			SlotMin: 0,
			SlotMax: ringwire.Slots - 1,
			// ringadmin_member.go:checkMemberAddr takes a port from 1 to 65535 through a
			// 16-bit parse; no constant names the bounds, so they are stated here.
			PortMin: 1,
			PortMax: 65535,
			// ringadmin.go:adminBucketIDText writes a bucket id as %016x.
			BucketID:          "16 lowercase hex digits",
			FieldNameMaxBytes: int(fieldNameMax),
			// ringadmin_member.go:checkMembershipRequest refuses witness on every command that names a node but join;
			// join_token names none and takes it for the token of a witness.
			WitnessOnlyOnJoin: true,
		},
		Documents: source.documents,
	}, nil
}

// encodeRingConstants is the file's bytes: indented and newline-terminated, so two
// generations compare byte for byte.
func encodeRingConstants(sourceDir string) ([]byte, error) {
	constants, err := currentRingConstants(sourceDir)
	if err != nil {
		return nil, err
	}
	encoded, err := json.MarshalIndent(constants, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encoding the ring constants: %w", err)
	}
	return append(encoded, '\n'), nil
}

// writeRingConstants writes the constants file into outDir and returns its path.
func writeRingConstants(sourceDir, outDir string) (string, error) {
	encoded, err := encodeRingConstants(sourceDir)
	if err != nil {
		return "", err
	}
	target := filepath.Join(outDir, ringConstantsFileName)
	if err := os.WriteFile(target, encoded, 0o644); err != nil {
		return "", fmt.Errorf("writing %s: %w", target, err)
	}
	return target, nil
}

// checkRingConstants compares the file at target with a fresh generation and names the
// command that fixes a difference.
func checkRingConstants(sourceDir, target string) error {
	committed, err := os.ReadFile(target)
	if err != nil {
		return fmt.Errorf("reading the committed ring constants: %w (regenerate with %s=1 go test ./cmd/ringconst -run RingConstants)", err, ringConstantsUpdateVar)
	}
	current, err := encodeRingConstants(sourceDir)
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, current) {
		return fmt.Errorf("%s does not match clients/wire at this commit; regenerate it with %s=1 go test ./cmd/ringconst -run RingConstants and review the diff: a changed number is a change to every driver", target, ringConstantsUpdateVar)
	}
	return nil
}

// wireSource is clients/wire's source as the generator reads it: the documents, the
// numbers the package does not export, and the declared type words.
type wireSource struct {
	documents []ringDocument
	ints      map[string]int64
	lists     map[string][]string
	maps      map[string]map[string]string
}

// readWireSource parses the wire module's non-test sources in dir.
func readWireSource(dir string) (*wireSource, error) {
	files, err := wireFiles(dir)
	if err != nil {
		return nil, err
	}
	source := &wireSource{ints: map[string]int64{}, lists: map[string][]string{}, maps: map[string]map[string]string{}}
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			source.readDecl(gen)
		}
	}
	sort.Slice(source.documents, func(i, j int) bool { return source.documents[i].Name < source.documents[j].Name })
	if len(source.documents) == 0 {
		return nil, fmt.Errorf("no document tables in %s: the wire module's source did not parse as expected", dir)
	}
	return source, nil
}

// wireFiles parses the wire module's non-test sources in dir, one file at a time: the
// package association parser.ParseDir does is deprecated, and one package is all there is.
func wireFiles(dir string) ([]*ast.File, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading the wire module's source in %s: %w", dir, err)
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
			return nil, fmt.Errorf("parsing %s of the wire module: %w", name, err)
		}
		files = append(files, file)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no Go source in %s, so the wire module's tables cannot be read", dir)
	}
	return files, nil
}

// readDecl records one declaration: a document, a literal constant, or a declared type word.
func (s *wireSource) readDecl(decl *ast.GenDecl) {
	for _, spec := range decl.Specs {
		switch spec := spec.(type) {
		case *ast.TypeSpec:
			structType, ok := spec.Type.(*ast.StructType)
			if !ok {
				continue
			}
			if document := ringDocumentOf(spec.Name.Name, structType); len(document.Members) > 0 {
				s.documents = append(s.documents, document)
			}
		case *ast.ValueSpec:
			for index, name := range spec.Names {
				s.readValue(name.Name, valueOf(spec, index))
			}
		}
	}
}

// readValue records a literal number or string, or a list or map of strings.
func (s *wireSource) readValue(name string, value ast.Expr) {
	switch value := value.(type) {
	case *ast.BasicLit:
		switch value.Kind {
		case token.INT:
			if number, err := strconv.ParseInt(value.Value, 0, 64); err == nil {
				s.ints[name] = number
			}
		}
	case *ast.CompositeLit:
		if len(value.Elts) == 0 {
			return
		}
		if _, isMap := value.Elts[0].(*ast.KeyValueExpr); isMap {
			pairs := map[string]string{}
			for _, element := range value.Elts {
				pair, ok := element.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				pairs[quotedText(pair.Key)] = quotedText(pair.Value)
			}
			s.maps[name] = pairs
			return
		}
		var words []string
		for _, element := range value.Elts {
			words = append(words, quotedText(element))
		}
		s.lists[name] = words
	}
}

// valueOf returns the value of one name of a value specification.
func valueOf(spec *ast.ValueSpec, index int) ast.Expr {
	switch {
	case len(spec.Values) == len(spec.Names):
		return spec.Values[index]
	case len(spec.Values) == 1:
		return spec.Values[0]
	}
	return nil
}

// quotedText returns the text of a string literal, or "" for any other expression.
func quotedText(expr ast.Expr) string {
	literal, ok := expr.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return ""
	}
	text, err := strconv.Unquote(literal.Value)
	if err != nil {
		return ""
	}
	return text
}

// wireInt returns an unexported number of the wire's source and refuses a name it does not
// declare as a literal, so a rename fails the generator instead of writing a zero.
func (s *wireSource) wireInt(name string) (int64, error) {
	number, ok := s.ints[name]
	if !ok {
		return 0, fmt.Errorf("clients/wire declares no literal constant %s, which the ring constants carry; read the module and update this generator", name)
	}
	return number, nil
}

// wireTypeWords returns the declared scalar words, the store words, and the synonyms the
// wire refuses in favour of their canonical word.
func (s *wireSource) wireTypeWords() (ringTypeWords, error) {
	scalar, ok := s.lists["adminScalarWords"]
	if !ok {
		return ringTypeWords{}, fmt.Errorf("clients/wire declares no list adminScalarWords, which the ring constants carry; read the module and update this generator")
	}
	store, ok := s.lists["adminStoreWords"]
	if !ok {
		return ringTypeWords{}, fmt.Errorf("clients/wire declares no list adminStoreWords, which the ring constants carry; read the module and update this generator")
	}
	synonyms, ok := s.maps["adminSynonyms"]
	if !ok {
		return ringTypeWords{}, fmt.Errorf("clients/wire declares no map adminSynonyms, which the ring constants carry; read the module and update this generator")
	}
	return ringTypeWords{Scalar: scalar, Store: store, Synonyms: synonyms}, nil
}

// ringDocumentOf returns one struct's member table: the bson-tagged fields in declaration
// order, which is the order the canonical layout writes.
func ringDocumentOf(name string, structType *ast.StructType) ringDocument {
	document := ringDocument{Name: name}
	for _, field := range structType.Fields.List {
		if field.Tag == nil {
			continue
		}
		memberName, optional, ok := bsonTagOf(field.Tag.Value)
		if !ok {
			continue
		}
		typeText := types.ExprString(field.Type)
		word, element, elementDocument := wireTypeOf(typeText)
		presentZero := optional && isScalarPointer(typeText)
		for range field.Names {
			document.Members = append(document.Members, ringMember{
				Name:               memberName,
				Type:               word,
				Optional:           optional,
				WrittenWhenEmpty:   word == "array" && !optional,
				PresentZeroWritten: presentZero,
				Element:            element,
				ElementDocument:    elementDocument,
			})
		}
	}
	return document
}

// bsonTagOf returns the bson member name of a struct tag and whether it is optional. A tag
// that names "-" or no member is skipped.
func bsonTagOf(tag string) (string, bool, bool) {
	text, err := strconv.Unquote(tag)
	if err != nil {
		return "", false, false
	}
	const marker = `bson:"`
	at := strings.Index(text, marker)
	if at < 0 {
		return "", false, false
	}
	rest := text[at+len(marker):]
	end := strings.Index(rest, `"`)
	if end < 0 {
		return "", false, false
	}
	name, options, _ := strings.Cut(rest[:end], ",")
	if name == "" || name == "-" {
		return "", false, false
	}
	return name, strings.Contains(","+options+",", ",omitempty,"), true
}

// isScalarPointer reports whether a Go type is a pointer to a scalar (not to a document): the
// members whose present zero the wire writes.
func isScalarPointer(text string) bool {
	trimmed, ok := strings.CutPrefix(text, "*")
	if !ok {
		return false
	}
	_, document := wireScalarOf(trimmed)
	return document == ""
}

// wireTypeOf returns the BSON type a Go type is written as, and what an array holds: a
// scalar type word, or the document of a named struct.
func wireTypeOf(text string) (string, string, string) {
	if trimmed, ok := strings.CutPrefix(text, "*"); ok {
		word, document := wireScalarOf(trimmed)
		return word, "", document
	}
	if text == "[]byte" {
		return "binary", "", ""
	}
	if element, ok := strings.CutPrefix(text, "[]"); ok {
		word, document := wireScalarOf(element)
		return "array", word, document
	}
	word, document := wireScalarOf(text)
	return word, "", document
}

// wireScalarOf returns the BSON type word of one non-array Go type, and the document name
// when it is a named struct of the wire module.
func wireScalarOf(text string) (string, string) {
	switch text {
	case "string":
		return "string", ""
	case "bool":
		return "bool", ""
	case "int32":
		return "int32", ""
	case "int64":
		return "int64", ""
	case "float64":
		return "double", ""
	case "[]byte":
		return "binary", ""
	case "bson.Raw":
		return "document", ""
	case "bson.RawValue", "any":
		// A type-tagged value: _id_, a reply's id and a setting row carry whichever type the caller wrote.
		return "any", ""
	}
	return "document", text
}
