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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// The four coverage rules of design section 2, slices X1 and X2: every form the wire defines
// (class, verb, update operator, trailer bit, aggregate kind, metric, admin command, declared
// type word), every refusal code, every detail shape and every reply member has a committed
// row a driver can replay. Each rule reads ring-constants.json, so a constant added to the
// wire fails here until a row proves the bytes of it: the file says what exists and the rows
// say what it looks like.

// ringKeyedExchanges returns the request of every lone RING_KEYED exchange a driver reads as
// an accepted answer. An operation inside a RING_BATCH is not that frame, and a request
// answered with an error shows no reply of its class.
func ringKeyedExchanges(t *testing.T, rows []vector) []ringwire.RingKeyedRequest {
	t.Helper()
	var out []ringwire.RingKeyedRequest
	for _, row := range rows {
		if row.Kind != "exchange" || row.Request == nil || row.Response == nil ||
			int(row.Request.Opcode) != ringwire.OpRingKeyed ||
			int(row.Response.Opcode) != ringwire.OpRingReply {
			continue
		}
		request, err := ringwire.DecodeRingKeyed(ringVectorBytes(t, row.Name, row.Request.PayloadHex))
		if err != nil {
			t.Errorf("vector %q: the request is refused: %v", row.Name, err)
			continue
		}
		out = append(out, request)
	}
	return out
}

// ringValueTag names a field value's wire type the way design section 2a's declared-type
// table divides them: the BSON type, and for a binary the subtype, because a uuid is binary
// subtype 4 and a plain binary subtype 0.
func ringValueTag(value []byte) string {
	if len(value) == 0 {
		return "none"
	}
	typ := bsontype.Type(value[0])
	if typ == bsontype.Binary && len(value) >= 6 {
		// A binary value is a 4-byte length, the subtype byte, then the data.
		return fmt.Sprintf("binary/%d", value[5])
	}
	switch typ {
	case bsontype.String:
		return "string"
	case bsontype.Int32:
		return "int32"
	case bsontype.Int64:
		return "int64"
	case bsontype.Double:
		return "double"
	case bsontype.Decimal128:
		return "decimal128"
	case bsontype.Boolean:
		return "bool"
	case bsontype.DateTime:
		return "datetime"
	case bsontype.Timestamp:
		return "timestamp"
	case bsontype.ObjectID:
		return "objectid"
	case bsontype.EmbeddedDocument:
		return "object"
	case bsontype.Array:
		return "array"
	case bsontype.Regex:
		return "regex"
	case bsontype.Null:
		return "null"
	}
	return typ.String()
}

// ringTypeWordTags is the wire tag each declared scalar type word writes, transcribed from
// design section 2a: the declared word and the value together decide the wire type, so a
// word is proven by one row that writes one of the tags it may write.
var ringTypeWordTags = map[string][]string{
	"string":        {"string"},
	"int32":         {"int32"},
	"int":           {"int32", "int64"},
	"double":        {"double"},
	"decimal":       {"decimal128"},
	"number":        {"int32", "int64", "double", "decimal128"},
	"bool":          {"bool"},
	"datetime":      {"datetime"},
	"bsontimestamp": {"timestamp"},
	"binary":        {"binary/0"},
	"vector":        {"binary/0"},
	"uuid":          {"binary/4"},
	"objectid":      {"objectid"},
	"object":        {"object"},
	"array":         {"array"},
	"regex":         {"regex"},
	"null":          {"null"},
	"any":           {"string", "int32", "int64", "double", "decimal128", "bool", "datetime", "timestamp", "binary/0", "binary/4", "objectid", "object", "array", "regex", "null"},
}

// TestEveryRingFormHasAVector is design section 2's first rule: every class, verb, update
// operator, trailer bit, aggregate kind, metric, admin command and declared type word has a
// committed exchange a driver replays.
func TestEveryRingFormHasAVector(t *testing.T) {
	constants := loadRingConstants(t)
	rows := ringGroupVectors(t)

	writeClasses, readClasses := map[byte]bool{}, map[byte]bool{}
	verbs, operators, returnModes := map[byte]bool{}, map[byte]bool{}, map[byte]bool{}
	aggregateKinds, metrics, typeTags := map[byte]bool{}, map[byte]bool{}, map[string]bool{}
	guarded := 0
	for _, request := range ringKeyedExchanges(t, rows) {
		if request.Read != nil {
			readClasses[request.Read.Class] = true
			if request.Read.Aggregate != nil {
				aggregateKinds[request.Read.Aggregate.Kind] = true
			}
			if request.Read.Nearest != nil {
				metrics[request.Read.Nearest.Metric] = true
			}
			continue
		}
		writeClasses[request.Op.Class] = true
		switch request.Op.Class {
		case ringwire.OpStoreVerb:
			verbs[request.Op.Fields[0].Verb] = true
		case ringwire.OpInsert:
			for _, field := range request.Op.Fields {
				typeTags[ringValueTag(field.Value)] = true
			}
		case ringwire.OpUpdate:
			for _, field := range request.Op.Fields {
				operators[field.OpCode] = true
			}
		}
		if request.Op.Class == ringwire.OpUpdate || request.Op.Class == ringwire.OpDelete {
			returnModes[request.Op.Return] = true
		}
		if len(request.Op.Guard) != 0 {
			guarded++
		}
	}
	adminCommands := map[string]bool{}
	for _, row := range rows {
		if row.Kind != "exchange" || row.Request == nil || row.Response == nil ||
			int(row.Request.Opcode) != ringwire.OpRingAdmin ||
			int(row.Response.Opcode) != ringwire.OpRingReply {
			continue
		}
		payload := ringVectorBytes(t, row.Name, row.Request.PayloadHex)
		request, err := ringwire.DecodeRingAdmin(payload)
		if _, awaiting := ringRowsAwaitingCodec[row.Name]; awaiting {
			// A row the module's codec does not decode yet: it still shows that the corpus sends its
			// command, and the gap that settles the codec removes the name.
			if cmd, ok := bson.Raw(payload).Lookup("cmd").StringValueOK(); ok {
				adminCommands[cmd] = true
			}
			continue
		}
		if err != nil {
			t.Errorf("vector %q: the request is refused: %v", row.Name, err)
			continue
		}
		adminCommands[request.Cmd] = true
	}

	const advice = "add a row for it to cmd/gen-testvectors and run 'make vectors'"
	for _, class := range constants.WriteClasses {
		if !writeClasses[byte(class.Value)] {
			t.Errorf("no ring exchange carries write class 0x%02x %s: %s", class.Value, class.Name, advice)
		}
	}
	for _, class := range constants.ReadClasses {
		if !readClasses[byte(class.Value)] {
			t.Errorf("no ring exchange carries read class 0x%02x %s: %s", class.Value, class.Name, advice)
		}
	}
	for _, verb := range constants.Verbs {
		if !verbs[byte(verb.Value)] {
			t.Errorf("no ring store verb exchange carries verb %d %s: %s", verb.Value, verb.Name, advice)
		}
	}
	for _, operator := range constants.UpdateOperators {
		if !operators[byte(operator.Value)] {
			t.Errorf("no ring update exchange carries operator code 0x%02x %s: %s", operator.Value, operator.Name, advice)
		}
	}
	if guarded == 0 {
		t.Errorf("no ring exchange carries a guard whose bit %d of the trailer is set: %s", constants.Trailer.GuardBit, advice)
	}
	for _, mode := range constants.Trailer.ReturnModes {
		if !returnModes[byte(mode.Value)] {
			t.Errorf("no ring update or delete exchange carries return mode %d %s: %s", mode.Value, mode.Name, advice)
		}
	}
	for _, kind := range constants.AggregateKinds {
		if !aggregateKinds[byte(kind.Value)] {
			t.Errorf("no ring aggregate exchange carries kind %d %s: %s", kind.Value, kind.Name, advice)
		}
	}
	for _, metric := range constants.Metrics {
		if !metrics[byte(metric.Value)] {
			t.Errorf("no ring nearest exchange carries metric 0x%02x %s: %s", metric.Value, metric.Name, advice)
		}
	}
	for _, command := range constants.Words["admin_command"] {
		if !adminCommands[command.Value] {
			t.Errorf("no ring admin exchange sends the command %q %s: %s", command.Value, command.Name, advice)
		}
	}
	for _, word := range constants.TypeWords.Scalar {
		tags, known := ringTypeWordTags[word]
		if !known {
			t.Errorf("the constant type word %q is not in this test's table of design section 2a: add the wire tag it writes, or the row that writes it", word)
			continue
		}
		written := false
		for _, tag := range tags {
			written = written || typeTags[tag]
		}
		if !written {
			t.Errorf("no ring insert writes a field value of the type the declared word %q writes (%s): %s", word, strings.Join(tags, " or "), advice)
		}
	}
}

// TestEveryOperatorCodeIsInTheOperatorRow holds the row named for the operator codes to the
// codes the wire defines. TestEveryRingFormHasAVector is satisfied by the corpus as a whole, so a
// code missing from this row (0x01 set, once) left the row's name and notes promising bytes it
// did not carry, and a driver building its codec from that row never saw the code.
func TestEveryOperatorCodeIsInTheOperatorRow(t *testing.T) {
	constants := loadRingConstants(t)
	const rowName = "ring update: every operator code"
	carried := map[byte]bool{}
	found := false
	for _, row := range ringGroupVectors(t) {
		if row.Name != rowName {
			continue
		}
		if row.Kind != "exchange" || row.Request == nil {
			t.Fatalf("the vector %q is %q, not an exchange with a request", rowName, row.Kind)
		}
		request, err := ringwire.DecodeRingKeyed(ringVectorBytes(t, rowName, row.Request.PayloadHex))
		if err != nil {
			t.Fatalf("vector %q: the request is refused: %v", rowName, err)
		}
		found = true
		for _, field := range request.Op.Fields {
			carried[field.OpCode] = true
		}
	}
	if !found {
		t.Fatalf("the committed vectors hold no row named %q; it is the row that proves the bytes of every update operator code", rowName)
	}
	for _, operator := range constants.UpdateOperators {
		if !carried[byte(operator.Value)] {
			t.Errorf("the row %q does not carry operator code 0x%02x %s, which its name and notes promise: add its field entry to cmd/gen-testvectors and run 'make vectors'", rowName, operator.Value, operator.Name)
		}
	}
}

// ringCodesAwaitingAVector are the ring codes the server's generator writes no refused row for
// yet. ENCRYPTION_KEY_LOST and VALUE_UNREADABLE are answered only by a node that holds an
// encrypted database, and the server refuses the statement that creates one until the feature is
// turned on, so its corpus has no exchange that ends in either. A code leaves this list with the
// row that refuses with it: the test below fails for a listed code that has one.
var ringCodesAwaitingAVector = map[int]string{
	0x2E: "CLAIM_EXPIRED",
	0x2F: "CLAIM_PENDING",
	0x30: "ENCRYPTION_KEY_LOST",
	0x31: "VALUE_UNREADABLE",
}

// TestEveryRingCodeHasAnErrorVector is design section 2's second rule: each ring code 0x12 to
// 0x2F has a row in which a node refuses a request with it, so a driver's error class for the
// code is tested by bytes rather than by a number read from the file. The codes of
// ringCodesAwaitingAVector are the named exceptions, each held until its row arrives.
func TestEveryRingCodeHasAnErrorVector(t *testing.T) {
	constants := loadRingConstants(t)
	refused := map[int]bool{}
	for _, row := range ringGroupVectors(t) {
		if row.Kind != "exchange" || row.Error == nil {
			continue
		}
		refused[row.Error.Code] = true
	}
	checked := 0
	for _, code := range constants.Codes {
		if !code.Ring {
			continue
		}
		checked++
		if name, awaited := ringCodesAwaitingAVector[int(code.Value)]; awaited {
			if code.Name != name {
				t.Errorf("ringCodesAwaitingAVector calls 0x%02x %s and ring-constants.json calls it %s", code.Value, name, code.Name)
			}
			if refused[int(code.Value)] {
				t.Errorf("a ring exchange is refused with 0x%02x %s now: take it out of ringCodesAwaitingAVector", code.Value, code.Name)
			}
			continue
		}
		if !refused[int(code.Value)] {
			t.Errorf("no ring exchange is refused with 0x%02x %s: add a row whose answer is an OpError of that code to cmd/gen-testvectors and run 'make vectors'", code.Value, code.Name)
		}
	}
	if checked != 32 {
		t.Errorf("ring-constants.json marks %d codes as ring codes; the design registers 32 (0x12 to 0x31), so the file and the design disagree", checked)
	}
}

// detailMembersOf returns the member names of an error payload's detail document, or nil when
// the payload carries none. It reads the bytes, so the answer is the shape a driver parses.
func detailMembersOf(t *testing.T, name string, payload []byte) []string {
	t.Helper()
	detail, ok := bson.Raw(payload).Lookup("detail").DocumentOK()
	if !ok {
		return nil
	}
	elements, err := detail.Elements()
	if err != nil {
		t.Errorf("vector %q: the detail document is not BSON: %v", name, err)
		return nil
	}
	members := make([]string, 0, len(elements))
	for _, element := range elements {
		members = append(members, element.Key())
	}
	slices.Sort(members)
	return members
}

// TestEveryRingDetailShapeHasAVector is design section 2's third rule: each of the seven
// detail shapes of ringDetailMembers has an error row that carries it, and every detail a row
// carries is one of those shapes.
func TestEveryRingDetailShapeHasAVector(t *testing.T) {
	constants := loadRingConstants(t)
	documented := map[string]string{} // shape, sorted members, to the document's name
	for _, document := range constants.Documents {
		if !strings.HasSuffix(document.Name, "DetailDoc") {
			continue
		}
		members := make([]string, 0, len(document.Members))
		for _, member := range document.Members {
			members = append(members, member.Name)
		}
		slices.Sort(members)
		documented[strings.Join(members, ",")] = document.Name
	}
	if len(documented) != 7 {
		t.Fatalf("ring-constants.json holds %d detail documents and the wire has 7 shapes: the file and design section 2 disagree", len(documented))
	}
	carried := map[string]string{}
	for _, row := range ringGroupVectors(t) {
		if row.Kind != "exchange" || row.Error == nil || row.Response == nil {
			continue
		}
		members := detailMembersOf(t, row.Name, ringVectorBytes(t, row.Name, row.Response.PayloadHex))
		if len(members) == 0 {
			continue
		}
		carried[strings.Join(members, ",")] = row.Name
	}
	for shape, document := range documented {
		if _, ok := carried[shape]; !ok {
			t.Errorf("no ring error vector carries the %s detail {%s}: add a row whose OpError carries it to cmd/gen-testvectors and run 'make vectors'", document, shape)
		}
	}
	for shape, name := range carried {
		if _, ok := documented[shape]; !ok {
			t.Errorf("vector %q carries the detail {%s}, which is no detail shape of ring-constants.json: a shape a driver reads must be documented in the file", name, shape)
		}
	}
}

// replyMembersAwaitingARow are the reply members no row of v1.json carries yet. The row of a list by an
// ordered index with a filter the index does not hold is one of the rows slice N2 of
// bucket-indexes-next-slices-build.md names; it goes in with the handbook's row counts, and takes the
// member out of here. Until then the module's TestAReplyCarriesTheFieldsFilteredAfterTheIndex holds it.
var replyMembersAwaitingARow = map[string]bool{"filtered_after_index": true}

// TestEveryRingReplyMemberHasAnAcceptedRow is design section 2's fourth rule: every member of
// RingReplyDoc, and every member of the ringAnswer document an answers entry is, appears in a
// reply a driver accepts. A member no row carries is a member the driver's decoder is written
// from prose alone.
func TestEveryRingReplyMemberHasAnAcceptedRow(t *testing.T) {
	constants := loadRingConstants(t)
	var replyDoc *constantsDocument
	answerDocument := ""
	for index, document := range constants.Documents {
		if document.Name == "RingReplyDoc" {
			replyDoc = &constants.Documents[index]
			for _, member := range document.Members {
				if member.Name == "answers" {
					answerDocument = member.ElementDocument
				}
			}
		}
	}
	if replyDoc == nil {
		t.Fatal("ring-constants.json has no RingReplyDoc: the reply's members are the driver's decoder")
	}
	if answerDocument == "" {
		t.Fatal("RingReplyDoc's answers member names no element document")
	}

	topLevel, inAnswers := map[string]bool{}, map[string]bool{}
	for _, row := range ringGroupVectors(t) {
		if row.Kind != "exchange" || row.Response == nil || int(row.Response.Opcode) != ringwire.OpRingReply {
			continue
		}
		payload := ringVectorBytes(t, row.Name, row.Response.PayloadHex)
		elements, err := bson.Raw(payload).Elements()
		if err != nil {
			t.Errorf("vector %q: the reply is not BSON: %v", row.Name, err)
			continue
		}
		for _, element := range elements {
			topLevel[element.Key()] = true
			if element.Key() != "answers" {
				continue
			}
			entries, err := element.Value().Array().Values()
			if err != nil {
				t.Errorf("vector %q: answers is not an array: %v", row.Name, err)
				continue
			}
			for _, entry := range entries {
				members, err := entry.Document().Elements()
				if err != nil {
					t.Errorf("vector %q: an answers entry is not a document: %v", row.Name, err)
					continue
				}
				for _, member := range members {
					inAnswers[member.Key()] = true
				}
			}
		}
	}
	const advice = "add an accepted reply that carries it to cmd/gen-testvectors and run 'make vectors'"
	for _, member := range replyDoc.Members {
		if replyMembersAwaitingARow[member.Name] {
			if topLevel[member.Name] {
				t.Errorf("an accepted ring reply carries %q now: remove it from replyMembersAwaitingARow", member.Name)
			}
			continue
		}
		if !topLevel[member.Name] {
			t.Errorf("no accepted ring reply carries %q, a member of RingReplyDoc: %s", member.Name, advice)
		}
	}
	for _, document := range constants.Documents {
		if document.Name != answerDocument {
			continue
		}
		for _, member := range document.Members {
			if !inAnswers[member.Name] {
				t.Errorf("no accepted ring reply carries %q in an answers entry, a member of %s: %s", member.Name, answerDocument, advice)
			}
		}
	}
}
