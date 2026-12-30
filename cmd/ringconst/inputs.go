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

// ring-inputs.json is every ring request of clients/testdata/driver-vectors/v1.json as
// data, in the input format of clients/wire/cmd/ringvec (ring-py-node-drivers-design.md
// section 2b), so a row here and a `ringvec encode` invocation hold the same data (slice X6
// of ring-py-node-drivers-build.md). The precedent is ring-constants.json: a driver in
// Python or Node.js cannot import the Go module, so it reads the request as data beside
// v1.json's bytes.
//
// A row is written by decoding the row's payload_hex with hoarddb-wire and rendering what
// comes back, so the input and the bytes cannot disagree; the generator re-encodes the
// decoded data and refuses to write a row whose bytes differ. A refuse payload does not
// decode, so the refusals a typed API can form carry an intent: the request a driver's
// encoder is handed, which hoarddb-wire refuses. The rest are counted by kind, because no
// typed API can produce a reordered member, a widened integer, a written default, an extra
// member, a truncated body or a trailing byte.
//
// Regenerate the committed file with:
//
//	HOARDDB_RING_INPUTS_UPDATE=1 go test ./cmd/ringconst -run RingInputs
//
// ring_inputs_test.go feeds every emitted request to `ringvec encode` and holds the payload
// to the vector row's bytes, so a rendered member that is wrong fails there, not here.

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

const (
	// ringInputsFileName is the file beside v1.json that holds the requests as data.
	ringInputsFileName = "ring-inputs.json"
	// ringInputsFormat is the file's format, so a driver refuses a file it does not know.
	ringInputsFormat = "hoarddb-ring-inputs/1"
	// ringInputsUpdateVar is the switch that regenerates the committed file. A flag would
	// need main.go, which this slice does not own; the test that reads the file is also the
	// one that rewrites it, so one command can never write a different file from the one it
	// checks (the precedent is ring-constants.json's HOARDDB_RING_CONSTANTS_UPDATE).
	ringInputsUpdateVar = "HOARDDB_RING_INPUTS_UPDATE"
)

// The held counts' member names, repeated by the test: a renamed member is one a driver's
// reader would miss.
const (
	heldServerCanonical  = "server_canonical"
	heldUndecodableFrame = "undecodable_request"
	heldNoRequestCodec   = "no_request_codec"
	heldNotARingRequest  = "not_a_ring_request"
	heldReplyOrError     = "reply_or_error_direction"
	heldAwaitingCodec    = "awaiting_codec"
)

// ringRowsAwaitingCodec are the exchange rows next's generator writes for a command this module's
// codec does not know yet. They are held, counted, and left out of the rows until the
// gap that adds the codec lands and removes its names here. A listed row that decodes is an error, so
// a gap cannot land and leave its rows held; a row that does not decode and is not listed is an error
// too, so a new server command cannot slip in unnoticed.
var ringRowsAwaitingCodec = map[string]string{
	"ring admin: describe a global index":                                   "global-index",
	"ring admin: show the global indexes of a database":                     "global-index",
	"ring admin: check a global index":                                      "global-index",
	"ring admin: drop a global index":                                       "global-index",
	"ring admin refused: a drop global index whose confirm is another name": "global-index",
}

// ringInputsFile is ring-inputs.json.
type ringInputsFile struct {
	Format  string             `json:"format"`
	License string             `json:"license"`
	Source  string             `json:"source"`
	Notes   []string           `json:"notes"`
	Counts  ringInputsCounts   `json:"counts"`
	Rows    []ringInputsRow    `json:"rows"`
	Intents []ringInputsIntent `json:"intents"`
}

// ringInputsCounts says how many rows the file carries and how the rest of v1.json's ring
// rows are held, so a refuse row can never silently drop out of the file.
type ringInputsCounts struct {
	Inputs  int            `json:"inputs"`
	Intents int            `json:"intents"`
	Held    map[string]int `json:"held"`
}

// ringInputsRow is one request the wire codec writes: the row it comes from, and the same
// request as data.
type ringInputsRow struct {
	Row        string          `json:"row"`
	Opcode     int             `json:"opcode"`
	OpcodeName string          `json:"opcode_name"`
	PayloadHex string          `json:"payload_hex"`
	Input      json.RawMessage `json:"input"`
}

// ringInputsIntent is one refuse row a typed API can form: the request data and the refusal
// the wire module gives it, which is the message ringvec prints unchanged.
type ringInputsIntent struct {
	Row        string            `json:"row"`
	Opcode     int               `json:"opcode"`
	OpcodeName string            `json:"opcode_name"`
	PayloadHex string            `json:"payload_hex"`
	Intent     json.RawMessage   `json:"intent"`
	Refused    ringInputsRefusal `json:"refused"`
}

// ringInputsRefusal is the wire module's refusal of an intent.
type ringInputsRefusal struct {
	Code    int    `json:"code"`
	Name    string `json:"name"`
	Message string `json:"message"`
}

// ringInput is one request as the wire structs hold it, whichever form its opcode names.
type ringInput struct {
	Opcode   int
	Prologue *ringwire.RingPrologue
	List     *ringwire.RingListRequest
	Count    *ringwire.RingCountRequest
	Read     *ringwire.RingRead
	Write    *ringwire.Op
	Admin    *ringwire.RingAdminRequest
	Ops      []ringwire.Op
	Reads    []ringwire.RingRead
}

// decodeRingInput reads one request payload with the wire module's own decoder.
func decodeRingInput(opcode int, payload []byte) (ringInput, error) {
	switch opcode {
	case ringwire.OpRingList:
		request, err := ringwire.DecodeRingList(payload)
		if err != nil {
			return ringInput{}, fmt.Errorf("decoding a RING_LIST: %w", err)
		}
		return ringInput{Opcode: opcode, List: &request}, nil
	case ringwire.OpRingCount:
		request, err := ringwire.DecodeRingCount(payload)
		if err != nil {
			return ringInput{}, fmt.Errorf("decoding a RING_COUNT: %w", err)
		}
		return ringInput{Opcode: opcode, Count: &request}, nil
	case ringwire.OpRingKeyed:
		request, err := ringwire.DecodeRingKeyed(payload)
		if err != nil {
			return ringInput{}, fmt.Errorf("decoding a RING_KEYED: %w", err)
		}
		input := ringInput{Opcode: opcode, Prologue: &request.Prologue}
		if request.Read != nil {
			input.Read = request.Read
		} else {
			input.Write = &request.Op
		}
		return input, nil
	case ringwire.OpRingAdmin:
		request, err := ringwire.DecodeRingAdmin(payload)
		if err != nil {
			return ringInput{}, fmt.Errorf("decoding a RING_ADMIN: %w", err)
		}
		return ringInput{Opcode: opcode, Admin: &request}, nil
	case ringwire.OpRingBatch:
		request, err := ringwire.DecodeRingBatch(payload)
		if err != nil {
			return ringInput{}, fmt.Errorf("decoding a RING_BATCH: %w", err)
		}
		return ringInput{Opcode: opcode, Prologue: &request.Prologue, Ops: request.Ops}, nil
	case ringwire.OpRingGetMany:
		request, err := ringwire.DecodeRingGetMany(payload)
		if err != nil {
			return ringInput{}, fmt.Errorf("decoding a RING_GET_MANY: %w", err)
		}
		return ringInput{Opcode: opcode, Prologue: &request.Prologue, Reads: request.Reads}, nil
	}
	return ringInput{}, fmt.Errorf("opcode %d is not a request ringvec encodes: send %d (RING_LIST), %d (RING_COUNT), %d (RING_KEYED), %d (RING_ADMIN), %d (RING_BATCH) or %d (RING_GET_MANY)",
		opcode, ringwire.OpRingList, ringwire.OpRingCount, ringwire.OpRingKeyed, ringwire.OpRingAdmin, ringwire.OpRingBatch, ringwire.OpRingGetMany)
}

// encodeRingInput writes one request with the wire module's own encoder: the row's own proof
// that the decoded data is the row's data, and an intent's proof that the wire refuses it.
func encodeRingInput(input ringInput) ([]byte, error) {
	switch input.Opcode {
	case ringwire.OpRingList:
		return ringwire.EncodeRingList(*input.List)
	case ringwire.OpRingCount:
		return ringwire.EncodeRingCount(*input.Count)
	case ringwire.OpRingKeyed:
		request := ringwire.RingKeyedRequest{Prologue: prologueOf(input.Prologue), Read: input.Read}
		if input.Read == nil {
			request.Op = *input.Write
		}
		return ringwire.EncodeRingKeyed(request)
	case ringwire.OpRingAdmin:
		return ringwire.EncodeRingAdmin(*input.Admin)
	case ringwire.OpRingBatch:
		return ringwire.EncodeRingBatch(ringwire.RingBatchRequest{Prologue: prologueOf(input.Prologue), Ops: input.Ops})
	case ringwire.OpRingGetMany:
		return ringwire.EncodeRingGetMany(ringwire.RingGetManyRequest{Prologue: prologueOf(input.Prologue), Reads: input.Reads})
	}
	return nil, fmt.Errorf("opcode %d is not a request ringvec encodes", input.Opcode)
}

func prologueOf(prologue *ringwire.RingPrologue) ringwire.RingPrologue {
	if prologue == nil {
		return ringwire.RingPrologue{}
	}
	return *prologue
}

// ringInputCase is one refuse row a typed API can form: the row it proves, and the request
// data the API would hand its encoder.
type ringInputCase struct {
	row   string
	input ringInput
}

// ringIntentPrologue is the prologue of every keyed intent: the client prologue v1.json's
// own keyed rows carry, so an intent reads like the rows beside it.
var ringIntentPrologue = ringwire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}

// ringIntentEncID is the encoded document id ringvec's own rows use: a well-formed
// EncodeComponent, so a refusal comes from the member under test and not from the id.
var ringIntentEncID = []byte{0x50, 0x75, 0x31, 0x00, 0x00}

// ringIntentBucketID is the bucket id ringvec's own rows use.
const ringIntentBucketID uint64 = 0x1f4a2c9b7de30015

// ringIntentCases are the refuse rows of v1.json a typed API can form, one to one. A row
// missing here is held as server-canonical, which the counts make visible; a row here that
// the wire module does not refuse stops the generation.
var ringIntentCases = []ringInputCase{
	{
		row: "ring list refused: empty fields",
		input: ringInput{Opcode: ringwire.OpRingList, List: &ringwire.RingListRequest{
			Database: "app", Bucket: "User", Fields: []string{}}},
	},
	{
		row: "ring list refused: a field named twice",
		input: ringInput{Opcode: ringwire.OpRingList, List: &ringwire.RingListRequest{
			Database: "app", Bucket: "User", Fields: []string{"Name", "Name"}}},
	},
	{
		row: "ring keyed refused: a peek of more than 100",
		input: ringInput{Opcode: ringwire.OpRingKeyed, Prologue: &ringIntentPrologue, Read: &ringwire.RingRead{
			Class: ringwire.RingClassPeek, BucketID: ringIntentBucketID, DeclVersion: 1, SchemaVersionSeen: 1,
			EncID: ringIntentEncID, FieldID: 4, Limit: 101}},
	},
	{
		row: "ring keyed refused: an unknown class byte",
		input: ringInput{Opcode: ringwire.OpRingKeyed, Prologue: &ringIntentPrologue, Read: &ringwire.RingRead{
			Class: 0x7f, BucketID: ringIntentBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: ringIntentEncID}},
	},
	{
		row: "ring keyed refused: get_fields with no names",
		input: ringInput{Opcode: ringwire.OpRingKeyed, Prologue: &ringIntentPrologue, Read: &ringwire.RingRead{
			Class: ringwire.RingClassGetFields, BucketID: ringIntentBucketID, DeclVersion: 1, SchemaVersionSeen: 1,
			EncID: ringIntentEncID}},
	},
	{
		row:   "ring batch refused: a count of zero",
		input: ringInput{Opcode: ringwire.OpRingBatch, Prologue: &ringIntentPrologue, Ops: []ringwire.Op{}},
	},
	{
		row: "ring batch refused: a read class",
		input: ringInput{Opcode: ringwire.OpRingBatch, Prologue: &ringIntentPrologue, Ops: []ringwire.Op{{
			Class: ringwire.RingClassGet, BucketID: ringIntentBucketID, DeclVersion: 1, SchemaVersionSeen: 1,
			EncID: ringIntentEncID}}},
	},
	{
		row: "ring admin refused: an alter with nothing in it",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminAlterBucket, Database: "app", Bucket: "User",
			Add: []ringwire.RingAdminField{}, Drop: []string{}}},
	},
	{
		row: "ring admin refused: an alter without its drop list",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminAlterBucket, Database: "app", Bucket: "User",
			Add: []ringwire.RingAdminField{{Name: "Email", Type: "string"}}}},
	},
	{
		row: "ring admin refused: an extra member",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminCreateDatabase, Name: "app", Database: "x"}},
	},
	{
		row: "ring admin refused: an unknown command",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: "no_such_command", Name: "app"}},
	},
	{
		row: "ring admin refused: a seeding retry without its slot",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminSeedingRetry, Database: "app"}},
	},
	{
		row: "ring admin refused: a seeding slot past the last",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminSeedingForget, Database: "app", Slot: ptrInt32(8192)}},
	},
	{
		row: "ring admin refused: a seeding status slot without a database",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminSeedingStatus, Slot: ptrInt32(5)}},
	},
	{
		row: "ring admin refused: a join without its address",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminJoin, NodeID: "node-b"}},
	},
	{
		row: "ring admin refused: a join address with port 0",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminJoin, NodeID: "node-b", DataAddr: "node-b.example:0"}},
	},
	{
		row: "ring admin refused: a promote with an address",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminPromote, NodeID: "node-b", DataAddr: "node-b.example:4433"}},
	},
	{
		row: "ring admin refused: a replace_node that is a witness",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433", Witness: true}},
	},
	{
		row: "ring admin refused: a join_token that lasts a week",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminJoinToken, TTLSeconds: 604800}},
	},
	{
		row: "ring admin refused: a join_token that both lists and revokes",
		input: ringInput{Opcode: ringwire.OpRingAdmin, Admin: &ringwire.RingAdminRequest{
			Cmd: ringwire.AdminJoinToken, List: true, Revoke: "3b1f0c9e2d7a6b5c"}},
	},
	{
		row: "ring get-many refused: expand on a key",
		input: ringInput{Opcode: ringwire.OpRingGetMany, Prologue: &ringIntentPrologue, Reads: []ringwire.RingRead{{
			Class: ringwire.RingClassGet, BucketID: ringIntentBucketID, DeclVersion: 1, SchemaVersionSeen: 1,
			EncID:   ringIntentEncID,
			Options: ringwire.RingReadOptions{Expand: []ringwire.RingExpandSpec{{Field: "Author"}}}}}},
	},
}

// currentRingInputs builds the file's content from the committed vectors.
func currentRingInputs(vectorsPath string) (ringInputsFile, error) {
	committed, err := os.ReadFile(vectorsPath)
	if err != nil {
		return ringInputsFile{}, fmt.Errorf("reading the vectors the requests come from: %w", err)
	}
	vectors, err := decodeVectorFile(committed)
	if err != nil {
		return ringInputsFile{}, err
	}
	intents, err := ringIntentIndex()
	if err != nil {
		return ringInputsFile{}, err
	}

	file := ringInputsFile{
		Format:  ringInputsFormat,
		License: "Apache-2.0",
		Source:  "v1.json",
		Notes: []string{
			"One row per ring request row of v1.json that ringvec encodes, in ringvec's input format (ring-py-node-drivers-design.md section 2b): each row's input encodes to exactly its payload_hex.",
			"Byte members are hex and end in _hex; a BSON document (filter, where) is canonical Extended JSON; a number is the wire member's width; an enum is the wire number, never a name; a missing member is the Go zero value, exactly as the codec defaults it.",
			"RING_TOPOLOGY (222) is absent: hoarddb-wire has no request codec for it, so neither ringvec nor a driver can form it. RING_REPLY (223) answers a request and is never one. CLUSTER_PROBE is node to node and no driver sends it.",
			"An intent is a request a typed API can form and hoarddb-wire refuses; refused.message is the codec's own text, which ringvec and decode-reply print unchanged. A server-canonical refusal is bytes no typed API can produce (a reordered member, a widened integer, a written default, an extra member, a truncated body or a trailing byte), so it carries no input. An undecodable_request is an exchange whose request the server refuses whole (a lying or truncated frame), which no typed API produces either. An awaiting_codec row is an exchange for a command this module does not encode yet: it is held and counted until the codec lands, and then it becomes an input.",
		},
	}
	held := map[string]int{heldServerCanonical: 0, heldUndecodableFrame: 0, heldNoRequestCodec: 0, heldNotARingRequest: 0, heldReplyOrError: 0, heldAwaitingCodec: 0}
	awaiting := make(map[string]bool, len(ringRowsAwaitingCodec))
	used := make(map[string]bool, len(intents))

	for _, vector := range vectors.Vectors {
		if vector.Group != ringGroup {
			continue
		}
		if vector.Request == nil {
			if vector.Kind != "refuse" {
				return ringInputsFile{}, fmt.Errorf("ring row %q carries no request and is not a refusal", vector.Name)
			}
			held[heldReplyOrError]++
			continue
		}
		opcode := int(vector.Request.Opcode)
		switch opcode {
		case ringwire.OpRingTopology:
			held[heldNoRequestCodec]++
			continue
		case opClusterProbe:
			held[heldNotARingRequest]++
			continue
		}
		payload, err := hex.DecodeString(vector.Request.PayloadHex)
		if err != nil {
			return ringInputsFile{}, fmt.Errorf("ring row %q: the payload is not hex: %w", vector.Name, err)
		}
		if vector.Kind == "refuse" {
			if intent, ok := intents[vector.Name]; ok {
				used[vector.Name] = true
				refusal, err := ringIntentRefusal(intent)
				if err != nil {
					return ringInputsFile{}, err
				}
				rendered, err := intent.input.jsonBytes()
				if err != nil {
					return ringInputsFile{}, fmt.Errorf("rendering the intent for %q: %w", vector.Name, err)
				}
				file.Intents = append(file.Intents, ringInputsIntent{
					Row: vector.Name, Opcode: opcode, OpcodeName: vector.Request.OpcodeName,
					PayloadHex: vector.Request.PayloadHex, Intent: rendered, Refused: refusal})
				continue
			}
			if _, err := decodeRingInput(opcode, payload); err == nil {
				return ringInputsFile{}, fmt.Errorf("ring refusal %q decodes, so its data is a request and belongs in the file's rows", vector.Name)
			}
			held[heldServerCanonical]++
			continue
		}
		input, err := decodeRingInput(opcode, payload)
		if _, listed := ringRowsAwaitingCodec[vector.Name]; listed {
			if err == nil {
				return ringInputsFile{}, fmt.Errorf("ring row %q now decodes, so its gap has landed: remove it from ringRowsAwaitingCodec", vector.Name)
			}
			awaiting[vector.Name] = true
			held[heldAwaitingCodec]++
			continue
		}
		if err != nil {
			// One exchange per frame the server refuses whole (a truncated or lying batch or
			// get-many) holds bytes no typed API can form: it is counted, not an input.
			if vector.Error == nil || vector.Error.Code != int(ringwire.CodeInvalidArgument) {
				return ringInputsFile{}, fmt.Errorf("ring row %q: %w", vector.Name, err)
			}
			held[heldUndecodableFrame]++
			continue
		}
		again, err := encodeRingInput(input)
		if err != nil {
			return ringInputsFile{}, fmt.Errorf("ring row %q: the decoded request does not encode: %w", vector.Name, err)
		}
		if !bytes.Equal(again, payload) {
			return ringInputsFile{}, fmt.Errorf("ring row %q encodes to %x and holds %x, so decoding and encoding it disagree", vector.Name, again, payload)
		}
		rendered, err := input.jsonBytes()
		if err != nil {
			return ringInputsFile{}, fmt.Errorf("rendering ring row %q: %w", vector.Name, err)
		}
		file.Rows = append(file.Rows, ringInputsRow{
			Row: vector.Name, Opcode: opcode, OpcodeName: vector.Request.OpcodeName,
			PayloadHex: vector.Request.PayloadHex, Input: rendered})
	}
	for name := range ringRowsAwaitingCodec {
		if !awaiting[name] {
			return ringInputsFile{}, fmt.Errorf("ring row %q is listed as awaiting a codec and is not an exchange of the vectors", name)
		}
	}
	for name := range intents {
		if !used[name] {
			return ringInputsFile{}, fmt.Errorf("ring-intent case %q is not a refuse row with a request in the vectors", name)
		}
	}
	if len(file.Rows) == 0 || len(file.Intents) == 0 {
		return ringInputsFile{}, fmt.Errorf("the vectors hold %d formable requests and %d formable refusals: both must be non-zero", len(file.Rows), len(file.Intents))
	}
	file.Counts = ringInputsCounts{Inputs: len(file.Rows), Intents: len(file.Intents), Held: held}
	return file, nil
}

// ringIntentIndex is the intent cases by row name, refusing a name written twice.
func ringIntentIndex() (map[string]ringInputCase, error) {
	index := make(map[string]ringInputCase, len(ringIntentCases))
	for _, intent := range ringIntentCases {
		if _, twice := index[intent.row]; twice {
			return nil, fmt.Errorf("ring-intent case %q is written twice", intent.row)
		}
		index[intent.row] = intent
	}
	return index, nil
}

// ringIntentRefusal proves that hoarddb-wire refuses one intent, and returns the refusal.
func ringIntentRefusal(intent ringInputCase) (ringInputsRefusal, error) {
	body, err := encodeRingInput(intent.input)
	if err == nil {
		return ringInputsRefusal{}, fmt.Errorf("the intent for %q encodes to %d bytes and the wire module must refuse it", intent.row, len(body))
	}
	var coded *ringwire.Error
	if !errors.As(err, &coded) {
		return ringInputsRefusal{}, fmt.Errorf("the intent for %q was refused by something other than the wire module: %w", intent.row, err)
	}
	return ringInputsRefusal{Code: int(coded.Code), Name: coded.Code.String(), Message: coded.Message}, nil
}

// encodeRingInputs is ring-inputs.json as bytes: indented and newline-terminated, so two
// generations compare byte for byte.
func encodeRingInputs(vectorsPath string) ([]byte, error) {
	file, err := currentRingInputs(vectorsPath)
	if err != nil {
		return nil, err
	}
	encoded, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encoding the ring inputs: %w", err)
	}
	return append(encoded, '\n'), nil
}

// writeRingInputs writes ring-inputs.json into outDir and returns its path.
func writeRingInputs(vectorsPath, outDir string) (string, error) {
	encoded, err := encodeRingInputs(vectorsPath)
	if err != nil {
		return "", err
	}
	target := filepath.Join(outDir, ringInputsFileName)
	if err := os.WriteFile(target, encoded, 0o644); err != nil {
		return "", fmt.Errorf("writing %s: %w", target, err)
	}
	return target, nil
}

// checkRingInputs compares the committed file at target with a fresh generation and names the
// command that fixes a difference.
func checkRingInputs(vectorsPath, target string) error {
	committed, err := os.ReadFile(target)
	if err != nil {
		return fmt.Errorf("reading the committed ring inputs: %w (regenerate with %s=1 go test ./cmd/ringconst -run RingInputs)", err, ringInputsUpdateVar)
	}
	current, err := encodeRingInputs(vectorsPath)
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, current) {
		return fmt.Errorf("%s does not match v1.json at this commit; regenerate it with %s=1 go test ./cmd/ringconst -run RingInputs and review the diff: a changed request is a change to every driver", target, ringInputsUpdateVar)
	}
	return nil
}

// ringJSONObject is one JSON object whose members keep the order they are added in, so the
// file reads in the order of design section 2b's table and two generations are equal.
type ringJSONObject []ringJSONMember

// ringJSONMember is one member of a ringJSONObject.
type ringJSONMember struct {
	name  string
	value any
}

// member adds one member and returns the object, so a chain reads as the document does.
func (object ringJSONObject) member(name string, value any) ringJSONObject {
	return append(object, ringJSONMember{name: name, value: value})
}

// memberWhen adds a member only when it is not the Go zero value, since a missing member takes
// its zero value in ringvec exactly as the codec defaults it.
func (object ringJSONObject) memberWhen(show bool, name string, value any) ringJSONObject {
	if !show {
		return object
	}
	return object.member(name, value)
}

// hexMember adds a byte member as lowercase hex, or nothing when it is empty.
func (object ringJSONObject) hexMember(name string, raw []byte) ringJSONObject {
	if len(raw) == 0 {
		return object
	}
	return object.member(name, hex.EncodeToString(raw))
}

// MarshalJSON writes the members in the order they were added.
func (object ringJSONObject) MarshalJSON() ([]byte, error) {
	var encoded bytes.Buffer
	encoded.WriteByte('{')
	for index, member := range object {
		if index > 0 {
			encoded.WriteByte(',')
		}
		name, err := json.Marshal(member.name)
		if err != nil {
			return nil, fmt.Errorf("encoding the member name %q: %w", member.name, err)
		}
		encoded.Write(name)
		encoded.WriteByte(':')
		value, err := json.Marshal(member.value)
		if err != nil {
			return nil, fmt.Errorf("encoding the member %q: %w", member.name, err)
		}
		encoded.Write(value)
	}
	encoded.WriteByte('}')
	return encoded.Bytes(), nil
}

// jsonBytes renders one request as data, in the members of the form its opcode names.
func (input ringInput) jsonBytes() (json.RawMessage, error) {
	object := ringJSONObject{}.member("opcode", input.Opcode)
	switch input.Opcode {
	case ringwire.OpRingList:
		list, err := ringListJSON(*input.List)
		if err != nil {
			return nil, err
		}
		object = object.member("list", list)
	case ringwire.OpRingCount:
		count, err := ringCountJSON(*input.Count)
		if err != nil {
			return nil, err
		}
		object = object.member("count", count)
	case ringwire.OpRingKeyed:
		if input.Read == nil && input.Write == nil {
			return nil, errors.New("a RING_KEYED input carries a read or a write and this one carries neither")
		}
		object = object.member("prologue", prologueJSON(prologueOf(input.Prologue)))
		if input.Read != nil {
			read, err := ringReadJSON(*input.Read)
			if err != nil {
				return nil, err
			}
			object = object.member("read", read)
		} else {
			object = object.member("write", ringWriteJSON(*input.Write))
		}
	case ringwire.OpRingAdmin:
		object = object.member("admin", ringAdminJSON(*input.Admin))
	case ringwire.OpRingBatch:
		object = object.member("prologue", prologueJSON(prologueOf(input.Prologue))).member("ops", ringOpsJSON(input.Ops))
	case ringwire.OpRingGetMany:
		reads, err := ringReadsJSON(input.Reads)
		if err != nil {
			return nil, err
		}
		object = object.member("prologue", prologueJSON(prologueOf(input.Prologue))).member("reads", reads)
	default:
		return nil, fmt.Errorf("opcode %d is not a request ringvec encodes", input.Opcode)
	}
	encoded, err := json.Marshal(object)
	if err != nil {
		return nil, fmt.Errorf("encoding the request of opcode %d: %w", input.Opcode, err)
	}
	return encoded, nil
}

// prologueJSON is a client prologue: every member, since the bytes carry all three.
func prologueJSON(prologue ringwire.RingPrologue) ringJSONObject {
	return ringJSONObject{}.
		member("epoch", prologue.Epoch).
		member("state_seq", prologue.StateSeq).
		member("deadline_ms", prologue.DeadlineMs)
}

// ringListJSON is a RING_LIST, its options at the top level as its document carries them.
func ringListJSON(list ringwire.RingListRequest) (ringJSONObject, error) {
	object := ringJSONObject{}.member("database", list.Database).member("bucket", list.Bucket)
	filter, err := documentJSON(list.Filter)
	if err != nil {
		return ringJSONObject{}, fmt.Errorf("the filter of %s.%s: %w", list.Database, list.Bucket, err)
	}
	object = object.memberWhen(filter != nil, "filter", filter)
	if list.Fields != nil {
		object = object.member("fields", list.Fields)
	}
	if len(list.Sort) > 0 {
		sort := make([]ringJSONObject, len(list.Sort))
		for index, key := range list.Sort {
			sort[index] = ringJSONObject{}.member(key.Field, key.Direction)
		}
		object = object.member("sort", sort)
	}
	if object, err = byJSON(object, list.By, list.Range); err != nil {
		return ringJSONObject{}, fmt.Errorf("the range of %s.%s: %w", list.Database, list.Bucket, err)
	}
	object = object.memberWhen(list.Reverse, "reverse", true)
	object = object.memberWhen(list.Limit != nil, "limit", list.Limit)
	object = object.hexMember("cursor_hex", list.Cursor)
	object = object.memberWhen(list.Epoch != 0, "epoch", list.Epoch)
	object = object.memberWhen(list.Options.Local, "local", true)
	expand, err := ringExpandsJSON(list.Options.Expand)
	if err != nil {
		return ringJSONObject{}, err
	}
	if len(expand) > 0 {
		object = object.member("expand", expand)
	}
	if list.Options.Pinned() {
		object = object.member("snapshot_hex", hex.EncodeToString(list.Options.Snapshot[:]))
	}
	return object, nil
}

// ringCountJSON is a RING_COUNT.
func ringCountJSON(count ringwire.RingCountRequest) (ringJSONObject, error) {
	object := ringJSONObject{}.member("database", count.Database).member("bucket", count.Bucket)
	filter, err := documentJSON(count.Filter)
	if err != nil {
		return ringJSONObject{}, fmt.Errorf("the filter of %s.%s: %w", count.Database, count.Bucket, err)
	}
	if object, err = byJSON(object.memberWhen(filter != nil, "filter", filter), count.By, count.Range); err != nil {
		return ringJSONObject{}, fmt.Errorf("the range of %s.%s: %w", count.Database, count.Bucket, err)
	}
	return object, nil
}

// byJSON adds the index a list or a count reads and its range, as the request's document carries them.
func byJSON(object ringJSONObject, by string, bound *ringwire.RangeBound) (ringJSONObject, error) {
	object = object.memberWhen(by != "", "by", by)
	if bound == nil {
		return object, nil
	}
	ends := bson.D{}
	if !bound.From.IsZero() {
		ends = append(ends, bson.E{Key: "from", Value: bound.From})
	}
	if !bound.To.IsZero() {
		ends = append(ends, bson.E{Key: "to", Value: bound.To})
	}
	if bound.Prefix != "" {
		ends = append(ends, bson.E{Key: "prefix", Value: bound.Prefix})
	}
	raw, err := bson.Marshal(bson.D{{Key: bound.Field, Value: ends}})
	if err != nil {
		return ringJSONObject{}, err
	}
	document, err := documentJSON(raw)
	if err != nil {
		return ringJSONObject{}, err
	}
	return object.member("range", document), nil
}

// ringReadJSON is one RING_KEYED read or RING_GET_MANY key.
func ringReadJSON(read ringwire.RingRead) (ringJSONObject, error) {
	object := ringJSONObject{}.member("class", read.Class)
	object = object.memberWhen(read.BucketID != 0, "bucket_id", read.BucketID)
	object = object.memberWhen(read.DeclVersion != 0, "decl_version", read.DeclVersion)
	object = object.memberWhen(read.SchemaVersionSeen != 0, "schema_seen", read.SchemaVersionSeen)
	object = object.hexMember("id_hex", read.EncID)
	object = object.memberWhen(read.FieldID != 0, "field_id", read.FieldID)
	object = object.memberWhen(read.Limit != 0, "limit", read.Limit)
	object = object.hexMember("after_hex", read.After)
	if read.Lease != ([16]byte{}) {
		object = object.member("lease_hex", hex.EncodeToString(read.Lease[:]))
	}
	object = object.memberWhen(read.Key != "", "key", read.Key)
	if read.Fields != nil {
		object = object.member("fields", read.Fields)
	}
	if read.Nearest != nil {
		nearest, err := ringNearestJSON(*read.Nearest)
		if err != nil {
			return ringJSONObject{}, err
		}
		object = object.member("nearest", nearest)
	}
	if read.Aggregate != nil {
		aggregate, err := ringAggregateJSON(*read.Aggregate)
		if err != nil {
			return ringJSONObject{}, err
		}
		object = object.member("aggregate", aggregate)
	}
	if !read.Options.Empty() {
		options, err := ringOptionsJSON(read.Options)
		if err != nil {
			return ringJSONObject{}, err
		}
		object = object.member("options", options)
	}
	return object, nil
}

// ringWriteJSON is one RING_KEYED write or RING_BATCH operation.
func ringWriteJSON(op ringwire.Op) ringJSONObject {
	object := ringJSONObject{}.member("class", op.Class)
	object = object.memberWhen(op.BucketID != 0, "bucket_id", op.BucketID)
	object = object.memberWhen(op.DeclVersion != 0, "decl_version", op.DeclVersion)
	object = object.memberWhen(op.SchemaVersionSeen != 0, "schema_seen", op.SchemaVersionSeen)
	object = object.hexMember("id_hex", op.EncID)
	object = object.hexMember("id_value_hex", op.IDValue)
	if op.Fields != nil {
		object = object.member("fields", ringFieldOpsJSON(op.Fields))
	}
	object = object.memberWhen(op.Count != 0, "count", op.Count)
	object = object.memberWhen(op.Now != 0, "now", op.Now)
	object = object.memberWhen(op.Until != 0, "until", op.Until)
	if op.Nonce != ([16]byte{}) {
		object = object.member("nonce_hex", hex.EncodeToString(op.Nonce[:]))
	}
	if op.LeaseID != ([16]byte{}) {
		object = object.member("lease_hex", hex.EncodeToString(op.LeaseID[:]))
	}
	if op.Guard != nil {
		object = object.member("guard", ringGuardJSON(op.Guard))
	}
	object = object.memberWhen(op.Return != 0, "return", op.Return)
	return object
}

// ringOpsJSON is the operation list of a batch.
func ringOpsJSON(ops []ringwire.Op) []ringJSONObject {
	rendered := make([]ringJSONObject, len(ops))
	for index, op := range ops {
		rendered[index] = ringWriteJSON(op)
	}
	return rendered
}

// ringReadsJSON is the key list of a get-many.
func ringReadsJSON(reads []ringwire.RingRead) ([]ringJSONObject, error) {
	rendered := make([]ringJSONObject, len(reads))
	for index, read := range reads {
		object, err := ringReadJSON(read)
		if err != nil {
			return nil, fmt.Errorf("read %d of %d: %w", index, len(reads), err)
		}
		rendered[index] = object
	}
	return rendered, nil
}

// ringFieldOpsJSON is the field list of a write.
func ringFieldOpsJSON(fields []ringwire.FieldOp) []ringJSONObject {
	rendered := make([]ringJSONObject, len(fields))
	for index, field := range fields {
		object := ringJSONObject{}.member("id", field.FieldID)
		object = object.memberWhen(field.OpCode != 0, "op", field.OpCode)
		object = object.memberWhen(field.Verb != 0, "verb", field.Verb)
		object = object.hexMember("value_hex", field.Value)
		rendered[index] = object
	}
	return rendered
}

// ringGuardJSON is the guard list of an update or a delete.
func ringGuardJSON(guard []ringwire.GuardTerm) []ringJSONObject {
	rendered := make([]ringJSONObject, len(guard))
	for index, term := range guard {
		rendered[index] = ringJSONObject{}.member("id", term.FieldID).hexMember("value_hex", term.Value)
	}
	return rendered
}

// ringNearestJSON is the query of a nearest, with the filter of the bucket form.
func ringNearestJSON(nearest ringwire.RingNearest) (ringJSONObject, error) {
	filter, err := documentJSON(nearest.Filter)
	if err != nil {
		return ringJSONObject{}, fmt.Errorf("the filter of a bucket-wide nearest: %w", err)
	}
	object := ringJSONObject{}.
		member("metric", nearest.Metric).
		member("k", nearest.K).
		member("field", nearest.Field).
		hexMember("vector_hex", nearest.Vector)
	return object.memberWhen(filter != nil, "filter", filter), nil
}

// ringAggregateJSON is the aggregate an aggregate read names, with the filter of a bucket kind.
func ringAggregateJSON(aggregate ringwire.RingAggregateRead) (ringJSONObject, error) {
	filter, err := documentJSON(aggregate.Filter)
	if err != nil {
		return ringJSONObject{}, fmt.Errorf("the filter of an aggregate read of kind %d: %w", aggregate.Kind, err)
	}
	object := ringJSONObject{}.member("kind", aggregate.Kind).member("field", aggregate.Field).member("by", aggregate.By)
	return object.memberWhen(filter != nil, "filter", filter), nil
}

// ringOptionsJSON is a keyed read's options trailer.
func ringOptionsJSON(options ringwire.RingReadOptions) (ringJSONObject, error) {
	object := ringJSONObject{}.memberWhen(options.Local, "local", true)
	expand, err := ringExpandsJSON(options.Expand)
	if err != nil {
		return ringJSONObject{}, err
	}
	if len(expand) > 0 {
		object = object.member("expand", expand)
	}
	if options.Pinned() {
		object = object.member("snapshot_hex", hex.EncodeToString(options.Snapshot[:]))
	}
	return object, nil
}

// ringExpandsJSON is an expand list.
func ringExpandsJSON(specs []ringwire.RingExpandSpec) ([]ringJSONObject, error) {
	rendered := make([]ringJSONObject, len(specs))
	for index, spec := range specs {
		object := ringJSONObject{}.member("field", spec.Field)
		object = object.memberWhen(spec.Database != "", "database", spec.Database)
		object = object.memberWhen(spec.Bucket != "", "bucket", spec.Bucket)
		if spec.Fields != nil {
			object = object.member("fields", spec.Fields)
		}
		where, err := documentJSON(spec.Where)
		if err != nil {
			return nil, fmt.Errorf("the where of expand %d: %w", index, err)
		}
		object = object.memberWhen(where != nil, "where", where)
		rendered[index] = object
	}
	return rendered, nil
}

// ringAdminJSON is a RING_ADMIN command: cmd and the members of that command, as
// clients/wire/ringadmin.go's table holds them.
func ringAdminJSON(admin ringwire.RingAdminRequest) ringJSONObject {
	object := ringJSONObject{}.member("cmd", admin.Cmd)
	object = object.memberWhen(admin.Database != "", "database", admin.Database)
	object = object.memberWhen(admin.Name != "", "name", admin.Name)
	object = object.memberWhen(admin.Bucket != "", "bucket", admin.Bucket)
	object = object.memberWhen(admin.RF != nil, "rf", admin.RF)
	object = object.memberWhen(admin.Storage != "", "storage", admin.Storage)
	object = object.memberWhen(admin.Durability != "", "durability", admin.Durability)
	object = object.memberWhen(admin.Encryption, "encryption", admin.Encryption)
	if admin.Fields != nil {
		object = object.member("fields", ringAdminFieldsJSON(admin.Fields))
	}
	if len(admin.Indexes) > 0 {
		object = object.member("indexes", ringAdminIndexesJSON(admin.Indexes))
	}
	if len(admin.Aggregates) > 0 {
		aggregates := make([]ringJSONObject, len(admin.Aggregates))
		for index, aggregate := range admin.Aggregates {
			aggregates[index] = ringJSONObject{}.member("store", aggregate.Store).member("kind", aggregate.Kind).
				member("field", aggregate.Field).member("by", aggregate.By)
		}
		object = object.member("aggregates", aggregates)
	}
	if admin.Add != nil {
		object = object.member("add", ringAdminFieldsJSON(admin.Add))
	}
	if admin.Drop != nil {
		object = object.member("drop", admin.Drop)
	}
	object = object.memberWhen(len(admin.DropIndexes) > 0, "drop_indexes", admin.DropIndexes)
	if len(admin.AddIndex) > 0 {
		asked := make([]ringJSONObject, len(admin.AddIndex))
		for position, field := range admin.AddIndex {
			asked[position] = ringJSONObject{}.member("field", field.Field).memberWhen(field.Unique, "unique", true)
		}
		object = object.member("add_index", asked)
	}
	if admin.Kinds != nil {
		kinds := make([]ringJSONObject, len(admin.Kinds))
		for position, kind := range admin.Kinds {
			kinds[position] = ringJSONObject{}.member("bucket", kind.Bucket).member("components", ringIndexComponentsJSON(kind.Components))
		}
		object = object.member("kinds", kinds)
	}
	object = object.memberWhen(admin.ExpireField != "", "expire_field", admin.ExpireField)
	object = object.memberWhen(admin.ExpirePaths != nil, "expire_paths", admin.ExpirePaths)
	object = object.memberWhen(admin.DropExpire, "drop_expire", true)
	object = object.memberWhen(admin.Slot != nil, "slot", admin.Slot)
	object = object.memberWhen(admin.Anyway, "anyway", true)
	object = object.memberWhen(admin.Confirm != "", "confirm", admin.Confirm)
	object = object.memberWhen(admin.ExpectBucketID != 0, "expect_bucket_id", admin.ExpectBucketID)
	object = object.memberWhen(admin.To != 0, "to", admin.To)
	object = object.hexMember("snapshot_hex", admin.Snapshot)
	if admin.Databases != nil {
		object = object.member("databases", admin.Databases)
	}
	set := map[string]any{}
	for key, value := range admin.ClusterSet {
		set[key] = value
	}
	if admin.StaleReads != nil {
		set["stale_reads"] = *admin.StaleReads
	}
	if len(set) > 0 {
		setting := ringJSONObject{}
		for _, key := range ringwire.ClusterSettingNames() {
			if value, present := set[key]; present {
				setting = setting.member(key, value)
			}
		}
		object = object.member("set", setting)
	}
	if len(admin.ClusterReset) > 0 {
		object = object.member("reset", admin.ClusterReset)
	}
	object = object.memberWhen(admin.Limit != nil, "limit", admin.Limit)
	object = object.hexMember("cursor_hex", admin.Cursor)
	object = object.memberWhen(admin.NodeID != "", "node_id", admin.NodeID)
	object = object.memberWhen(admin.DataAddr != "", "data_addr", admin.DataAddr)
	object = object.memberWhen(admin.Witness, "witness", true)
	object = object.memberWhen(admin.AcceptLoss, "accept_loss", true)
	object = object.memberWhen(admin.KeyID != "", "key_id", admin.KeyID)
	object = object.memberWhen(admin.Cancel, "cancel", true)
	object = object.memberWhen(admin.TTLSeconds != 0, "ttl_seconds", admin.TTLSeconds)
	object = object.memberWhen(admin.List, "list", true)
	object = object.memberWhen(admin.Revoke != "", "revoke", admin.Revoke)
	if admin.User != nil {
		object = object.member("user", ringUserJSON(*admin.User))
	}
	return object
}

// ringUserJSON is the members of a user command: a pointer member is shown when it is set (an alter's enabled
// false and an empty role list are values, not absences), the credential's byte members as hex.
func ringUserJSON(user ringwire.RingUserRequest) ringJSONObject {
	object := ringJSONObject{}.member("name", user.Name)
	object = object.memberWhen(user.ExpectSeq != nil, "expect_seq", user.ExpectSeq)
	object = object.memberWhen(user.ExpectDropSeq != 0, "expect_drop_seq", user.ExpectDropSeq)
	if credential := user.Credential; credential != nil {
		object = object.member("credential", ringJSONObject{}.member("algo", credential.Algo).hexMember("salt_hex", credential.Salt).
			hexMember("stored_key_hex", credential.StoredKey).hexMember("server_key_hex", credential.ServerKey).member("memory", credential.Memory).member("iterations", credential.Iterations).
			member("parallelism", credential.Parallelism))
	}
	object = object.memberWhen(user.Enabled != nil, "enabled", user.Enabled)
	if user.Roles != nil {
		grants := make([]ringJSONObject, len(*user.Roles))
		for index, grant := range *user.Roles {
			grants[index] = ringJSONObject{}.member("role", grant.Role).member("db", grant.DB)
		}
		object = object.member("roles", grants)
	}
	object = object.memberWhen(user.Grant.Role != "", "role", user.Grant.Role)
	return object.memberWhen(user.Grant.DB != "", "db", user.Grant.DB)
}

// ringAdminFieldsJSON is a declared field list of a create_bucket or an alter_bucket.
func ringAdminFieldsJSON(fields []ringwire.RingAdminField) []ringJSONObject {
	rendered := make([]ringJSONObject, len(fields))
	for index, field := range fields {
		object := ringJSONObject{}.member("name", field.Name).member("type", field.Type)
		object = object.memberWhen(field.Index != "", "index", field.Index)
		object = object.memberWhen(field.Of != "", "of", field.Of)
		rendered[index] = object
	}
	return rendered
}

// ringAdminIndexesJSON is the ordered indexes of a create_bucket or an alter_bucket.
func ringAdminIndexesJSON(indexes []ringwire.RingAdminIndex) []ringJSONObject {
	rendered := make([]ringJSONObject, len(indexes))
	for position, index := range indexes {
		rendered[position] = ringJSONObject{}.member("name", index.Name).member("components", ringIndexComponentsJSON(index.Components))
	}
	return rendered
}

// ringIndexComponentsJSON is the fields of an ordered index or of one kind of a global index.
func ringIndexComponentsJSON(components []ringwire.RingAdminIndexComponent) []ringJSONObject {
	rendered := make([]ringJSONObject, len(components))
	for place, component := range components {
		rendered[place] = ringJSONObject{}.member("field", component.Field).memberWhen(component.Desc, "desc", true)
	}
	return rendered
}

// documentJSON is one BSON document as canonical Extended JSON, or nil when the member was
// absent. Canonical keeps every value's width (an int32 stays $numberInt), so ringvec's
// relaxed read of it writes the same bytes back.
func documentJSON(raw []byte) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	return extendedJSON(raw)
}
