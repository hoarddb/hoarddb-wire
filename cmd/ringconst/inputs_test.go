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

// The gate of slice X6 of the Python and Node.js ring drivers
// (ring-py-node-drivers-build.md section 2).
// clients/testdata/driver-vectors/ring-inputs.json holds every ring request of v1.json as
// data, in ringvec's input format (ring-py-node-drivers-design.md section 2b): a row's
// `input` encodes, through ringvec, to exactly the row's payload_hex, so a driver's test row
// and a `ringvec encode` invocation hold the same data. A refuse row's payload does not
// decode, so a formable one carries an `intent`, which the wire module refuses; the rest are
// counted by kind.
//
// The file shapes are restated here rather than taken from the generator, the way
// ring_constants_test.go restates its file: a member the generator renames is a member every
// driver's reader would miss.
//
// Regenerate the committed file with:
//
//	HOARDDB_RING_INPUTS_UPDATE=1 go test ./cmd/ringconst -run RingInputs

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

const (
	// ringInputsDir is the driver-vectors directory; the file in it is this slice's.
	ringInputsDir = "../../testdata/driver-vectors"
	// ringInputsCommittedPath is the file this slice adds, beside v1.json.
	ringInputsCommittedPath = ringInputsDir + "/" + ringInputsFileName
	// ringInputsRegenEnv is the switch the command above sets.
	ringInputsRegenEnv = "HOARDDB_RING_INPUTS_UPDATE"
	// ringvecMainPath is the oracle's one source file. A package main cannot be imported,
	// so the test builds it and runs `ringvec encode`, which is the end-to-end proof the
	// card asks for: the emitted request is the tool's own input, not a second reading of it.
	ringvecMainPath = "../ringvec/main.go"
	// ringvecBinaryEnv names a binary to use instead of building one (RINGVEC_BIN), the
	// switch slice 20's driver tests use.
	ringvecBinaryEnv = "RINGVEC_BIN"
)

// committedRingInputs is ring-inputs.json as this test reads it.
type committedRingInputs struct {
	Format  string   `json:"format"`
	License string   `json:"license"`
	Source  string   `json:"source"`
	Notes   []string `json:"notes"`
	Counts  struct {
		Inputs  int            `json:"inputs"`
		Intents int            `json:"intents"`
		Held    map[string]int `json:"held"`
	} `json:"counts"`
	Rows []struct {
		Row        string          `json:"row"`
		Opcode     int             `json:"opcode"`
		OpcodeName string          `json:"opcode_name"`
		PayloadHex string          `json:"payload_hex"`
		Input      json.RawMessage `json:"input"`
	} `json:"rows"`
	Intents []struct {
		Row        string          `json:"row"`
		Opcode     int             `json:"opcode"`
		OpcodeName string          `json:"opcode_name"`
		PayloadHex string          `json:"payload_hex"`
		Intent     json.RawMessage `json:"intent"`
		Refused    struct {
			Code    int    `json:"code"`
			Name    string `json:"name"`
			Message string `json:"message"`
		} `json:"refused"`
	} `json:"intents"`
}

// ringFormNames names the six request opcodes ringvec encodes, in the file's order.
var ringFormNames = []struct {
	opcode int
	name   string
}{
	{ringwire.OpRingList, "RING_LIST"},
	{ringwire.OpRingCount, "RING_COUNT"},
	{ringwire.OpRingKeyed, "RING_KEYED"},
	{ringwire.OpRingAdmin, "RING_ADMIN"},
	{ringwire.OpRingBatch, "RING_BATCH"},
	{ringwire.OpRingGetMany, "RING_GET_MANY"},
}

// TestRingInputsAreCurrent regenerates the file in memory and holds the committed copy to it.
// Regeneration also proves, in the generator, that every intent is refused by hoarddb-wire
// and that no held refuse payload decodes, so this one test runs that proof on every gate.
// It is declared first so that the update command writes before the other two tests read.
func TestRingInputsAreCurrent(t *testing.T) {
	skipPublishedTree(t)
	if os.Getenv(ringInputsRegenEnv) == "1" {
		written, err := writeRingInputs(committedVectorsPath, ringInputsDir)
		if err != nil {
			t.Fatalf("writing %s: %v", ringInputsCommittedPath, err)
		}
		t.Logf("wrote %s", written)
	}
	if err := checkRingInputs(committedVectorsPath, ringInputsCommittedPath); err != nil {
		t.Fatal(err)
	}
}

// TestRingInputsReencodeToTheirRows feeds every emitted request to `ringvec encode` and holds
// the payload to the vector row's own bytes. The expected bytes are read from v1.json at run
// time and never transcribed here, so a changed row fails this test instead of leaving it
// green; every form ringvec encodes has at least one row.
func TestRingInputsReencodeToTheirRows(t *testing.T) {
	file := readCommittedRingInputs(t)
	rows := ringVectorsByName(t)
	binary := buildRingvec(t)

	seen := make(map[int]int)
	for _, row := range file.Rows {
		vector, ok := rows[row.Row]
		if !ok || vector.Request == nil {
			t.Errorf("%s names row %q, which %s does not hold with a request", row.Row, row.Row, committedVectorsPath)
			continue
		}
		if int(vector.Request.Opcode) != row.Opcode || vector.Request.PayloadHex != row.PayloadHex {
			t.Errorf("%s carries opcode %d and payload %s; v1.json's row carries opcode %d and payload %s",
				row.Row, row.Opcode, row.PayloadHex, vector.Request.Opcode, vector.Request.PayloadHex)
			continue
		}
		seen[row.Opcode]++
		got, stderr, err := runRingvec(t, binary, row.Input)
		if err != nil {
			t.Errorf("%s: ringvec refused the emitted request: %v\n%s", row.Row, err, stderr)
			continue
		}
		if got != row.PayloadHex {
			t.Errorf("%s encoded\n got %s\nwant %s (the row's payload_hex)", row.Row, got, row.PayloadHex)
		}
	}
	if len(file.Rows) != file.Counts.Inputs {
		t.Errorf("the file holds %d rows and its counts say %d inputs", len(file.Rows), file.Counts.Inputs)
	}
	for _, form := range ringFormNames {
		if seen[form.opcode] == 0 {
			t.Errorf("no row is a %s request: every form ringvec encodes has a row", form.name)
		}
	}
}

// TestEveryFormableRefuseRowHasAnIntentThatTheWireModuleRefuses holds a formable refuse row
// to its intent: ringvec, which is the codec, refuses the same request data with the message
// the generator recorded from hoarddb-wire (design F7). It also holds the file's counts to
// v1.json, so a refuse row added there is classified instead of dropping out of the file.
func TestEveryFormableRefuseRowHasAnIntentThatTheWireModuleRefuses(t *testing.T) {
	file := readCommittedRingInputs(t)
	vectors := ringRows(t)
	binary := buildRingvec(t)

	intents := make(map[string]bool, len(file.Intents))
	for _, intent := range file.Intents {
		if intents[intent.Row] {
			t.Errorf("%s carries two intents", intent.Row)
			continue
		}
		intents[intent.Row] = true
		vector, ok := ringVectorByName(vectors, intent.Row)
		if !ok || vector.Kind != "refuse" || vector.Request == nil {
			t.Errorf("%s names %q, which v1.json does not hold as a refuse row with a request", intent.Row, intent.Row)
			continue
		}
		if vector.Refuse == nil || vector.Refuse.Direction != "request" {
			t.Errorf("%s: v1.json's row is refused in direction %v, and an intent is a request a driver's encoder forms", intent.Row, vector.Refuse)
		}
		if int(vector.Request.Opcode) != intent.Opcode || vector.Request.PayloadHex != intent.PayloadHex {
			t.Errorf("%s carries opcode %d and payload %s; v1.json's row carries opcode %d and payload %s",
				intent.Row, intent.Opcode, intent.PayloadHex, vector.Request.Opcode, vector.Request.PayloadHex)
			continue
		}
		payload, err := hex.DecodeString(intent.PayloadHex)
		if err != nil {
			t.Errorf("%s: the payload is not hex: %v", intent.Row, err)
			continue
		}
		// A payload that decodes is an input, not a refusal: its data belongs in rows.
		if err := decodeRingPayload(intent.Opcode, payload); err == nil {
			t.Errorf("%s: the row's payload decodes, so its data belongs in the file's rows and not in an intent", intent.Row)
		}
		if intent.Refused.Code != int(ringwire.CodeInvalidArgument) || intent.Refused.Name != ringwire.CodeInvalidArgument.String() {
			t.Errorf("%s: the refusal is %d %s and every intent is refused as %d %s",
				intent.Row, intent.Refused.Code, intent.Refused.Name, ringwire.CodeInvalidArgument, ringwire.CodeInvalidArgument)
		}
		_, stderr, err := runRingvec(t, binary, intent.Intent)
		if err == nil {
			t.Errorf("%s: ringvec encoded the intent, and the wire module must refuse it", intent.Row)
			continue
		}
		want := "ringvec: " + intent.Refused.Message + "\n"
		if stderr != want {
			t.Errorf("%s: refused with\n %q\nwant %q (the message the generator recorded from hoarddb-wire)", intent.Row, stderr, want)
		}
	}

	want := ringInputCountsOf(t, vectors, intents)
	if len(file.Intents) != file.Counts.Intents || len(file.Intents) != want.intents {
		t.Errorf("the file holds %d intents, its counts say %d and v1.json has %d formable refuse rows",
			len(file.Intents), file.Counts.Intents, want.intents)
	}
	if len(file.Rows) != want.inputs {
		t.Errorf("the file holds %d rows and v1.json has %d ring requests ringvec encodes", len(file.Rows), want.inputs)
	}
	for _, kind := range []struct {
		member string
		count  int
	}{
		{"server_canonical", want.serverCanonical},
		{"undecodable_request", want.undecodable},
		{"no_request_codec", want.noRequestCodec},
		{"not_a_ring_request", want.notARingRequest},
		{"reply_or_error_direction", want.replyOrError},
		{"awaiting_codec", want.awaitingCodec},
	} {
		if got := file.Counts.Held[kind.member]; got != kind.count {
			t.Errorf("the file's held %q is %d and v1.json has %d rows of that kind", kind.member, got, kind.count)
		}
	}
	if total := want.inputs + file.Counts.Intents + want.serverCanonical + want.undecodable + want.noRequestCodec + want.notARingRequest + want.replyOrError + want.awaitingCodec; total != len(vectors) {
		t.Errorf("the classes add up to %d and v1.json holds %d ring rows", total, len(vectors))
	}
}

// ringInputCounts are the counts this test recomputes from v1.json and the file's intents.
type ringInputCounts struct {
	inputs, intents, serverCanonical, undecodable, noRequestCodec, notARingRequest, replyOrError, awaitingCodec int
}

// ringInputCountsOf classifies every ring row of v1.json: a request ringvec can encode, a
// formable refusal with an intent, a refusal no typed API can form, an exchange whose
// request the server refuses whole, a row with no request codec, a frame that is not a ring
// request, or a reply or error payload.
func ringInputCountsOf(t *testing.T, vectors []vector, intents map[string]bool) ringInputCounts {
	t.Helper()
	var counts ringInputCounts
	for _, vector := range vectors {
		if vector.Request == nil {
			if vector.Kind != "refuse" {
				t.Errorf("ring row %q carries no request and is not a refusal", vector.Name)
				continue
			}
			counts.replyOrError++
			if vector.Refuse != nil && vector.Refuse.Direction == "request" {
				t.Errorf("ring refusal %q is a request refusal and carries no request", vector.Name)
			}
			continue
		}
		switch int(vector.Request.Opcode) {
		case ringwire.OpRingTopology:
			counts.noRequestCodec++
		case opClusterProbe:
			counts.notARingRequest++
		default:
			switch {
			case vector.Kind == "refuse" && intents[vector.Name]:
				counts.intents++
			case vector.Kind == "refuse":
				counts.serverCanonical++
			default:
				payload, err := hex.DecodeString(vector.Request.PayloadHex)
				if err != nil {
					t.Errorf("ring row %q: the payload is not hex: %v", vector.Name, err)
					continue
				}
				if _, listed := ringRowsAwaitingCodec[vector.Name]; listed {
					counts.awaitingCodec++
					continue
				}
				if decodeRingPayload(int(vector.Request.Opcode), payload) != nil {
					counts.undecodable++
					continue
				}
				counts.inputs++
			}
		}
	}
	return counts
}

// decodeRingPayload runs the wire module's decoder for one request opcode, so a test can say
// whether a payload decodes without asking the generator.
func decodeRingPayload(opcode int, payload []byte) error {
	var err error
	switch opcode {
	case ringwire.OpRingList:
		_, err = ringwire.DecodeRingList(payload)
	case ringwire.OpRingCount:
		_, err = ringwire.DecodeRingCount(payload)
	case ringwire.OpRingKeyed:
		_, err = ringwire.DecodeRingKeyed(payload)
	case ringwire.OpRingAdmin:
		_, err = ringwire.DecodeRingAdmin(payload)
	case ringwire.OpRingBatch:
		_, err = ringwire.DecodeRingBatch(payload)
	case ringwire.OpRingGetMany:
		_, err = ringwire.DecodeRingGetMany(payload)
	default:
		err = fmt.Errorf("opcode %d is not a ring request with a request codec", opcode)
	}
	return err
}

// readCommittedRingInputs reads ring-inputs.json, naming the command that writes it.
func readCommittedRingInputs(t *testing.T) committedRingInputs {
	t.Helper()
	text, err := os.ReadFile(ringInputsCommittedPath)
	if err != nil {
		t.Fatalf("reading %s: %v; write it with %s=1 go test ./cmd/ringconst -run RingInputs",
			ringInputsCommittedPath, err, ringInputsRegenEnv)
	}
	var file committedRingInputs
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatalf("%s is not the ring inputs file: %v", ringInputsCommittedPath, err)
	}
	if file.Format != "hoarddb-ring-inputs/1" {
		t.Errorf("format is %q, want hoarddb-ring-inputs/1: a driver reads the format before it reads a row", file.Format)
	}
	if file.License != "Apache-2.0" {
		t.Errorf("license is %q, want Apache-2.0: clients/ is the Apache-2.0 tree", file.License)
	}
	if len(file.Rows) == 0 || len(file.Intents) == 0 {
		t.Fatalf("%s holds %d rows and %d intents, and it must hold both", ringInputsCommittedPath, len(file.Rows), len(file.Intents))
	}
	return file
}

// ringRows is the committed v1.json's ring group.
func ringRows(t *testing.T) []vector {
	t.Helper()
	return ringGroupVectors(t)
}

// ringVectorsByName is the whole committed v1.json by row name.
func ringVectorsByName(t *testing.T) map[string]vector {
	t.Helper()
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	rows := make(map[string]vector, len(file.Vectors))
	for _, vector := range file.Vectors {
		rows[vector.Name] = vector
	}
	return rows
}

// ringVectorByName finds one row of the ring group.
func ringVectorByName(vectors []vector, name string) (vector, bool) {
	for _, vector := range vectors {
		if vector.Name == name {
			return vector, true
		}
	}
	return vector{}, false
}

// skipPublishedTree skips a test whose file sits beside the shared corpus: the published wire module
// carries no clients/testdata, so there is nothing there to read.
func skipPublishedTree(t *testing.T) {
	t.Helper()
	if _, err := os.Stat(committedVectorsPath); errors.Is(err, os.ErrNotExist) {
		t.Skipf("published wire module: the shared corpus is not part of it, so %s cannot be checked here", ringInputsCommittedPath)
	}
}

// buildRingvec builds ringvec once and returns its path: the tests run the tool's own
// encoder, not a second reading of the input format.
func buildRingvec(t *testing.T) string {
	t.Helper()
	skipPublishedTree(t)
	if binary := os.Getenv(ringvecBinaryEnv); binary != "" {
		return binary
	}
	target := filepath.Join(t.TempDir(), "ringvec")
	if _, err := os.Stat(ringvecMainPath); err != nil {
		t.Fatalf("finding ringvec's source at %s: %v; set %s to a built ringvec binary", ringvecMainPath, err, ringvecBinaryEnv)
	}
	build := exec.Command("go", "build", "-o", target, ringvecMainPath)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building ringvec, the oracle every row is fed to: %v\n%s", err, output)
	}
	return target
}

// runRingvec runs `ringvec encode` on one request and returns the payload hex it printed.
func runRingvec(t *testing.T, binary string, input []byte) (payload, stderr string, err error) {
	t.Helper()
	command := exec.Command(binary, "encode")
	command.Stdin = bytes.NewReader(input)
	var stdout, refused bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &refused
	err = command.Run()
	return strings.TrimSpace(stdout.String()), refused.String(), err
}
