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
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

// TestEveryRingUpdateVectorCarriesItsUnsetWithNoOperand holds the committed vectors to the rule
// a node applies to an unset: it names the field and carries nothing. A vector row is what a
// driver builds its encoder from, so a row whose unset entry carries a value teaches every driver
// written from it a request the node refuses.
func TestEveryRingUpdateVectorCarriesItsUnsetWithNoOperand(t *testing.T) {
	text, err := os.ReadFile("testdata/driver-vectors/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []struct {
			Name    string `json:"name"`
			Group   string `json:"group"`
			Kind    string `json:"kind"`
			Request *struct {
				Opcode     int    `json:"opcode"`
				PayloadHex string `json:"payload_hex"`
			} `json:"request"`
			Response struct {
				Opcode int `json:"opcode"`
			} `json:"response"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	updates, unsets := 0, 0
	for _, row := range file.Vectors {
		// A row answered with an error is a request a node refuses on purpose, so its bytes are
		// not a form a driver encodes from.
		if row.Group != "ring" || row.Kind != "exchange" || row.Request == nil || row.Request.Opcode != OpRingKeyed || row.Response.Opcode != OpRingReply {
			continue
		}
		payload, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatalf("%s: the request payload is not hex: %v", row.Name, err)
		}
		request, err := DecodeRingKeyed(payload)
		if err != nil {
			t.Fatalf("%s: the request is refused: %v", row.Name, err)
		}
		if request.Op.Class != OpUpdate {
			continue
		}
		updates++
		for _, field := range request.Op.Fields {
			if field.OpCode != UpdateUnset {
				continue
			}
			unsets++
			if len(field.Value) != 0 {
				t.Errorf("the row %q carries the unset of field %d with %d bytes of value (%x); an unset names the field and carries nothing, so its entry is the operator code, the field id and a zero length: fix cmd/gen-testvectors and run 'make vectors'", row.Name, field.FieldID, len(field.Value), field.Value)
			}
		}
	}
	if updates == 0 || unsets == 0 {
		t.Fatalf("the committed vectors hold %d ring update rows and %d unset entries; the row that proves the operator codes must carry an unset", updates, unsets)
	}
}
