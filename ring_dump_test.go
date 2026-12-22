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
	"strings"
	"testing"
)

// recodeRingRequest decodes a request with the strict decoder of its opcode and encodes it again.
func recodeRingRequest(opcode string, payload []byte) ([]byte, error) {
	switch opcode {
	case "RING_ADMIN":
		request, err := DecodeRingAdmin(payload)
		if err != nil {
			return nil, err
		}
		return EncodeRingAdmin(request)
	case "RING_LIST":
		request, err := DecodeRingList(payload)
		if err != nil {
			return nil, err
		}
		return EncodeRingList(request)
	default:
		request, err := DecodeRingKeyed(payload)
		if err != nil {
			return nil, err
		}
		return EncodeRingKeyed(request)
	}
}

// TestTheDumpSessionRowsDecode holds this codec to the rows of an online dump the server's generator
// writes: every request of an exchange encodes back to its bytes, every dump session reply does too, an
// error frame that names a snapshot's end decodes to the registered SNAPSHOT_ENDED, and every request a
// strict decoder must refuse is refused.
func TestTheDumpSessionRowsDecode(t *testing.T) {
	text, err := os.ReadFile("testdata/driver-vectors/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	type side struct {
		OpcodeName string `json:"opcode_name"`
		PayloadHex string `json:"payload_hex"`
	}
	var file struct {
		Vectors []struct {
			Name     string `json:"name"`
			Kind     string `json:"kind"`
			Request  *side  `json:"request"`
			Response *side  `json:"response"`
			Error    *struct {
				Name string `json:"name"`
			} `json:"error"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, row := range file.Vectors {
		if !strings.Contains(row.Name, "dump") && !strings.Contains(row.Name, "snapshot") {
			continue
		}
		seen++
		request, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		again, err := recodeRingRequest(row.Request.OpcodeName, request)
		if row.Kind == "refuse" {
			if err == nil {
				t.Errorf("%s: the request was taken, want a refusal", row.Name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: the request was refused: %v", row.Name, err)
		} else if string(again) != string(request) {
			t.Errorf("%s: the request does not encode back to its bytes", row.Name)
		}
		reply, err := hex.DecodeString(row.Response.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		if row.Error != nil {
			refusal, err := DecodeRingError(reply)
			if err != nil || refusal.Code.String() != row.Error.Name {
				t.Errorf("%s: the error frame decodes to %v (%v), want %s", row.Name, refusal.Code, err, row.Error.Name)
			}
			continue
		}
		if row.Request.OpcodeName != "RING_ADMIN" {
			continue
		}
		decoded, err := DecodeRingAdminReply(reply)
		if err != nil {
			t.Errorf("%s: the reply was refused: %v", row.Name, err)
		} else if again, err := EncodeRingAdminReply(decoded); err != nil || string(again) != string(reply) {
			t.Errorf("%s: the reply does not encode back to its bytes: %v", row.Name, err)
		}
	}
	if seen != 20 {
		t.Errorf("the corpus holds %d rows of an online dump, want 20", seen)
	}
}
