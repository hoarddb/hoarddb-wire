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
	"reflect"
	"strings"
	"testing"
)

// TestTheAlterClusterRowsDecode holds this codec to the alter_cluster rows the server's generator
// writes: each exchange decodes and encodes back to its bytes with the value it says, describe_node
// carries stale_reads while it is on, and each refused request is refused naming the statement that
// works. It reads the new members by name so it compiles, and fails at its assertions, on a codec
// that lacks them.
func TestTheAlterClusterRowsDecode(t *testing.T) {
	text, err := os.ReadFile("testdata/driver-vectors/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []struct {
			Name    string `json:"name"`
			Request *struct {
				PayloadHex string `json:"payload_hex"`
			} `json:"request"`
			Response *struct {
				PayloadHex string `json:"payload_hex"`
			} `json:"response"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	exchanges := map[string]bool{"ring admin: turn stale_reads on": true, "ring admin: turn stale_reads off": false}
	refused := []string{"ring admin refused: alter cluster of a duration as an int32", "ring admin refused: stale_reads as an int32",
		"ring admin refused: alter cluster with a setting both set and reset", "ring admin refused: alter cluster with an empty set",
		"ring admin refused: not a cluster setting", "ring admin refused: alter cluster settings out of order"}
	const describe = "ring admin: describe a member while stale_reads is on"
	seen := 0
	for _, row := range file.Vectors {
		want, isExchange := exchanges[row.Name]
		isRefused := false
		for _, name := range refused {
			isRefused = isRefused || row.Name == name
		}
		if !isExchange && !isRefused && row.Name != describe {
			continue
		}
		seen++
		request, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		req, err := DecodeRingAdmin(request)
		if isRefused {
			if err == nil || !strings.Contains(err.Error(), "alter cluster") {
				t.Errorf("%s: DecodeRingAdmin returned %v, want an alter cluster refusal", row.Name, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: the request was refused: %v", row.Name, err)
			continue
		}
		if again, err := EncodeRingAdmin(req); err != nil || string(again) != string(request) {
			t.Errorf("%s: the request does not encode back to its bytes: %v", row.Name, err)
		}
		reply, err := hex.DecodeString(row.Response.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeRingAdminReply(reply)
		if err != nil {
			t.Errorf("%s: the reply was refused: %v", row.Name, err)
			continue
		}
		if again, err := EncodeRingAdminReply(decoded); err != nil || string(again) != string(reply) {
			t.Errorf("%s: the reply does not encode back to its bytes: %v", row.Name, err)
		}
		if row.Name == describe {
			if stale := reflect.ValueOf(decoded.Node).Elem().FieldByName("StaleReads"); !stale.IsValid() || !stale.Bool() {
				t.Errorf("%s: the reply's node does not carry stale_reads true: %+v", row.Name, decoded.Node)
			}
			continue
		}
		staleReads := reflect.ValueOf(req).FieldByName("StaleReads")
		if !staleReads.IsValid() || staleReads.IsNil() || staleReads.Elem().Bool() != want {
			t.Errorf("%s: the request does not set stale_reads %t: %+v", row.Name, want, req)
		}
		settings := reflect.ValueOf(decoded).FieldByName("Settings")
		if !settings.IsValid() || settings.IsNil() || settings.Elem().FieldByName("Rows").Len() != 8 ||
			settings.Elem().FieldByName("Rows").Index(0).FieldByName("Key").String() != "stale_reads" ||
			settings.Elem().FieldByName("Rows").Index(0).FieldByName("Value").Interface().(bool) != want {
			t.Errorf("%s: the reply does not answer stale_reads %t: %+v", row.Name, want, decoded)
		}
	}
	if seen != len(exchanges)+len(refused)+1 {
		t.Errorf("the corpus holds %d alter_cluster rows, want %d (two exchanges, %d refusals, one describe_node)", seen, len(exchanges)+len(refused)+1, len(refused))
	}
}
