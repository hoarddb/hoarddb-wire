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
	"slices"
	"strings"
	"testing"
)

// TestTheUpgradeCommandsRoundTripAndAreStrict holds the codec of upgrade_status and finalize to the
// bounds of the server's own tests: finalize carries to (1 to 255) and nothing else, the status
// reply carries the versions, the omitted count and at most 64 rows, and a stray member is refused.
func TestTheUpgradeCommandsRoundTripAndAreStrict(t *testing.T) {
	for _, req := range []RingAdminRequest{{Cmd: AdminUpgradeStatus}, {Cmd: AdminFinalize, To: 8}, {Cmd: AdminFinalize, To: 255}, {Cmd: AdminFinalize, To: 1}} {
		raw, err := EncodeRingAdmin(req)
		if err != nil {
			t.Errorf("%+v does not encode: %v", req, err)
			continue
		}
		if got, err := DecodeRingAdmin(raw); err != nil || !reflect.DeepEqual(got, req) {
			t.Errorf("round trip of %+v gave %+v, %v", req, got, err)
		}
	}
	for name, req := range map[string]RingAdminRequest{
		"finalize with no target":      {Cmd: AdminFinalize},
		"finalize to 256":              {Cmd: AdminFinalize, To: 256},
		"finalize with a node":         {Cmd: AdminFinalize, To: 8, NodeID: "n1"},
		"upgrade_status with a target": {Cmd: AdminUpgradeStatus, To: 8},
		"describe_node with a target":  {Cmd: AdminDescribeNode, To: 8},
	} {
		if _, err := EncodeRingAdmin(req); err == nil {
			t.Errorf("%s was encoded", name)
		}
	}
	good := RingAdminReply{Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 9, CommonVersion: 8, Ready: 1, Total: 3, Members: []RingAdminUpgradeMember{
		{NodeID: "n3", Build: "1.4.0", Min: 7, Max: 8, Reason: "runs versions up to 8"}, {NodeID: "n4", Reason: "did not answer (connection refused)"},
		{NodeID: "n1", Build: "1.5.0", Min: 7, Max: 9, Ready: true}}}}
	raw, err := EncodeRingAdminReply(good)
	if err != nil {
		t.Fatalf("an upgrade_status reply does not encode: %v", err)
	}
	if got, err := DecodeRingAdminReply(raw); err != nil || !reflect.DeepEqual(got, good) {
		t.Errorf("round trip of the status reply gave %+v, %v", got, err)
	}
	done := RingAdminReply{Cmd: AdminFinalize, Membership: &RingAdminMembership{Epoch: 3, StateSeq: 40, Result: "the cluster now runs version 8"}}
	raw, err = EncodeRingAdminReply(done)
	if err != nil {
		t.Fatalf("a finalize reply does not encode: %v", err)
	}
	if got, err := DecodeRingAdminReply(raw); err != nil || !reflect.DeepEqual(got, done) {
		t.Errorf("round trip of the finalize reply gave %+v, %v", got, err)
	}
	// 70 members, 2 not ready: 64 rows, 6 omitted, and the counts cover all 70.
	rows := make([]RingAdminUpgradeMember, 64)
	for i := range rows {
		rows[i] = RingAdminUpgradeMember{NodeID: "m" + string(rune('A'+i/26)) + string(rune('a'+i%26)), Build: "1.4.0", Min: 7, Max: 8, Ready: i >= 2}
	}
	big := RingAdminReply{Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Omitted: 6, Ready: 68, Total: 70, Members: rows}}
	if raw, err := EncodeRingAdminReply(big); err != nil {
		t.Errorf("a status reply of 70 members does not encode: %v", err)
	} else if got, err := DecodeRingAdminReply(raw); err != nil || !reflect.DeepEqual(got, big) {
		t.Errorf("round trip of the 70-member reply gave %+v, %v", got, err)
	}
	many := make([]RingAdminUpgradeMember, 65)
	for i := range many {
		many[i] = RingAdminUpgradeMember{NodeID: "n" + string(rune('A'+i/26)) + string(rune('a'+i%26)), Ready: true}
	}
	for name, reply := range map[string]RingAdminReply{
		"65 rows":                  {Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Members: many}},
		"a next version not above": {Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 7}},
		"a reason of 256 bytes":    {Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, Members: []RingAdminUpgradeMember{{NodeID: "n1", Reason: strings.Repeat("r", 256)}}}},
		"ready above total":        {Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Ready: 2, Total: 1, Members: []RingAdminUpgradeMember{{NodeID: "n1", Ready: true}}}},
		"no upgrade member":        {Cmd: AdminUpgradeStatus},
	} {
		if u := reply.Upgrade; u != nil && u.Total == 0 && u.Ready == 0 {
			u.Total = int32(len(u.Members)) + u.Omitted
		}
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("the reply with %s was encoded", name)
		}
	}
}

// TestTheUpgradeVectorRowsDecode reads the rows the server's generator writes for the two commands
// and holds this codec to their bytes: each request and reply decodes and encodes back to itself.
func TestTheUpgradeVectorRowsDecode(t *testing.T) {
	text, err := os.ReadFile("testdata/driver-vectors/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []struct {
			Name    string `json:"name"`
			Kind    string `json:"kind"`
			Request *struct {
				PayloadHex string `json:"payload_hex"`
			} `json:"request"`
			Response struct {
				PayloadHex string `json:"payload_hex"`
			} `json:"response"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	names := []string{"ring admin: upgrade status", "ring admin: upgrade status with a version every member can run", "ring admin: finalize"}
	exchanges := 0
	for _, row := range file.Vectors {
		if !slices.Contains(names, row.Name) {
			continue
		}
		exchanges++
		request, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		req, err := DecodeRingAdmin(request)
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
	}
	if exchanges != 3 {
		t.Errorf("the corpus holds %d upgrade exchanges, want 3 (two status rows and the finalize)", exchanges)
	}
}
