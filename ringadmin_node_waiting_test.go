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

	"github.com/hoarddb/hoarddb-bson/bson"
)

// waitingRow returns the reply bytes of a describe_node row of the vectors.
func waitingRow(t *testing.T, name string) []byte {
	t.Helper()
	text, err := os.ReadFile("testdata/driver-vectors/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []struct {
			Name     string `json:"name"`
			Response *struct {
				PayloadHex string `json:"payload_hex"`
			} `json:"response"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	for _, row := range file.Vectors {
		if row.Name == name {
			raw, err := hex.DecodeString(row.Response.PayloadHex)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
	}
	t.Fatalf("the vectors hold no row %q", name)
	return nil
}

// TestTheDescribeNodeWaitingRowsDecode: a member whose pairs wait for a down member says how many,
// for whom and for how long, as top-level members after catch_up. The decoder dropped them, so the
// reply did not encode back to its bytes and a caller could not say what the node waits for.
func TestTheDescribeNodeWaitingRowsDecode(t *testing.T) {
	for _, row := range []struct {
		name    string
		held    int64
		waiting int64
		member  string
		leftMS  int64
		members []RingAdminWaitingMember
	}{
		{name: "ring admin: describe a member that waits for a down member", held: 3357, waiting: 1357, member: "n1", leftMS: 520000},
		{name: "ring admin: describe a member that waits for two down members", held: 4, waiting: 2, member: "n2", leftMS: 300000,
			members: []RingAdminWaitingMember{{Member: "n2", Pairs: 1, LeftMS: 300000}, {Member: "n1", Pairs: 1, LeftMS: 600000}}},
	} {
		raw := waitingRow(t, row.name)
		reply, err := DecodeRingAdminReply(raw)
		if err != nil {
			t.Fatalf("%s: refused: %v", row.name, err)
		}
		node := reply.Node
		if node == nil || node.CatchUp == nil {
			t.Fatalf("%s: decoded without the node or its catch_up: %+v", row.name, node)
		}
		if node.CatchUp.Held != row.held || node.Waiting != row.waiting || node.WaitingFor != row.member || node.WaitingLeftMS != row.leftMS {
			t.Errorf("%s: held %d, waiting %d for %q with %d ms left; want %d, %d, %q, %d", row.name,
				node.CatchUp.Held, node.Waiting, node.WaitingFor, node.WaitingLeftMS, row.held, row.waiting, row.member, row.leftMS)
		}
		if !reflect.DeepEqual(node.WaitingMembers, row.members) {
			t.Errorf("%s: waiting_members decoded to %+v, want %+v", row.name, node.WaitingMembers, row.members)
		}
		again, err := EncodeRingAdminReply(reply)
		if err != nil || string(again) != string(raw) {
			t.Errorf("%s: the reply does not encode back to its bytes: %v", row.name, err)
		}
	}
}

// TestDescribeNodeWaitingMembersAreRefusedWhereTheServerNeverWritesThem: the server writes the
// waiting members only with catch_up and only while waiting is above 0.
func TestDescribeNodeWaitingMembersAreRefusedWhereTheServerNeverWritesThem(t *testing.T) {
	waiting := func(count int64) bson.E { return bson.E{Key: "waiting", Value: count} }
	waitingFor := bson.E{Key: "waiting_for", Value: "n1"}
	left := bson.E{Key: "waiting_left_ms", Value: int64(1000)}
	for name, members := range map[string][]bson.E{
		"no catch_up":           {waiting(2), waitingFor, left},
		"waiting 0":             {catchUpMember(0, 2, 0, true), waiting(0), waitingFor, left},
		"no waiting_for":        {catchUpMember(0, 2, 0, true), waiting(2), left},
		"an empty waiting_for":  {catchUpMember(0, 2, 0, true), waiting(2), {Key: "waiting_for", Value: ""}, left},
		"a negative time left":  {catchUpMember(0, 2, 0, true), waiting(2), waitingFor, {Key: "waiting_left_ms", Value: int64(-1)}},
		"a member with 0 pairs": {catchUpMember(0, 2, 0, true), waiting(2), waitingFor, left, {Key: "waiting_members", Value: bson.A{bson.D{{Key: "member", Value: "n1"}, {Key: "pairs", Value: int64(0)}, {Key: "left_ms", Value: int64(1000)}}}}},
	} {
		if _, err := DecodeRingAdminReply(nodeReplyOnTheWire(t, members...)); err == nil || !strings.Contains(err.Error(), "describe_node") {
			t.Errorf("%s: DecodeRingAdminReply returned %v, want a refusal that names describe_node", name, err)
		}
	}
}
