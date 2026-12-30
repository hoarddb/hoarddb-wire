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
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestOnlyATokenResultHasSeveralLines: the result of join_token and replace_node is lines, the last of
// which starts the node; a promote's is one line, and no result holds another control character.
func TestOnlyATokenResultHasSeveralLines(t *testing.T) {
	cases := []struct {
		cmd, result string
		taken       bool
	}{
		{AdminJoinToken, "Join token 3b1f\nhoarddb-server --join hdb1-x", true},
		{AdminReplaceNode, "Join token 3b1f\nhoarddb-server --join hdb1-x", true},
		{AdminPromote, "node-b is a voter\nand more", false},
		{AdminJoinToken, "Join token 3b1f\r\nhoarddb-server", false},
		{AdminJoinToken, "Join token \x1b[31m", false},
	}
	for _, c := range cases {
		raw, err := bson.Marshal(adminMemberReplyDoc{Cmd: c.cmd, Epoch: 2, StateSeq: 9, Result: c.result})
		if err != nil {
			t.Fatal(err)
		}
		reply, err := DecodeRingAdminReply(raw)
		if taken := err == nil; taken != c.taken {
			t.Errorf("a %s reply with result %q: %v, want it taken: %v", c.cmd, c.result, err, c.taken)
			continue
		}
		if c.taken && reply.Membership.Result != c.result {
			t.Errorf("a %s reply reads as %q, want %q", c.cmd, reply.Membership.Result, c.result)
		}
	}
}

// TestJoinTokenMembersStayWithJoinToken: join_token takes no node member, one form at a time, and no other
// command takes its members; a default written out is refused by name.
func TestJoinTokenMembersStayWithJoinToken(t *testing.T) {
	const id = "3b1f0c9e2d7a6b5c"
	for name, c := range map[string]struct {
		request RingAdminRequest
		want    string
	}{
		"a node id":                 {RingAdminRequest{Cmd: AdminJoinToken, NodeID: "node-b"}, "Remove the other members"},
		"a key id":                  {RingAdminRequest{Cmd: AdminJoinToken, KeyID: "SHA256:abc"}, "Remove the other members"},
		"a list for a witness":      {RingAdminRequest{Cmd: AdminJoinToken, List: true, Witness: true}, "one thing at a time"},
		"a revoke with a lifetime":  {RingAdminRequest{Cmd: AdminJoinToken, Revoke: id, TTLSeconds: 60}, "one thing at a time"},
		"a revoke that is not hex":  {RingAdminRequest{Cmd: AdminJoinToken, Revoke: "zz1f0c9e2d7a6b5c"}, "not a join token id"},
		"a negative lifetime":       {RingAdminRequest{Cmd: AdminJoinToken, TTLSeconds: -60}, "1 minute to 24 hours"},
		"a promote that lists":      {RingAdminRequest{Cmd: AdminPromote, NodeID: "node-b", List: true}, "only join_token takes"},
		"a describe_node revoke":    {RingAdminRequest{Cmd: AdminDescribeNode, Revoke: id}, "takes no revoke"},
		"a replace with a key only": {RingAdminRequest{Cmd: AdminReplaceNode, NodeID: "node-b", KeyID: "SHA256:abc"}, "data_addr is 0 bytes"},
	} {
		if _, err := EncodeRingAdmin(c.request); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want a refusal that says %q", name, err, c.want)
		}
	}
	raw, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminJoinToken}, {Key: "list", Value: false}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingAdmin(raw); err == nil || !strings.Contains(err.Error(), "list") {
		t.Errorf("a join_token that writes list as false: %v, want a refusal that names list", err)
	}
}
