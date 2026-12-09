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
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func catchUpMember(pairsBehind, held, seeding int64, checked bool) bson.E {
	return bson.E{Key: "catch_up", Value: bson.D{{Key: "pairs_behind", Value: pairsBehind}, {Key: "held", Value: held},
		{Key: "seeding", Value: seeding}, {Key: "checked", Value: checked}}}
}

// TestDecodeRingAdminReplyDescribeNodeCatchUp: a member that serves while its copies are behind says
// so in catch_up, after password_key and before host. The decoder dropped it as a member it does not
// know, so a caller could not tell a node that has caught up from one that has not.
func TestDecodeRingAdminReplyDescribeNodeCatchUp(t *testing.T) {
	raw := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(4)}, bson.E{Key: "password_key", Value: "held"},
		catchUpMember(5383, 2, 1, true), hostMember())
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatalf("a describe_node with catch_up was refused: %v", err)
	}
	node := reply.Node
	if node == nil || node.CatchUp == nil {
		t.Fatalf("the reply decoded without catch_up: %+v", node)
	}
	if want := (RingAdminCatchUp{PairsBehind: 5383, Held: 2, Seeding: 1, Checked: true}); *node.CatchUp != want {
		t.Fatalf("catch_up decoded to %+v, want %+v", *node.CatchUp, want)
	}
	if node.PasswordKey != "held" || node.Host == nil {
		t.Fatalf("the members around catch_up decoded to %+v", node)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || string(again) != string(raw) {
		t.Fatalf("the reply does not re-encode to its own bytes: %v", err)
	}
}

// TestDecodeRingAdminReplyDescribeNodeCatchUpOfZeros: the server writes all four members whenever it
// writes catch_up, so a node that has not looked at its copies yet answers three zeros and false.
// That is an answer (not caught up) and must not decode as an absent catch_up.
func TestDecodeRingAdminReplyDescribeNodeCatchUpOfZeros(t *testing.T) {
	raw := nodeReplyOnTheWire(t, catchUpMember(0, 0, 0, false))
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Node.CatchUp == nil || *reply.Node.CatchUp != (RingAdminCatchUp{}) {
		t.Fatalf("a catch_up of zeros decoded to %+v", reply.Node.CatchUp)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || string(again) != string(raw) {
		t.Fatalf("the reply does not re-encode to its own bytes: %v", err)
	}
}

// TestDecodeRingAdminReplyDescribeNodeWithoutCatchUp: a server that sends none (every server before
// the member existed) decodes to a nil CatchUp, and the reply keeps its bytes.
func TestDecodeRingAdminReplyDescribeNodeWithoutCatchUp(t *testing.T) {
	raw := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(4)}, bson.E{Key: "password_key", Value: "held"}, hostMember())
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Node.CatchUp != nil {
		t.Fatalf("an absent catch_up decoded to %+v", reply.Node.CatchUp)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || string(again) != string(raw) {
		t.Fatalf("the reply does not re-encode to its own bytes: %v", err)
	}
}

// TestDecodeRingAdminReplyDescribeNodeRefusesACatchUpTheServerNeverSends: a negative count, a
// catch_up that lacks one of its four members and one that follows host are refused.
func TestDecodeRingAdminReplyDescribeNodeRefusesACatchUpTheServerNeverSends(t *testing.T) {
	withoutChecked := bson.E{Key: "catch_up", Value: bson.D{{Key: "pairs_behind", Value: int64(1)}, {Key: "held", Value: int64(0)}, {Key: "seeding", Value: int64(0)}}}
	cases := map[string][]bson.E{
		"a negative pairs_behind":  {catchUpMember(-1, 0, 0, true)},
		"a negative held":          {catchUpMember(0, -1, 0, true)},
		"a negative seeding":       {catchUpMember(0, 0, -1, true)},
		"catch_up without checked": {withoutChecked},
		"catch_up after host":      {hostMember(), catchUpMember(1, 0, 0, true)},
	}
	for name, members := range cases {
		if _, err := DecodeRingAdminReply(nodeReplyOnTheWire(t, members...)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// TestTheCatchingUpReplyRoundTrips: a describe_node of a member that is catching up decodes with
// its catch_up and encodes back to the same bytes. The shared corpus once pinned this reply as a
// hand-added row, "ring admin: describe a member that is catching up"; the server's generator
// never wrote it, so the first regeneration dropped it, and the bytes are built here instead.
func TestTheCatchingUpReplyRoundTrips(t *testing.T) {
	raw := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(4)}, bson.E{Key: "password_key", Value: "held"},
		catchUpMember(5383, 2, 1, true), hostMember())
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatalf("the reply was refused: %v", err)
	}
	if reply.Node == nil || reply.Node.CatchUp == nil {
		t.Fatalf("the reply decoded without catch_up: %+v", reply.Node)
	}
	if want := (RingAdminCatchUp{PairsBehind: 5383, Held: 2, Seeding: 1, Checked: true}); *reply.Node.CatchUp != want {
		t.Fatalf("catch_up decoded to %+v, want %+v", *reply.Node.CatchUp, want)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || string(again) != string(raw) {
		t.Fatalf("the reply does not re-encode to its own bytes: %v", err)
	}
}
