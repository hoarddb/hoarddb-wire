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

// nodeReplyOnTheWire writes a describe_node reply the way a server of the cut-over release lays it out
// (hoardDB/cluster/wire/ringadmin_node.go:adminNodeReplyDoc: state_range, refused_peers, key_id,
// cluster_identity, cluster_version, password_key, host), independent of this package's own encoder, so a
// test of the decoder is not made to pass by an encoder that shares its mistake.
func nodeReplyOnTheWire(t *testing.T, members ...bson.E) []byte {
	t.Helper()
	doc := bson.D{
		{Key: "cmd", Value: "describe_node"}, {Key: "node_id", Value: "node-a"}, {Key: "version", Value: "1.1.1"},
		{Key: "uptime_ms", Value: int64(61000)}, {Key: "member_state", Value: "active"}, {Key: "members", Value: int32(3)},
		{Key: "voters", Value: int32(3)}, {Key: "epoch", Value: int64(2)}, {Key: "leader", Value: "node-b"},
		{Key: "default_rf", Value: int32(2)}, {Key: "serving", Value: "ok"}, {Key: "state_range", Value: "1-4"},
	}
	doc = append(doc, members...)
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func hostMember() bson.E {
	return bson.E{Key: "host", Value: bson.D{{Key: "cpus", Value: int32(4)}}}
}

// TestDecodeRingAdminReplyDescribeNodePasswordKey: BUG-0952. The released server v1.1.1 sends
// password_key on a cluster member, and the driver's strict decode refused the whole reply.
func TestDecodeRingAdminReplyDescribeNodePasswordKey(t *testing.T) {
	for _, word := range []string{"held", "fetching", "none_yet", "witness"} {
		raw := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(3)}, bson.E{Key: "password_key", Value: word}, hostMember())
		reply, err := DecodeRingAdminReply(raw)
		if err != nil {
			t.Fatalf("a v1.1.1 describe_node with password_key %q was refused: %v", word, err)
		}
		if reply.Node == nil || reply.Node.PasswordKey != word || reply.Node.ClusterVersion != 3 || reply.Node.Host == nil {
			t.Fatalf("the reply decoded to %+v", reply.Node)
		}
	}
}

// TestDecodeRingAdminReplyDescribeNodeAllThreeMembers: key_id and cluster_identity sit after refused_peers,
// password_key after cluster_version, all before host.
func TestDecodeRingAdminReplyDescribeNodeAllThreeMembers(t *testing.T) {
	const keyID = "SHA256:AbCdEf0123456789AbCdEf0123456789AbCdEf0123"
	raw := nodeReplyOnTheWire(t,
		bson.E{Key: "key_id", Value: keyID}, bson.E{Key: "cluster_identity", Value: keyID + "x"},
		bson.E{Key: "cluster_version", Value: int32(4)}, bson.E{Key: "password_key", Value: "held"}, hostMember())
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatalf("a describe_node with key_id, cluster_identity and password_key was refused: %v", err)
	}
	node := reply.Node
	if node == nil || node.KeyID != keyID || node.ClusterIdentity != keyID+"x" || node.PasswordKey != "held" {
		t.Fatalf("the reply decoded to %+v", node)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || string(again) != string(raw) {
		t.Fatalf("the reply does not re-encode to its own bytes: %v", err)
	}
}

// TestDecodeRingAdminReplyDescribeNodeWithoutTheNewMembers: a reply from a server that sends none of the
// three (the frozen row) keeps decoding.
func TestDecodeRingAdminReplyDescribeNodeWithoutTheNewMembers(t *testing.T) {
	raw := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(1)}, hostMember())
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Node.KeyID != "" || reply.Node.ClusterIdentity != "" || reply.Node.PasswordKey != "" {
		t.Fatalf("absent members decoded to %+v", reply.Node)
	}
}

// TestDecodeRingAdminReplyDescribeNodeRefusesWhatTheServerNeverSends: an unknown password_key word, an
// 81-byte key_id and members out of the server's order are refused.
func TestDecodeRingAdminReplyDescribeNodeRefusesWhatTheServerNeverSends(t *testing.T) {
	cases := map[string][]bson.E{
		"an unknown password_key word": {{Key: "password_key", Value: "lost"}},
		"an 81-byte key_id":            {{Key: "key_id", Value: strings.Repeat("k", 81)}},
		"password_key after host":      {hostMember(), {Key: "password_key", Value: "held"}},
		"key_id after cluster_version": {{Key: "cluster_version", Value: int32(2)}, {Key: "key_id", Value: "SHA256:x"}},
	}
	for name, members := range cases {
		if _, err := DecodeRingAdminReply(nodeReplyOnTheWire(t, members...)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}
