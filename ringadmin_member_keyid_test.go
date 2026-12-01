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
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestMembershipKeyIDAndAcceptLossRoundTrip: [GUARD join and replace_node carry key_id, and
// replace_node accept_loss, each only when set, in the server's member order].
func TestMembershipKeyIDAndAcceptLossRoundTrip(t *testing.T) {
	cases := []struct {
		name  string
		req   RingAdminRequest
		order []string
	}{
		{"join with a key id", RingAdminRequest{Cmd: AdminJoin, NodeID: "node-b", DataAddr: "node-b.example:4433", KeyID: "SHA256:abc"},
			[]string{"cmd", "node_id", "data_addr", "key_id"}},
		{"witness join with a key id", RingAdminRequest{Cmd: AdminJoin, NodeID: "node-b", DataAddr: "node-b.example:4433", Witness: true, KeyID: "SHA256:abc"},
			[]string{"cmd", "node_id", "data_addr", "witness", "key_id"}},
		{"replace with a key id", RingAdminRequest{Cmd: AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433", KeyID: "SHA256:abc"},
			[]string{"cmd", "node_id", "data_addr", "key_id"}},
		{"replace accepting the loss", RingAdminRequest{Cmd: AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433", AcceptLoss: true},
			[]string{"cmd", "node_id", "data_addr", "accept_loss"}},
		{"replace with both", RingAdminRequest{Cmd: AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433", AcceptLoss: true, KeyID: "SHA256:abc"},
			[]string{"cmd", "node_id", "data_addr", "accept_loss", "key_id"}},
		{"join without either", RingAdminRequest{Cmd: AdminJoin, NodeID: "node-b", DataAddr: "node-b.example:4433"},
			[]string{"cmd", "node_id", "data_addr"}},
		{"replace without either", RingAdminRequest{Cmd: AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433"},
			[]string{"cmd", "node_id", "data_addr"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			raw, err := EncodeRingAdmin(c.req)
			if err != nil {
				t.Fatal(err)
			}
			elements, err := bson.Raw(raw).Elements()
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			for _, element := range elements {
				keys = append(keys, element.Key())
			}
			if strings.Join(keys, ",") != strings.Join(c.order, ",") {
				t.Errorf("members are %v, want %v", keys, c.order)
			}
			back, err := DecodeRingAdmin(raw)
			if err != nil {
				t.Fatal(err)
			}
			again, err := EncodeRingAdmin(back)
			if err != nil || !bytes.Equal(again, raw) || !reflect.DeepEqual(back, c.req) {
				t.Errorf("round trip gave %+v (%v), want %+v", back, err, c.req)
			}
		})
	}
}

// TestMembershipRefusesAMemberTheCommandDoesNotTake: [GUARD accept_loss is replace_node's alone,
// key_id belongs to join and replace_node, and any other command refuses both]
func TestMembershipRefusesAMemberTheCommandDoesNotTake(t *testing.T) {
	cases := []struct {
		name string
		req  RingAdminRequest
		want string
	}{
		{"a join that accepts a loss", RingAdminRequest{Cmd: AdminJoin, NodeID: "n", DataAddr: "h:1", AcceptLoss: true}, "takes no accept_loss"},
		{"a promote with a key id", RingAdminRequest{Cmd: AdminPromote, NodeID: "n", KeyID: "k"}, "key_id"},
		{"a leave that accepts a loss", RingAdminRequest{Cmd: AdminLeave, NodeID: "n", AcceptLoss: true}, "accept_loss"},
		{"a create_database with a key id", RingAdminRequest{Cmd: AdminCreateDatabase, Name: "app", KeyID: "k"}, "key_id"},
		{"a create_database that accepts a loss", RingAdminRequest{Cmd: AdminCreateDatabase, Name: "app", AcceptLoss: true}, "accept_loss"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := EncodeRingAdmin(c.req)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("encode gave %v, want a refusal naming %q", err, c.want)
			}
		})
	}
}

// TestMembershipDecodeRefusesAFalseOrForeignMember: [GUARD accept_loss written as false is not canonical
// and a promote with a key_id is refused naming the member].
func TestMembershipDecodeRefusesAFalseOrForeignMember(t *testing.T) {
	doc := func(cmd string, pairs ...any) []byte {
		d := bson.D{{Key: "cmd", Value: cmd}, {Key: "node_id", Value: "n"}}
		for i := 0; i < len(pairs); i += 2 {
			d = append(d, bson.E{Key: pairs[i].(string), Value: pairs[i+1]})
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if _, err := DecodeRingAdmin(doc(AdminReplaceNode, "data_addr", "h:1", "accept_loss", false)); err == nil {
		t.Error("accept_loss written as false decoded")
	}
	if _, err := DecodeRingAdmin(doc(AdminPromote, "key_id", "k")); err == nil || !strings.Contains(err.Error(), "key_id") {
		t.Errorf("a promote with key_id gave %v, want a refusal naming key_id", err)
	}
	if _, err := DecodeRingAdmin(doc(AdminJoin, "data_addr", "h:1", "accept_loss", true)); err == nil || !strings.Contains(err.Error(), "accept_loss") {
		t.Errorf("a join with accept_loss gave %v, want a refusal naming accept_loss", err)
	}
}
