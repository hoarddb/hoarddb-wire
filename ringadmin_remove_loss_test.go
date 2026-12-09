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
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestRemoveNodeTakesAcceptLoss: remove_node and replace_node write accept_loss when it is true
// and leave it out when it is false; every other command refuses it.
func TestRemoveNodeTakesAcceptLoss(t *testing.T) {
	for _, request := range []RingAdminRequest{
		{Cmd: AdminRemoveNode, NodeID: "node-b", AcceptLoss: true},
		{Cmd: AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433", AcceptLoss: true},
	} {
		raw, err := EncodeRingAdmin(request)
		if err != nil {
			t.Fatalf("%s: %v", request.Cmd, err)
		}
		again, err := DecodeRingAdmin(raw)
		if err != nil || !reflect.DeepEqual(again, request) {
			t.Errorf("%s did not round-trip: %+v, %v", request.Cmd, again, err)
		}
	}
	plain, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminRemoveNode, NodeID: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bson.Raw(plain).LookupErr("accept_loss"); err == nil {
		t.Error("remove_node wrote accept_loss when it was false")
	}
	for _, cmd := range []string{AdminJoin, AdminPromote, AdminLeave} {
		request := RingAdminRequest{Cmd: cmd, NodeID: "node-b", AcceptLoss: true}
		if cmd == AdminJoin {
			request.DataAddr = "node-b.example:4433"
		}
		if _, err := EncodeRingAdmin(request); err == nil || !strings.Contains(err.Error(), "only replace_node and remove_node take") {
			t.Errorf("%s took accept_loss: %v", cmd, err)
		}
	}
}

// TestAcceptLossWrittenAsFalseIsRefused: a request that writes accept_loss as false does not have
// the canonical layout, and the refusal says which flag to remove.
func TestAcceptLossWrittenAsFalseIsRefused(t *testing.T) {
	raw, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminRemoveNode}, {Key: "node_id", Value: "node-b"}, {Key: "accept_loss", Value: false}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = DecodeRingAdmin(raw)
	if err == nil || !strings.Contains(err.Error(), "writes accept_loss as false") {
		t.Fatalf("a false accept_loss was not named: %v", err)
	}
}
