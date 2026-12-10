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

// TestDecodeRingAdminReplyDescribeNodeServingStopping: a node in a clean stop may report serving
// "stopping" once the server sends it. The decoder must accept the word, or a driver on this module
// refuses the whole describe_node reply of a node that is draining.
func TestDecodeRingAdminReplyDescribeNodeServingStopping(t *testing.T) {
	raw, err := bson.Marshal(bson.D{
		{Key: "cmd", Value: "describe_node"}, {Key: "node_id", Value: "node-a"}, {Key: "version", Value: "1.1.1"},
		{Key: "uptime_ms", Value: int64(61000)}, {Key: "member_state", Value: "active"}, {Key: "members", Value: int32(3)},
		{Key: "voters", Value: int32(3)}, {Key: "epoch", Value: int64(2)}, {Key: "leader", Value: "node-b"},
		{Key: "default_rf", Value: int32(2)}, {Key: "serving", Value: "stopping"}, {Key: "state_range", Value: "1-4"},
	})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatalf("a describe_node with serving stopping was refused: %v", err)
	}
	if reply.Node == nil || reply.Node.Serving != ServingStopping {
		t.Fatalf("the reply decoded to %+v, want serving %q", reply.Node, ServingStopping)
	}
}
