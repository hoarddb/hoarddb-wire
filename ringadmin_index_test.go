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
)

// TestAnIndexWordAFieldCannotCarryIsRefused: the codec refuses an index the server would refuse, before
// anything is sent, and says why.
func TestAnIndexWordAFieldCannotCarryIsRefused(t *testing.T) {
	for _, row := range []struct {
		field RingAdminField
		want  string
	}{
		{RingAdminField{Name: "Age", Type: "int", Index: "sorted"}, "index is \"indexed\", \"unique\" or absent"},
		{RingAdminField{Name: "_id_", Type: "string", Index: "unique"}, "already unique"},
		{RingAdminField{Name: "Friends", Type: "hashStore", Index: "indexed"}, "a store field cannot be indexed"},
		{RingAdminField{Name: "Tags", Type: "array", Index: "indexed"}, "an index key must be"},
		{RingAdminField{Name: "Embedding", Type: "vector(4)", Index: "indexed"}, "an index key must be"},
	} {
		for _, request := range []RingAdminRequest{
			{Cmd: AdminCreateBucket, Database: "app", Name: "User", Fields: []RingAdminField{row.field}},
			{Cmd: AdminAlterBucket, Database: "app", Bucket: "User", Add: []RingAdminField{row.field}, Drop: []string{}},
		} {
			if _, err := EncodeRingAdmin(request); err == nil || !strings.Contains(err.Error(), row.want) {
				t.Errorf("%s of %+v answers %v; want a refusal that says %q", request.Cmd, row.field, err, row.want)
			}
		}
	}
}

// TestIndexMembersBelongToCreateAndAlter: a command that takes no index member refuses one by name, and an
// alter that only changes indexes is a change.
func TestIndexMembersBelongToCreateAndAlter(t *testing.T) {
	stray := RingAdminRequest{Cmd: AdminDescribeBucket, Database: "app", Bucket: "User", DropIndexes: []string{"Age"}}
	if _, err := EncodeRingAdmin(stray); err == nil || !strings.Contains(err.Error(), "drop_indexes") {
		t.Errorf("a describe_bucket with drop_indexes answers %v; want a refusal that names it", err)
	}
	create := RingAdminRequest{Cmd: AdminCreateBucket, Database: "app", Name: "User", Fields: []RingAdminField{}, AddIndex: []RingAdminFieldIndex{{Field: "Age"}}}
	if _, err := EncodeRingAdmin(create); err == nil || !strings.Contains(err.Error(), "add_index") {
		t.Errorf("a create_bucket with add_index answers %v; want a refusal that names it", err)
	}
	alter := RingAdminRequest{Cmd: AdminAlterBucket, Database: "app", Bucket: "User", Add: []RingAdminField{}, Drop: []string{}, AddIndex: []RingAdminFieldIndex{{Field: ""}}}
	if _, err := EncodeRingAdmin(alter); err == nil || !strings.Contains(err.Error(), "add_index 0 is a name of 0 bytes") {
		t.Errorf("an add_index of an empty name answers %v; want a refusal that names it", err)
	}
}

// TestAReplyWhoseIndexMembersDisagreeIsRefused: the states, the progress and the failure of an index are
// held to the shapes a server writes, so a wrong reply is an error and not a wrong answer.
func TestAReplyWhoseIndexMembersDisagreeIsRefused(t *testing.T) {
	ordered := func(index RingAdminReplyIndex) RingAdminReply {
		return RingAdminReply{Cmd: AdminDescribeBucket, BucketID: 7, State: "active", DeclVersion: 1, Fields: []RingAdminReplyField{}, Indexes: []RingAdminReplyIndex{index}}
	}
	field := func(row RingAdminReplyField) RingAdminReply {
		row.ID, row.Name, row.Type = 2, "Age", "int"
		return RingAdminReply{Cmd: AdminDescribeBucket, BucketID: 7, State: "active", DeclVersion: 1, Fields: []RingAdminReplyField{row}}
	}
	one := []RingAdminIndexComponent{{Field: "Age"}}
	global := field(RingAdminReplyField{})
	global.Cmd, global.GlobalIndexes = AdminAlterBucket, []string{"ByAge"}
	for name, reply := range map[string]RingAdminReply{
		"an unknown index word":        field(RingAdminReplyField{Index: "sorted"}),
		"an unknown state":             field(RingAdminReplyField{Index: AdminIndexIndexed, IndexState: "ready"}),
		"a state without an index":     field(RingAdminReplyField{IndexState: AdminIndexBuilding}),
		"progress of a finished index": field(RingAdminReplyField{Index: AdminIndexIndexed, IndexBuilt: 1}),
		"more slots than there are":    field(RingAdminReplyField{Index: AdminIndexIndexed, IndexState: AdminIndexBuilding, IndexBuilt: Slots + 1}),
		"an ordered index of nothing":  ordered(RingAdminReplyIndex{ID: 1, Name: "ByAge", State: AdminIndexReady}),
		"an ordered index with id 0":   ordered(RingAdminReplyIndex{Name: "ByAge", State: AdminIndexReady, Components: one}),
		"an ordered index's bad state": ordered(RingAdminReplyIndex{ID: 1, Name: "ByAge", State: "done", Components: one}),
		"global indexes of an alter":   global,
	} {
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("%s is accepted", name)
		}
	}
	if _, err := EncodeRingAdminReply(ordered(RingAdminReplyIndex{ID: 1, Name: "ByAge", State: AdminIndexReady, Components: one})); err != nil {
		t.Errorf("a well-formed reply is refused: %v", err)
	}
}
