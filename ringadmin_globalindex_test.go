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
)

var followersOf = []RingAdminIndexKind{
	{Bucket: "Follow", Components: []RingAdminIndexComponent{{Field: "To"}, {Field: "At", Desc: true}}},
	{Bucket: "Like", Components: []RingAdminIndexComponent{{Field: "Target"}, {Field: "At", Desc: true}}},
}

// TestCreateGlobalIndexRoundTrips: a request and a reply of each state come back as they went out, the
// direction of each field included.
func TestCreateGlobalIndexRoundTrips(t *testing.T) {
	req := RingAdminRequest{Cmd: AdminCreateGlobalIndex, Database: "social", Name: "FollowersOf", Kinds: followersOf}
	raw, err := EncodeRingAdmin(req)
	if err != nil {
		t.Fatal(err)
	}
	if back, err := DecodeRingAdmin(raw); err != nil || !reflect.DeepEqual(back, req) {
		t.Errorf("DecodeRingAdmin = %+v, %v; want %+v", back, err, req)
	}
	for _, state := range []string{AdminIndexReady, AdminIndexBuilding, AdminIndexDropping} {
		reply := RingAdminReply{Cmd: AdminCreateGlobalIndex, GlobalIndex: &RingAdminGlobalIndex{Name: "FollowersOf", State: state, Kinds: followersOf}}
		raw, err := EncodeRingAdminReply(reply)
		if err != nil {
			t.Fatalf("%s: %v", state, err)
		}
		if back, err := DecodeRingAdminReply(raw); err != nil || !reflect.DeepEqual(back, reply) {
			t.Errorf("%s: DecodeRingAdminReply = %+v, %v; want %+v", state, back, err, reply)
		}
	}
}

// TestCreateGlobalIndexRefusals: each request the server would refuse for its shape is refused here, and
// kinds goes with no other command.
func TestCreateGlobalIndexRefusals(t *testing.T) {
	create := func(change func(*RingAdminRequest)) RingAdminRequest {
		req := RingAdminRequest{Cmd: AdminCreateGlobalIndex, Database: "social", Name: "FollowersOf", Kinds: followersOf}
		change(&req)
		return req
	}
	for name, refused := range map[string]struct {
		req  RingAdminRequest
		want string
	}{
		"no kinds":            {create(func(r *RingAdminRequest) { r.Kinds = nil }), "kinds is missing"},
		"no name":             {create(func(r *RingAdminRequest) { r.Name = "" }), "name is 0 bytes"},
		"a kind with no name": {create(func(r *RingAdminRequest) { r.Kinds = []RingAdminIndexKind{{}} }), "bucket is 0 bytes"},
		"an empty field": {create(func(r *RingAdminRequest) {
			r.Kinds = []RingAdminIndexKind{{Bucket: "Follow", Components: []RingAdminIndexComponent{{}}}}
		}), "names a field of 0 bytes"},
		"a confirm":              {create(func(r *RingAdminRequest) { r.Confirm = "FollowersOf" }), "also sets confirm"},
		"kinds on create_bucket": {RingAdminRequest{Cmd: AdminCreateBucket, Database: "d", Name: "B", Fields: []RingAdminField{}, Kinds: followersOf}, "also sets kinds"},
	} {
		if _, err := EncodeRingAdmin(refused.req); err == nil || !strings.Contains(err.Error(), refused.want) {
			t.Errorf("%s: answered %v, want a refusal containing %q", name, err, refused.want)
		}
	}
}

// TestCreateGlobalIndexReplyRefusals: a reply that is not one index with its kinds is refused, and no
// other command's reply carries an index.
func TestCreateGlobalIndexReplyRefusals(t *testing.T) {
	index := func(state string, kinds []RingAdminIndexKind) *RingAdminGlobalIndex {
		return &RingAdminGlobalIndex{Name: "FollowersOf", State: state, Kinds: kinds}
	}
	for name, reply := range map[string]RingAdminReply{
		"no index":           {Cmd: AdminCreateGlobalIndex},
		"an unknown state":   {Cmd: AdminCreateGlobalIndex, GlobalIndex: index("gone", followersOf)},
		"no kinds":           {Cmd: AdminCreateGlobalIndex, GlobalIndex: index(AdminIndexReady, nil)},
		"nine kinds":         {Cmd: AdminCreateGlobalIndex, GlobalIndex: index(AdminIndexReady, make([]RingAdminIndexKind, 9))},
		"a bucket id beside": {Cmd: AdminCreateGlobalIndex, GlobalIndex: index(AdminIndexReady, followersOf), BucketID: 7},
		"another command":    {Cmd: AdminShowBuckets, Buckets: []RingAdminListed{}, GlobalIndex: index(AdminIndexReady, followersOf)},
	} {
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("%s: the reply was accepted", name)
		}
	}
}
