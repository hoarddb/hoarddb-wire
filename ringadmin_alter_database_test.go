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
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func rfOf(value int32) *int32 { return &value }

// TestAlterDatabaseRequestRoundTrips: A2. alter_database is cmd, database and rf, in that order, and the
// decoder gives back what the encoder wrote.
func TestAlterDatabaseRequestRoundTrips(t *testing.T) {
	request := RingAdminRequest{Cmd: AdminAlterDatabase, Database: "app", RF: rfOf(3)}
	raw, err := EncodeRingAdmin(request)
	if err != nil {
		t.Fatal(err)
	}
	want, err := bson.Marshal(bson.D{{Key: "cmd", Value: "alter_database"}, {Key: "database", Value: "app"}, {Key: "rf", Value: int32(3)}})
	if err != nil || string(raw) != string(want) {
		t.Fatalf("the request is %x, want %x (%v)", raw, want, err)
	}
	got, err := DecodeRingAdmin(raw)
	if err != nil || got.Cmd != AdminAlterDatabase || got.Database != "app" || got.RF == nil || *got.RF != 3 {
		t.Fatalf("the request decoded to %+v, %v", got, err)
	}
}

// TestAlterDatabaseRequestRefusals: the driver sends no rf rule of its own (the server names the rules), but a
// request of the wrong shape is never written: no rf, a factor under 1, no database, or another command's member.
func TestAlterDatabaseRequestRefusals(t *testing.T) {
	cases := map[string]RingAdminRequest{
		"no rf":           {Cmd: AdminAlterDatabase, Database: "app"},
		"rf of 0":         {Cmd: AdminAlterDatabase, Database: "app", RF: rfOf(0)},
		"no database":     {Cmd: AdminAlterDatabase, RF: rfOf(2)},
		"a stray name":    {Cmd: AdminAlterDatabase, Database: "app", RF: rfOf(2), Name: "x"},
		"a stray storage": {Cmd: AdminAlterDatabase, Database: "app", RF: rfOf(2), Storage: AdminStorageDisk},
	}
	for name, request := range cases {
		if _, err := EncodeRingAdmin(request); err == nil {
			t.Errorf("%s was encoded", name)
		}
	}
	for _, member := range []bson.E{{Key: "name", Value: "x"}} {
		raw, err := bson.Marshal(bson.D{{Key: "cmd", Value: "alter_database"}, {Key: "database", Value: "app"}, {Key: "rf", Value: int32(2)}, member})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := DecodeRingAdmin(raw); err == nil {
			t.Errorf("a request with %s was decoded", member.Key)
		}
	}
	int64RF, err := bson.Marshal(bson.D{{Key: "cmd", Value: "alter_database"}, {Key: "database", Value: "app"}, {Key: "rf", Value: int64(2)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingAdmin(int64RF); err == nil {
		t.Error("an rf written as int64 was decoded")
	}
}

// TestAlterDatabaseReplyRoundTripsAndIsChecked: database_id, rf, was_rf, copies_ready and copies_total, all
// written; the factor is only ever raised and the total is at least 1.
func TestAlterDatabaseReplyRoundTripsAndIsChecked(t *testing.T) {
	reply := RingAdminReply{Cmd: AdminAlterDatabase, DatabaseID: 7, RF: 3, WasRF: 1, CopiesReady: 0, CopiesTotal: 16384}
	raw, err := EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRingAdminReply(raw)
	if err != nil || !reflect.DeepEqual(got, reply) {
		t.Fatalf("the reply decoded to %+v, %v", got, err)
	}
	for name, bad := range map[string]RingAdminReply{
		"ready above total": {Cmd: AdminAlterDatabase, DatabaseID: 7, RF: 3, WasRF: 1, CopiesReady: 5, CopiesTotal: 4},
		"a total under 1":   {Cmd: AdminAlterDatabase, DatabaseID: 7, RF: 3, WasRF: 1, CopiesTotal: 0},
		"was_rf above rf":   {Cmd: AdminAlterDatabase, DatabaseID: 7, RF: 2, WasRF: 3, CopiesTotal: 4},
		"no database id":    {Cmd: AdminAlterDatabase, RF: 2, WasRF: 1, CopiesTotal: 4},
		"a stray storage":   {Cmd: AdminAlterDatabase, DatabaseID: 7, RF: 3, WasRF: 1, CopiesTotal: 4, Storage: AdminStorageDisk},
	} {
		if _, err := EncodeRingAdminReply(bad); err == nil {
			t.Errorf("%s was encoded", name)
		}
	}
}

// TestDescribeDatabaseProgress: the optional pair is both omitempty. A database still copying with none ready
// carries copies_total alone and decodes; ready above total, and was_rf on a describe_database, are refused.
func TestDescribeDatabaseProgress(t *testing.T) {
	listed := []RingAdminListed{{Name: "User", BucketID: 0x1f4a2c9b7de30015, State: "active"}}
	base := RingAdminReply{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 3, Storage: AdminStorageDisk, Buckets: listed}
	copying := base
	copying.CopiesTotal = 24576
	raw, err := EncodeRingAdminReply(copying)
	if err != nil {
		t.Fatal(err)
	}
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, member := range members {
		names[member.Key()] = true
	}
	if !names["copies_total"] || names["copies_ready"] {
		t.Fatalf("a database with none ready writes members %v: copies_total without copies_ready", names)
	}
	got, err := DecodeRingAdminReply(raw)
	if err != nil || got.CopiesTotal != 24576 || got.CopiesReady != 0 {
		t.Fatalf("the 0-of-N reply decoded to %+v, %v", got, err)
	}
	half := base
	half.CopiesReady, half.CopiesTotal = 8, 24576
	raw, err = EncodeRingAdminReply(half)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeRingAdminReply(raw); err != nil || got.CopiesReady != 8 {
		t.Fatalf("a half-copied reply decoded to %+v, %v", got, err)
	}
	if plain, err := EncodeRingAdminReply(base); err != nil {
		t.Fatal(err)
	} else if members, _ := bson.Raw(plain).Elements(); len(members) != 6 {
		t.Fatalf("the frozen describe_database reply gained members: %d", len(members))
	}
	for name, bad := range map[string]RingAdminReply{
		"ready above total": func() RingAdminReply { r := base; r.CopiesReady, r.CopiesTotal = 3, 2; return r }(),
		"was_rf":            func() RingAdminReply { r := base; r.WasRF = 1; return r }(),
	} {
		if _, err := EncodeRingAdminReply(bad); err == nil {
			t.Errorf("%s was encoded", name)
		}
	}
}

// TestWasRFOnDescribeNodeIsStillRefused: with alter_database known, was_rf is a known member of another command,
// so the lenient decode of A10 refuses it on a describe_node reply instead of skipping it.
func TestWasRFOnDescribeNodeIsStillRefused(t *testing.T) {
	plain := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(3)}, hostMember())
	stray := withMembers(t, plain, insertBefore("cluster_version", bson.E{Key: "was_rf", Value: int32(1)}))
	if _, err := DecodeRingAdminReply(stray); err == nil {
		t.Error("was_rf on a describe_node reply was accepted")
	}
}
