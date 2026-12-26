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
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// dropVectorRow is the part of a v1.json row these tests read.
type dropVectorRow struct {
	Request, Response []byte
	// Message is the message of the row's ERROR payload, empty on an exchange that succeeds.
	Message string
}

// dropVectorRows reads the named rows of the shared corpus, which the server's generator writes.
func dropVectorRows(t *testing.T, names ...string) map[string]dropVectorRow {
	t.Helper()
	text, err := os.ReadFile("testdata/driver-vectors/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []struct {
			Name    string `json:"name"`
			Request *struct {
				PayloadHex string `json:"payload_hex"`
			} `json:"request"`
			Response *struct {
				PayloadHex  string `json:"payload_hex"`
				PayloadJSON struct {
					Message string `json:"message"`
				} `json:"payload_json"`
			} `json:"response"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	rows := map[string]dropVectorRow{}
	for _, vector := range file.Vectors {
		if !slices.Contains(names, vector.Name) || vector.Request == nil {
			continue
		}
		request, err := hex.DecodeString(vector.Request.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		row := dropVectorRow{Request: request}
		// A row the codec refuses holds a request and no reply.
		if vector.Response != nil {
			if row.Response, err = hex.DecodeString(vector.Response.PayloadHex); err != nil {
				t.Fatal(err)
			}
			row.Message = vector.Response.PayloadJSON.Message
		}
		rows[vector.Name] = row
	}
	for _, name := range names {
		if _, ok := rows[name]; !ok {
			t.Fatalf("v1.json holds no exchange named %q: take the server's current vectors", name)
		}
	}
	return rows
}

// A drop_database is {cmd, database, confirm}, confirm right after the name it repeats, and its
// reply is the id, the state "dropping" and the two counts: the bytes of the server's row.
func TestADropDatabaseCarriesItsConfirmThroughTheCodec(t *testing.T) {
	const name = "ring admin: drop a database"
	row := dropVectorRows(t, name)[name]
	request := RingAdminRequest{Cmd: AdminDropDatabase, Database: "app", Confirm: "app"}
	raw, err := EncodeRingAdmin(request)
	if err != nil {
		t.Fatalf("EncodeRingAdmin refused a drop_database with its confirm: %v", err)
	}
	if !bytes.Equal(raw, row.Request) {
		t.Fatalf("the request is\n     %x\nwant %x, the server's row", raw, row.Request)
	}
	decoded, err := DecodeRingAdmin(row.Request)
	if err != nil || !reflect.DeepEqual(decoded, request) {
		t.Fatalf("DecodeRingAdmin read %+v, %v; want %+v", decoded, err, request)
	}

	reply, err := DecodeRingAdminReply(row.Response)
	if err != nil {
		t.Fatalf("DecodeRingAdminReply refused the server's drop_database reply: %v", err)
	}
	want := RingAdminReply{Cmd: AdminDropDatabase, DatabaseID: 1, State: "dropping", GrantsKept: 3, LoginsKept: 2}
	if !reflect.DeepEqual(reply, want) {
		t.Fatalf("the reply is %+v, want %+v", reply, want)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || !bytes.Equal(again, row.Response) {
		t.Fatalf("EncodeRingAdminReply wrote %x, %v; want the bytes it read", again, err)
	}
	if !slices.Contains(AdminCommands(), AdminDropDatabase) {
		t.Errorf("AdminCommands does not list %s", AdminDropDatabase)
	}
}

// A drop without its confirm is refused by the codec, on the way out and on the way in, in the
// words the server answers.
func TestADropDatabaseWithoutItsConfirmIsRefused(t *testing.T) {
	const name = "ring admin refused: a drop database without its confirm"
	row := dropVectorRows(t, name)[name]
	if !strings.Contains(row.Message, "confirm is missing") || !strings.Contains(row.Message, "Nothing was dropped") {
		t.Fatalf("the row's refusal is %q; it should say the confirm is missing and nothing was dropped", row.Message)
	}
	_, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminDropDatabase, Database: "app"})
	if err == nil || err.Error() != row.Message {
		t.Errorf("EncodeRingAdmin answered\n     %v\nwant %s", err, row.Message)
	}
	if _, err := DecodeRingAdmin(row.Request); err == nil || err.Error() != row.Message {
		t.Errorf("DecodeRingAdmin answered\n     %v\nwant %s", err, row.Message)
	}
}

// The confirm is the database's name byte for byte: a shorter name, another case and a longer
// name are each refused naming the confirm that would drop it.
func TestADropDatabaseWhoseConfirmIsAnotherNameIsRefused(t *testing.T) {
	const name = "ring admin refused: a drop database whose confirm is another name"
	row := dropVectorRows(t, name)[name]
	_, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminDropDatabase, Database: "app", Confirm: "ap"})
	if err == nil || err.Error() != row.Message {
		t.Errorf("EncodeRingAdmin answered\n     %v\nwant %s", err, row.Message)
	}
	if _, err := DecodeRingAdmin(row.Request); err == nil || err.Error() != row.Message {
		t.Errorf("DecodeRingAdmin answered\n     %v\nwant %s", err, row.Message)
	}
	for _, confirm := range []string{"App", "app2", "app ", "\u0430pp"} {
		_, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminDropDatabase, Database: "app", Confirm: confirm})
		if err == nil || !strings.Contains(err.Error(), `send confirm "app" to drop it`) || !strings.Contains(err.Error(), "Nothing was dropped") {
			t.Errorf("confirm %q: answered %v, want a refusal that names the confirm to send", confirm, err)
		}
	}
	// A drop_bucket keeps its own words.
	_, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminDropBucket, Database: "app", Bucket: "User", Confirm: "user"})
	if err == nil || !strings.Contains(err.Error(), `drop_bucket: confirm is "user" and the bucket is "User"`) {
		t.Errorf("a drop_bucket with another confirm answered %v", err)
	}
}

// The two drops are the only commands that take a confirm, and a drop_database takes nothing
// but its database and its confirm.
func TestOnlyDropCommandsTakeAConfirm(t *testing.T) {
	for _, cmd := range AdminCommands() {
		if cmd == AdminDropBucket || cmd == AdminDropDatabase {
			continue
		}
		if _, err := EncodeRingAdmin(RingAdminRequest{Cmd: cmd, Database: "app", Name: "app", Confirm: "app"}); err == nil {
			t.Errorf("%s took a confirm", cmd)
		}
	}
	rf := int32(2)
	strays := map[string]RingAdminRequest{
		"name":             {Cmd: AdminDropDatabase, Database: "app", Confirm: "app", Name: "app"},
		"bucket":           {Cmd: AdminDropDatabase, Database: "app", Confirm: "app", Bucket: "User"},
		"expect_bucket_id": {Cmd: AdminDropDatabase, Database: "app", Confirm: "app", ExpectBucketID: 7},
		"rf":               {Cmd: AdminDropDatabase, Database: "app", Confirm: "app", RF: &rf},
	}
	for member, request := range strays {
		if _, err := EncodeRingAdmin(request); err == nil || !strings.Contains(err.Error(), member) {
			t.Errorf("a drop_database with %s answered %v, want a refusal naming the member", member, err)
		}
	}
	if _, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminDropDatabase, Confirm: "app"}); err == nil {
		t.Error("a drop_database with no database was encoded")
	}
}

// grants_kept and logins_kept are a drop_database reply's alone, both always written, and the
// reply is nothing but the id, the state "dropping" and the two counts.
func TestOnlyADropDatabaseReplyCarriesTheKeptCounts(t *testing.T) {
	for _, cmd := range AdminCommands() {
		if cmd == AdminDropDatabase {
			continue
		}
		if _, err := EncodeRingAdminReply(RingAdminReply{Cmd: cmd, GrantsKept: 1}); err == nil || !strings.Contains(err.Error(), "only drop_database answers with") {
			t.Errorf("a %s reply with grants_kept answered %v, want it refused as a drop_database member", cmd, err)
		}
		if _, err := EncodeRingAdminReply(RingAdminReply{Cmd: cmd, LoginsKept: 1}); err == nil || !strings.Contains(err.Error(), "only drop_database answers with") {
			t.Errorf("a %s reply with logins_kept answered %v, want it refused as a drop_database member", cmd, err)
		}
	}
	none, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDropDatabase, DatabaseID: 7, State: "dropping"})
	if err != nil {
		t.Fatalf("a drop_database reply that kept nothing was refused: %v", err)
	}
	if !bytes.Contains(none, []byte("grants_kept\x00")) || !bytes.Contains(none, []byte("logins_kept\x00")) {
		t.Errorf("a drop_database reply that kept nothing leaves a count out: %x", none)
	}
	bad := map[string]RingAdminReply{
		"another state":      {Cmd: AdminDropDatabase, DatabaseID: 7, State: "active"},
		"no state":           {Cmd: AdminDropDatabase, DatabaseID: 7},
		"database id 0":      {Cmd: AdminDropDatabase, State: "dropping"},
		"a negative count":   {Cmd: AdminDropDatabase, DatabaseID: 7, State: "dropping", GrantsKept: -1},
		"a bucket id beside": {Cmd: AdminDropDatabase, DatabaseID: 7, State: "dropping", BucketID: 9},
	}
	for name, reply := range bad {
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("%s: the drop_database reply %+v was encoded", name, reply)
		}
	}
}

// The row that shows an unknown command carries a word no release ever served, so it cannot
// become a command later, as drop_database did.
func TestTheUnknownCommandRowUsesAWordThatIsNotACommand(t *testing.T) {
	const name = "ring admin refused: an unknown command"
	row := dropVectorRows(t, name)[name]
	_, err := DecodeRingAdmin(row.Request)
	if err == nil || !strings.Contains(err.Error(), "is not an admin command") {
		t.Fatalf("DecodeRingAdmin of the unknown-command row answered %v, want it refused as not an admin command", err)
	}
	for _, cmd := range AdminCommands() {
		if strings.Contains(err.Error(), `cmd "`+cmd+`"`) {
			t.Errorf("the unknown-command row sends %q, which is an admin command", cmd)
		}
		if !strings.Contains(err.Error(), cmd) {
			t.Errorf("the refusal %q does not list the command %q", err, cmd)
		}
	}
}
