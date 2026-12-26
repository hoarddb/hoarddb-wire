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
)

// The four rows the server's generator writes for a database with a key of its own.
const (
	encryptedCreateRow       = "ring admin: create an encrypted database"
	encryptedDescribeRow     = "ring admin: describe an encrypted database"
	encryptedShowRow         = "ring admin: show databases with an encrypted one"
	encryptedMemoryCreateRow = "ring admin: create an encrypted memory database"
)

// A create_database that asks for encryption is {cmd, name, encryption: true}, and its reply
// names encryption after storage: the bytes of the server's row, both ways.
func TestAnEncryptedCreateCarriesTheMemberThroughTheCodec(t *testing.T) {
	row := dropVectorRows(t, encryptedCreateRow)[encryptedCreateRow]
	request := RingAdminRequest{Cmd: AdminCreateDatabase, Name: "vault", Encryption: true}
	raw, err := EncodeRingAdmin(request)
	if err != nil {
		t.Fatalf("EncodeRingAdmin refused a create_database with encryption: %v", err)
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
		t.Fatalf("DecodeRingAdminReply refused the server's reply: %v", err)
	}
	want := RingAdminReply{Cmd: AdminCreateDatabase, DatabaseID: 3, RF: 1, Storage: "disk", Encryption: true}
	if !reflect.DeepEqual(reply, want) {
		t.Fatalf("the reply is %+v, want %+v", reply, want)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || !bytes.Equal(again, row.Response) {
		t.Fatalf("EncodeRingAdminReply wrote %x, %v; want the bytes it read", again, err)
	}
}

// A create that asks for no encryption is the document every earlier build sent: false leaves
// the member out of the request and of the reply, so an older server never sees it.
func TestACreateWithoutEncryptionLeavesTheMemberOut(t *testing.T) {
	const plain = "ring admin: create a database"
	row := dropVectorRows(t, plain)[plain]
	request, err := DecodeRingAdmin(row.Request)
	if err != nil {
		t.Fatal(err)
	}
	if request.Encryption {
		t.Fatalf("the plain create decoded with Encryption true: %+v", request)
	}
	raw, err := EncodeRingAdmin(request)
	if err != nil || !bytes.Equal(raw, row.Request) {
		t.Fatalf("EncodeRingAdmin wrote %x, %v; want the plain row's bytes %x", raw, err, row.Request)
	}
	if bytes.Contains(raw, []byte("encryption")) {
		t.Fatalf("a create without encryption names the member: %x", raw)
	}
	reply, err := DecodeRingAdminReply(row.Response)
	if err != nil || reply.Encryption {
		t.Fatalf("the plain create's reply decoded as %+v, %v; want Encryption false", reply, err)
	}
}

// describe_database answers encryption true after storage for an encrypted database, and the
// reply writes back to the bytes it was read from.
func TestADescribeOfAnEncryptedDatabaseCarriesTheMark(t *testing.T) {
	row := dropVectorRows(t, encryptedDescribeRow)[encryptedDescribeRow]
	reply, err := DecodeRingAdminReply(row.Response)
	if err != nil {
		t.Fatalf("DecodeRingAdminReply refused the server's reply: %v", err)
	}
	if !reply.Encryption || reply.Name != "vault" || reply.DatabaseID != 3 || reply.Storage != "disk" || len(reply.Buckets) != 1 {
		t.Fatalf("the reply is %+v; want vault, id 3, on disk, encrypted, one bucket", reply)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || !bytes.Equal(again, row.Response) {
		t.Fatalf("EncodeRingAdminReply wrote %x, %v; want the bytes it read", again, err)
	}
}

// A show_databases row carries encryption true after rf for an encrypted database and leaves it
// out for any other.
func TestAShowDatabasesRowCarriesTheMark(t *testing.T) {
	row := dropVectorRows(t, encryptedShowRow)[encryptedShowRow]
	reply, err := DecodeRingAdminReply(row.Response)
	if err != nil {
		t.Fatalf("DecodeRingAdminReply refused the server's reply: %v", err)
	}
	want := []RingAdminDatabase{{Name: "app", DatabaseID: 1, RF: 2}, {Name: "vault", DatabaseID: 3, RF: 1, Encryption: true}}
	if !reflect.DeepEqual(reply.Databases, want) {
		t.Fatalf("the rows are %+v, want %+v", reply.Databases, want)
	}
	again, err := EncodeRingAdminReply(reply)
	if err != nil || !bytes.Equal(again, row.Response) {
		t.Fatalf("EncodeRingAdminReply wrote %x, %v; want the bytes it read", again, err)
	}
}

// The codec passes an encrypted memory create through: whether a database may be both is the
// server's rule, and its refusal is the row's answer.
func TestAnEncryptedMemoryCreateIsTheServersToRefuse(t *testing.T) {
	row := dropVectorRows(t, encryptedMemoryCreateRow)[encryptedMemoryCreateRow]
	request := RingAdminRequest{Cmd: AdminCreateDatabase, Name: "vault", Storage: "memory", Encryption: true}
	raw, err := EncodeRingAdmin(request)
	if err != nil || !bytes.Equal(raw, row.Request) {
		t.Fatalf("EncodeRingAdmin wrote %x, %v; want the server's row %x", raw, err, row.Request)
	}
	if !strings.Contains(row.Message, "cannot be a memory database") {
		t.Fatalf("the row's refusal is %q; it should say an encrypted database cannot be a memory database", row.Message)
	}
}

// Only create_database takes encryption: on any other command the codec refuses it by name, on
// the way out, so a driver cannot ask to encrypt a database that exists.
func TestEncryptionOnAnotherCommandIsRefused(t *testing.T) {
	requests := []RingAdminRequest{
		{Cmd: AdminAlterDatabase, Database: "app", RF: rfOf(2), Encryption: true},
		{Cmd: AdminCreateBucket, Database: "app", Name: "User", Fields: []RingAdminField{}, Encryption: true},
		{Cmd: AdminDescribeDatabase, Database: "app", Encryption: true},
		{Cmd: AdminShowDatabases, Encryption: true},
	}
	for _, request := range requests {
		_, err := EncodeRingAdmin(request)
		if err == nil || !strings.Contains(err.Error(), "encryption") {
			t.Errorf("%s with encryption: EncodeRingAdmin answered %v, want a refusal that names encryption", request.Cmd, err)
		}
	}
}

// A reply that is not a create, a describe or a show of databases never carries the mark.
func TestEncryptionOnAnotherReplyIsRefused(t *testing.T) {
	replies := []RingAdminReply{
		{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 2, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, Encryption: true},
		{Cmd: AdminDropDatabase, DatabaseID: 3, State: "dropping", Encryption: true},
	}
	for _, reply := range replies {
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("a %s reply with encryption was written; want a refusal", reply.Cmd)
		}
	}
}
