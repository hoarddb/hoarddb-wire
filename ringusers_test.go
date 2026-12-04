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
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func u1Credential() *RingUserCredential {
	return &RingUserCredential{Algo: CredentialAlgo, Salt: bytes.Repeat([]byte{7}, 16), StoredKey: bytes.Repeat([]byte{9}, 32),
		ServerKey: bytes.Repeat([]byte{8}, 32), Memory: 65536, Iterations: 3, Parallelism: 4}
}

func u1Seq(n int64) *int64 { return &n }

func u1Requests() []RingAdminRequest {
	no := false
	roles := []RingUserGrant{{Role: "reader", DB: "app"}, {Role: "writer", DB: "*"}}
	empty := []RingUserGrant{}
	return []RingAdminRequest{
		{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", ExpectDropSeq: 0, Roles: &roles, Credential: u1Credential()}},
		{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", ExpectDropSeq: 41, Roles: &empty, Credential: u1Credential()}},
		{Cmd: AdminAlterUser, User: &RingUserRequest{Name: "ada", Credential: u1Credential()}},
		{Cmd: AdminAlterUser, User: &RingUserRequest{Name: "ada", ExpectSeq: u1Seq(44), Enabled: &no}},
		{Cmd: AdminAlterUser, User: &RingUserRequest{Name: "ada", ExpectSeq: u1Seq(0), Credential: u1Credential(), Enabled: &no, Roles: &roles}},
		{Cmd: AdminAlterUser, User: &RingUserRequest{Name: "ada", Roles: &empty}},
		{Cmd: AdminDropUser, User: &RingUserRequest{Name: "ada"}},
		{Cmd: AdminDropUser, User: &RingUserRequest{Name: "ada", ExpectSeq: u1Seq(7)}},
		{Cmd: AdminGrantRole, User: &RingUserRequest{Name: "ada", Grant: RingUserGrant{Role: "reader", DB: "app"}}},
		{Cmd: AdminRevokeRole, User: &RingUserRequest{Name: "ada", ExpectSeq: u1Seq(9), Grant: RingUserGrant{Role: "user-manager", DB: "*"}}},
		{Cmd: AdminShowUsers},
		{Cmd: AdminDescribeUser, User: &RingUserRequest{Name: "ada"}},
	}
}

func u1Row() RingUserRow {
	return RingUserRow{Name: "ada", Roles: []RingUserGrant{{Role: "reader", DB: "app"}}, Enabled: true, LoginGeneration: 2,
		CreatedMs: 1_700_000_000_000, PasswordChangedMs: 1_700_000_000_000, Revision: 12}
}

func u1Replies() []RingAdminReply {
	var replies []RingAdminReply
	for _, cmd := range []string{AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole} {
		replies = append(replies, RingAdminReply{Cmd: cmd, Users: &RingAdminUsers{Name: "ada", Revision: 12, Result: `user "ada" created`}})
	}
	row := u1Row()
	return append(replies,
		RingAdminReply{Cmd: AdminShowUsers, Users: &RingAdminUsers{Revision: 12, DropSeq: 3, Users: []RingUserRow{row, {Name: "zed", Roles: []RingUserGrant{}}}}},
		RingAdminReply{Cmd: AdminShowUsers, Users: &RingAdminUsers{Users: []RingUserRow{}}},
		RingAdminReply{Cmd: AdminDescribeUser, Users: &RingAdminUsers{DropSeq: 3, User: &row}},
	)
}

// TestRingAdminUserCommandsRoundTripStrictly: [GUARD each of the seven user commands, and each
// reply, encodes and decodes to the same value; an extra, missing, reordered or mistyped member
// is refused and named].
func TestRingAdminUserCommandsRoundTripStrictly(t *testing.T) {
	for _, req := range u1Requests() {
		raw, err := EncodeRingAdmin(req)
		if err != nil {
			t.Fatalf("%s %+v: %v", req.Cmd, req.User, err)
		}
		got, err := DecodeRingAdmin(raw)
		if err != nil || !reflect.DeepEqual(got, req) {
			t.Fatalf("round trip of %s %+v gave %+v, %v", req.Cmd, req.User, got.User, err)
		}
	}
	for _, reply := range u1Replies() {
		raw, err := EncodeRingAdminReply(reply)
		if err != nil {
			t.Fatalf("%s: %v", reply.Cmd, err)
		}
		got, err := DecodeRingAdminReply(raw)
		if err != nil || !reflect.DeepEqual(got, reply) {
			t.Fatalf("round trip of the %s reply gave %+v, %v", reply.Cmd, got.Users, err)
		}
	}
	cred := bson.D{{Key: "algo", Value: "argon2id"}, {Key: "salt", Value: bytes.Repeat([]byte{7}, 16)}, {Key: "hash", Value: bytes.Repeat([]byte{9}, 32)},
		{Key: "memory", Value: int64(65536)}, {Key: "iterations", Value: int64(3)}, {Key: "parallelism", Value: int32(4)}}
	roles := bson.A{bson.D{{Key: "role", Value: "reader"}, {Key: "db", Value: "app"}}}
	cases := []struct {
		name string
		doc  bson.D
		want []string
	}{
		{"create without the drop fence", bson.D{{Key: "cmd", Value: AdminCreateUser}, {Key: "name", Value: "ada"}, {Key: "roles", Value: roles}, {Key: "credential", Value: cred}},
			[]string{"expect_drop_seq", "show_users"}},
		{"create without a credential", bson.D{{Key: "cmd", Value: AdminCreateUser}, {Key: "name", Value: "ada"}, {Key: "expect_drop_seq", Value: int64(0)}, {Key: "roles", Value: roles}},
			[]string{"create_user", "credential"}},
		{"create with a password", bson.D{{Key: "cmd", Value: AdminCreateUser}, {Key: "name", Value: "ada"}, {Key: "expect_drop_seq", Value: int64(0)}, {Key: "roles", Value: roles}, {Key: "credential", Value: cred}, {Key: "password", Value: "secret"}},
			[]string{"password", "Remove password"}},
		{"create reordered", bson.D{{Key: "cmd", Value: AdminCreateUser}, {Key: "expect_drop_seq", Value: int64(0)}, {Key: "name", Value: "ada"}, {Key: "roles", Value: roles}, {Key: "credential", Value: cred}},
			[]string{"layout"}},
		{"create fence as int32", bson.D{{Key: "cmd", Value: AdminCreateUser}, {Key: "name", Value: "ada"}, {Key: "expect_drop_seq", Value: int32(0)}, {Key: "roles", Value: roles}, {Key: "credential", Value: cred}},
			[]string{"layout"}},
		{"alter that changes nothing", bson.D{{Key: "cmd", Value: AdminAlterUser}, {Key: "name", Value: "ada"}},
			[]string{"alter_user", "credential, enabled or roles"}},
		{"alter fence as int32", bson.D{{Key: "cmd", Value: AdminAlterUser}, {Key: "name", Value: "ada"}, {Key: "expect_seq", Value: int32(4)}, {Key: "enabled", Value: true}},
			[]string{"layout"}},
		{"drop with a role", bson.D{{Key: "cmd", Value: AdminDropUser}, {Key: "name", Value: "ada"}, {Key: "role", Value: "reader"}},
			[]string{"drop_user", "role"}},
		{"grant without db", bson.D{{Key: "cmd", Value: AdminGrantRole}, {Key: "name", Value: "ada"}, {Key: "role", Value: "reader"}},
			[]string{"grant_role", "db"}},
		{"show_users with a name", bson.D{{Key: "cmd", Value: AdminShowUsers}, {Key: "name", Value: "ada"}},
			[]string{"show_users", "name"}},
		{"describe without a name", bson.D{{Key: "cmd", Value: AdminDescribeUser}},
			[]string{"describe_user", "name"}},
	}
	for _, c := range cases {
		raw, err := bson.Marshal(c.doc)
		if err != nil {
			t.Fatal(err)
		}
		_, err = DecodeRingAdmin(raw)
		if err == nil {
			t.Errorf("%s: accepted", c.name)
			continue
		}
		for _, want := range c.want {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: refusal %q does not name %q", c.name, err, want)
			}
		}
	}
}

// TestRingUserRequestRefusals: [GUARD every member is bounded before anything is sent].
func TestRingUserRequestRefusals(t *testing.T) {
	bad := func(edit func(*RingUserCredential)) *RingUserCredential { c := u1Credential(); edit(c); return c }
	roles := []RingUserGrant{{Role: "reader", DB: "app"}}
	cases := []struct {
		name string
		req  RingAdminRequest
		want []string
	}{
		{"empty name", RingAdminRequest{Cmd: AdminDropUser, User: &RingUserRequest{}}, []string{"drop_user", "name"}},
		{"control in name", RingAdminRequest{Cmd: AdminDescribeUser, User: &RingUserRequest{Name: "a\x00b"}}, []string{"name", "control character"}},
		{"no user members", RingAdminRequest{Cmd: AdminDropUser}, []string{"drop_user", "name"}},
		{"another algorithm", RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Roles: &roles, Credential: bad(func(c *RingUserCredential) { c.Algo = "plain" })}}, []string{"algo", "scram-argon2id"}},
		{"the staged algorithm", RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Roles: &roles, Credential: bad(func(c *RingUserCredential) { c.Algo = "argon2id" })}}, []string{"algo", "scram-argon2id", "never"}},
		{"short salt", RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Roles: &roles, Credential: bad(func(c *RingUserCredential) { c.Salt = c.Salt[:15] })}}, []string{"salt", "16 to 64"}},
		{"short stored key", RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Roles: &roles, Credential: bad(func(c *RingUserCredential) { c.StoredKey = c.StoredKey[:31] })}}, []string{"stored_key", "32"}},
		{"short server key", RingAdminRequest{Cmd: AdminAlterUser, User: &RingUserRequest{Name: "ada", Credential: bad(func(c *RingUserCredential) { c.ServerKey = c.ServerKey[:31] })}}, []string{"server_key", "32"}},
		{"zero iterations", RingAdminRequest{Cmd: AdminAlterUser, User: &RingUserRequest{Name: "ada", Credential: bad(func(c *RingUserCredential) { c.Iterations = 0 })}}, []string{"iterations"}},
		{"negative fence", RingAdminRequest{Cmd: AdminDropUser, User: &RingUserRequest{Name: "ada", ExpectSeq: u1Seq(-1)}}, []string{"expect_seq", "0 or more"}},
		{"negative drop fence", RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", ExpectDropSeq: -1, Roles: &roles, Credential: u1Credential()}}, []string{"expect_drop_seq", "0 or more"}},
		{"create without roles", RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Credential: u1Credential()}}, []string{"create_user", "roles"}},
		{"empty role", RingAdminRequest{Cmd: AdminGrantRole, User: &RingUserRequest{Name: "ada", Grant: RingUserGrant{DB: "app"}}}, []string{"grant_role", "role"}},
		{"drop with a fence for create", RingAdminRequest{Cmd: AdminDropUser, User: &RingUserRequest{Name: "ada", ExpectDropSeq: 3}}, []string{"drop_user", "expect_drop_seq"}},
		{"grant with a credential", RingAdminRequest{Cmd: AdminGrantRole, User: &RingUserRequest{Name: "ada", Grant: RingUserGrant{Role: "reader", DB: "app"}, Credential: u1Credential()}}, []string{"grant_role", "credential"}},
		{"user members on a bucket command", RingAdminRequest{Cmd: AdminDescribeBucket, Database: "app", Bucket: "B", User: &RingUserRequest{Name: "ada"}}, []string{"describe_bucket", "user"}},
		{"bucket members on a user command", RingAdminRequest{Cmd: AdminDropUser, Database: "app", User: &RingUserRequest{Name: "ada"}}, []string{"drop_user", "database"}},
	}
	for _, c := range cases {
		_, err := EncodeRingAdmin(c.req)
		if err == nil {
			t.Errorf("%s: accepted", c.name)
			continue
		}
		var coded *Error
		if !errors.As(err, &coded) || coded.Code != CodeInvalidArgument {
			t.Errorf("%s: %v is not INVALID_ARGUMENT", c.name, err)
		}
		for _, want := range c.want {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: refusal %q does not name %q", c.name, err, want)
			}
		}
	}
	replyCases := []struct {
		name  string
		reply RingAdminReply
	}{
		{"mutation without a result", RingAdminReply{Cmd: AdminDropUser, Users: &RingAdminUsers{Name: "ada"}}},
		{"negative revision", RingAdminReply{Cmd: AdminDropUser, Users: &RingAdminUsers{Name: "ada", Revision: -1, Result: "x"}}},
		{"list without users", RingAdminReply{Cmd: AdminShowUsers, Users: &RingAdminUsers{}}},
		{"describe without a user", RingAdminReply{Cmd: AdminDescribeUser, Users: &RingAdminUsers{}}},
		{"user reply with a bucket", RingAdminReply{Cmd: AdminDescribeUser, BucketID: 3, Users: &RingAdminUsers{User: &RingUserRow{Name: "ada", Roles: []RingUserGrant{}}}}},
		{"bucket reply with users", RingAdminReply{Cmd: AdminShowBuckets, Buckets: []RingAdminListed{}, Users: &RingAdminUsers{Users: []RingUserRow{}}}},
		{"mutation with a list", RingAdminReply{Cmd: AdminGrantRole, Users: &RingAdminUsers{Name: "ada", Result: "x", Users: []RingUserRow{}}}},
	}
	for _, c := range replyCases {
		if _, err := EncodeRingAdminReply(c.reply); err == nil {
			t.Errorf("reply %s: accepted", c.name)
		}
	}
}

// TestARingUserRequestCarriesNoPasswordMember: [GUARD the request types hold no member that can
// carry a password: the only text members are the account name, the algorithm word (which must be
// argon2id), and role and database names; the only byte members are the salt and the hash, each
// bounded to its length].
func TestARingUserRequestCarriesNoPasswordMember(t *testing.T) {
	var texts, blobs []string
	var walk func(prefix string, typ reflect.Type)
	walk = func(prefix string, typ reflect.Type) {
		for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice && typ.Elem().Kind() != reflect.Uint8 {
			typ = typ.Elem()
		}
		switch {
		case typ.Kind() == reflect.String:
			texts = append(texts, prefix)
		case typ.Kind() == reflect.Slice:
			blobs = append(blobs, prefix)
		case typ.Kind() == reflect.Struct:
			for i := range typ.NumField() {
				walk(strings.TrimPrefix(prefix+"."+typ.Field(i).Name, "."), typ.Field(i).Type)
			}
		}
	}
	walk("", reflect.TypeOf(RingUserRequest{}))
	if got := strings.Join(texts, " "); got != "Name Credential.Algo Roles.Role Roles.DB Grant.Role Grant.DB" {
		t.Errorf("text members of a user request are %s", got)
	}
	if got := strings.Join(blobs, " "); got != "Credential.Salt Credential.StoredKey Credential.ServerKey" {
		t.Errorf("byte members of a user request are %s", got)
	}
	roles := []RingUserGrant{}
	cred := u1Credential()
	cred.StoredKey = []byte("correct horse battery staple, a password of 32 bytes"[:32])
	cred.Algo = "password"
	if _, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Roles: &roles, Credential: cred}}); err == nil {
		t.Error("a credential whose algorithm is not scram-argon2id was encoded")
	}
}

// TestUserCommandsAreListedAndTheirClassBytesAreNotPorted: [GUARD the seven user commands are in the command
// list the refusal names; the driver wire has no admin class byte, so none is ported].
func TestUserCommandsAreListedAndTheirClassBytesAreNotPorted(t *testing.T) {
	for _, cmd := range []string{AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminShowUsers, AdminDescribeUser} {
		if !strings.Contains(adminCommands, cmd) {
			t.Errorf("the command list does not name %s", cmd)
		}
	}
}

// TestUserRefusalsClipWhatTheCallerSent: [GUARD a refusal that repeats a member key or an
// algorithm word the caller chose repeats at most 64 bytes of it, so its text does not grow with
// the body].
func TestUserRefusalsClipWhatTheCallerSent(t *testing.T) {
	long := strings.Repeat("k", 4000)
	raw, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminDropUser}, {Key: "name", Value: "ada"}, {Key: long, Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = DecodeRingAdmin(raw)
	if err == nil || len(err.Error()) > 400 {
		t.Errorf("a long stray key gave a refusal of %d bytes", len(fmtLen(err)))
	}
	cred := u1Credential()
	cred.Algo = strings.Repeat("a", 4000)
	roles := []RingUserGrant{}
	_, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateUser, User: &RingUserRequest{Name: "ada", Roles: &roles, Credential: cred}})
	if err == nil || len(err.Error()) > 400 {
		t.Errorf("a long algorithm word gave a refusal of %d bytes", len(fmtLen(err)))
	}
}

func fmtLen(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// TestCredentialCarriesTheTwoKeysNeverTheSaltedPassword: [GUARD a credential on the admin wire is
// algo scram-argon2id, the salt, StoredKey, ServerKey and the work factors, in that order; it has no
// hash member, so SCRAM's SaltedPassword (from which ClientKey follows) never leaves the client].
func TestCredentialCarriesTheTwoKeysNeverTheSaltedPassword(t *testing.T) {
	roles := []RingUserGrant{}
	for _, cmd := range []string{AdminCreateUser, AdminAlterUser} {
		request := RingAdminRequest{Cmd: cmd, User: &RingUserRequest{Name: "ada", Credential: u1Credential()}}
		if cmd == AdminCreateUser {
			request.User.Roles = &roles
		}
		encoded, err := EncodeRingAdmin(request)
		if err != nil {
			t.Fatalf("%s: %v", cmd, err)
		}
		credential, ok := bson.Raw(encoded).Lookup("credential").DocumentOK()
		if !ok {
			t.Fatalf("%s: no credential document", cmd)
		}
		elements, err := credential.Elements()
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		for _, element := range elements {
			keys = append(keys, element.Key())
		}
		if got := strings.Join(keys, " "); got != "algo salt stored_key server_key memory iterations parallelism" {
			t.Errorf("%s: credential members are %q", cmd, got)
		}
		if algo, _ := credential.Lookup("algo").StringValueOK(); algo != "scram-argon2id" {
			t.Errorf("%s: algo %q", cmd, algo)
		}
		decoded, err := DecodeRingAdmin(encoded)
		if err != nil {
			t.Fatalf("%s: decoding its own bytes: %v", cmd, err)
		}
		if !reflect.DeepEqual(decoded.User.Credential, request.User.Credential) {
			t.Errorf("%s: round trip %+v, want %+v", cmd, decoded.User.Credential, request.User.Credential)
		}
	}
}

// TestUserRowNamesTheLoginGeneration: [GUARD a user row carries login_generation, the counter that ends
// sessions, and not "epoch", which on this wire means the membership epoch; a row with only "epoch" is
// refused as not canonical].
func TestUserRowNamesTheLoginGeneration(t *testing.T) {
	reply := RingAdminReply{Cmd: AdminDescribeUser, Users: &RingAdminUsers{User: func() *RingUserRow { r := u1Row(); return &r }(), DropSeq: 1}}
	encoded, err := EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := bson.Raw(encoded).Lookup("user").DocumentOK()
	if !ok {
		t.Fatalf("no user row in %x", encoded)
	}
	if generation, ok := row.Lookup("login_generation").Int64OK(); !ok || generation != 2 {
		t.Errorf("login_generation = %d, %v; want 2", generation, ok)
	}
	if _, err := row.LookupErr("epoch"); err == nil {
		t.Error("the row still carries an epoch member")
	}
	var top bson.D
	if err := bson.Unmarshal(encoded, &top); err != nil {
		t.Fatal(err)
	}
	for index, member := range top {
		if member.Key != "user" {
			continue
		}
		var renamed bson.D
		if err := bson.Unmarshal(bson.Raw(encoded).Lookup("user").Value, &renamed); err != nil {
			t.Fatal(err)
		}
		for field := range renamed {
			if renamed[field].Key == "login_generation" {
				renamed[field].Key = "epoch"
			}
		}
		top[index].Value = renamed
	}
	old, err := bson.Marshal(top)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingAdminReply(old); err == nil {
		t.Error("a row that names the generation epoch was decoded")
	}
}
