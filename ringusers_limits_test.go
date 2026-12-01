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
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// serverLimits is driver-vectors/server-limits.json, which next's vector generator writes from the server's
// authrules and user wire. It is the one place this module learns the server's user limits, so a limit the server
// changes fails the test below instead of splitting the two sides.
type serverLimits struct {
	Format             string `json:"format"`
	MaxUsers           int64  `json:"max_users"`
	MaxUserGrants      int64  `json:"max_user_grants"`
	MaxUserResultBytes int64  `json:"max_user_result_bytes"`
	MaxManyElements    int64  `json:"max_many_elements"`
	MinSaltLen         int64  `json:"min_salt_len"`
	MaxSaltLen         int64  `json:"max_salt_len"`
	Argon2HashLen      int64  `json:"argon2_hash_len"`
	MinArgon2Memory    int64  `json:"min_argon2_memory_kib"`
	MaxArgon2Memory    int64  `json:"max_argon2_memory_kib"`
	MinArgon2Passes    int64  `json:"min_argon2_iterations"`
	MaxArgon2Passes    int64  `json:"max_argon2_iterations"`
	MinArgon2Threads   int64  `json:"min_argon2_threads"`
	MaxArgon2Threads   int64  `json:"max_argon2_threads"`
}

func readServerLimits(t *testing.T) serverLimits {
	t.Helper()
	raw, err := os.ReadFile("testdata/driver-vectors/server-limits.json")
	if err != nil {
		t.Fatalf("reading server-limits.json: %v. It is written by next's cmd/gen-testvectors and copied beside v1.json", err)
	}
	var limits serverLimits
	if err := json.Unmarshal(raw, &limits); err != nil {
		t.Fatalf("server-limits.json: %v", err)
	}
	if limits.Format != "hoarddb-server-limits/1" {
		t.Fatalf("server-limits.json has format %q, and this test reads hoarddb-server-limits/1", limits.Format)
	}
	return limits
}

// TestUserLimitsEqualTheServersLimits: A1 item 1. Every user limit the codec holds equals the number the server
// wrote into server-limits.json.
func TestUserLimitsEqualTheServersLimits(t *testing.T) {
	limits := readServerLimits(t)
	for _, pair := range []struct {
		name      string
		got, want int64
	}{
		{"MaxUsers", MaxUsers, limits.MaxUsers},
		{"MaxUserGrants", MaxUserGrants, limits.MaxUserGrants},
		{"MaxUserResult", MaxUserResult, limits.MaxUserResultBytes},
		{"MinSaltLen", MinSaltLen, limits.MinSaltLen},
		{"MaxSaltLen", MaxSaltLen, limits.MaxSaltLen},
		{"Argon2HashLen", Argon2HashLen, limits.Argon2HashLen},
	} {
		if pair.got != pair.want {
			t.Errorf("%s is %d and the server's limit is %d: the server changed it, so change the driver with it", pair.name, pair.got, pair.want)
		}
	}
}

// TestManyLimitEqualsTheServers: MaxManyElements equals the number the server wrote into
// server-limits.json from its own constant, so a server that moves the bound fails here before it splits the sides.
func TestManyLimitEqualsTheServers(t *testing.T) {
	if limits := readServerLimits(t); MaxManyElements != limits.MaxManyElements {
		t.Errorf("MaxManyElements is %d and the server's limit is %d: the server changed it, so change the driver with it", MaxManyElements, limits.MaxManyElements)
	}
}

// TestCredentialWorkFactorsSitInsideTheServersWindow: the factors this driver derives with are the floor of
// the window the server accepts, so a server that moves its window fails here first.
func TestCredentialWorkFactorsSitInsideTheServersWindow(t *testing.T) {
	limits := readServerLimits(t)
	for _, pair := range []struct {
		name          string
		got, min, max int64
	}{
		{"CredentialMemoryKiB", CredentialMemoryKiB, limits.MinArgon2Memory, limits.MaxArgon2Memory},
		{"CredentialIterations", CredentialIterations, limits.MinArgon2Passes, limits.MaxArgon2Passes},
		{"CredentialParallelism", CredentialParallelism, limits.MinArgon2Threads, limits.MaxArgon2Threads},
	} {
		if pair.got < pair.min || pair.got > pair.max {
			t.Errorf("%s is %d and the server takes %d to %d", pair.name, pair.got, pair.min, pair.max)
		}
	}
	if CredentialMemoryKiB != limits.MinArgon2Memory || CredentialIterations != limits.MinArgon2Passes {
		t.Errorf("the driver derives at memory %d and %d passes and the floor of the server's window is %d and %d: the cost of a login should stay at the floor",
			CredentialMemoryKiB, CredentialIterations, limits.MinArgon2Memory, limits.MinArgon2Passes)
	}
	if CredentialSaltLen < limits.MinSaltLen || CredentialSaltLen > limits.MaxSaltLen {
		t.Errorf("the salt is %d bytes and the server takes a salt of %d to %d", CredentialSaltLen, limits.MinSaltLen, limits.MaxSaltLen)
	}
}

// TestAUserReplyIgnoresAMemberThisDriverDoesNotKnow: A10 reaches the user replies. A newer server's extra
// top-level member is dropped; a member the driver knows is still held to its layout.
func TestAUserReplyIgnoresAMemberThisDriverDoesNotKnow(t *testing.T) {
	for _, reply := range u1Replies() {
		raw, err := EncodeRingAdminReply(reply)
		if err != nil {
			t.Fatal(err)
		}
		withExtra := append([]byte(nil), raw[:len(raw)-1]...)
		withExtra = append(withExtra, 0x08, 'n', 'e', 'w', '_', 'o', 'n', 'e', 0, 1, 0)
		withExtra[0] = byte(len(withExtra))
		withExtra[1], withExtra[2], withExtra[3] = byte(len(withExtra)>>8), byte(len(withExtra)>>16), byte(len(withExtra)>>24)
		got, err := DecodeRingAdminReply(withExtra)
		if err != nil || !reflect.DeepEqual(got, reply) {
			t.Errorf("the %s reply with an extra member decoded to %+v, %v", reply.Cmd, got.Users, err)
		}
	}
	short := bson.D{{Key: "cmd", Value: AdminShowUsers}, {Key: "revision", Value: int64(4)}, {Key: "users", Value: bson.A{}}, {Key: "new_one", Value: true}}
	raw, err := bson.Marshal(short)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingAdminReply(raw); err == nil || !strings.Contains(err.Error(), "show_users") {
		t.Errorf("a show_users reply without user_drop_seq was accepted because it also had an extra member: %v", err)
	}
}
