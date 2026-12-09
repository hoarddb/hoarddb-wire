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

// TestDropBucketNeedsItsConfirm: a drop_bucket repeats the name it drops. The codec refuses a
// missing or different confirm before anything else, on the way out and on the way in, and writes
// the right one right after the bucket.
func TestDropBucketNeedsItsConfirm(t *testing.T) {
	good := RingAdminRequest{Cmd: AdminDropBucket, Database: "app", Bucket: "User", Confirm: "User"}
	raw, err := EncodeRingAdmin(good)
	if err != nil {
		t.Fatalf("the request with the right confirm was refused: %v", err)
	}
	again, err := DecodeRingAdmin(raw)
	if err != nil || !reflect.DeepEqual(again, good) {
		t.Fatalf("the request did not round-trip: %+v, %v", again, err)
	}
	for name, confirm := range map[string]string{"missing": "", "another name": "user", "a longer name": "User2"} {
		bad := good
		bad.Confirm = confirm
		_, err := EncodeRingAdmin(bad)
		if err == nil || !strings.Contains(err.Error(), "Nothing was dropped") || !strings.Contains(err.Error(), `confirm "User"`) {
			t.Errorf("%s: the refusal does not name the fix: %v", name, err)
		}
	}
}

// TestOnlyDropBucketTakesConfirm: every other command refuses the member.
func TestOnlyDropBucketTakesConfirm(t *testing.T) {
	for _, request := range []RingAdminRequest{
		{Cmd: AdminDescribeBucket, Database: "app", Bucket: "User", Confirm: "User"},
		{Cmd: AdminAlterBucket, Database: "app", Bucket: "User", Add: []RingAdminField{{Name: "Age", Type: "int"}}, Drop: []string{}, Confirm: "User"},
		{Cmd: AdminShowDatabases, Confirm: "app"},
	} {
		if _, err := EncodeRingAdmin(request); err == nil {
			t.Errorf("%s took a confirm", request.Cmd)
		}
	}
}

// TestDropConfirmEchoIsEscapedAndCut: a refusal prints the confirm it got in ASCII escapes, and a
// long one is cut to 64 bytes on a rune boundary with its full length after it.
func TestDropConfirmEchoIsEscapedAndCut(t *testing.T) {
	if got := dropConfirmEcho("Us\u00e9r"); got != `"Us\u00e9r"` {
		t.Errorf("the echo is %s", got)
	}
	long := strings.Repeat("a", 63) + "\u00e9" + "tail"
	got := dropConfirmEcho(long)
	if want := `"` + strings.Repeat("a", 63) + `"... (` + "69" + " bytes)"; got != want {
		t.Errorf("the echo is %s, want %s", got, want)
	}
	if got := dropConfirmEcho(strings.Repeat("b", 64)); strings.Contains(got, "bytes") {
		t.Errorf("a confirm of exactly 64 bytes was cut: %s", got)
	}
}
