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

package main

import (
	"encoding/json"
	"os"
	"testing"
)

// presentZeroMembers is this test's own list of the optional members the wire holds as a pointer
// to a scalar: nil is absent, and a present zero (a limit of 0, a count of 0, found false) is
// written. It is read from the wire's struct tags by eye and not from the generator, so a
// member that loses or gains the pointer fails here by name. A driver's writer needs it: an
// optional member that is not in this list is absent at its zero, and one written at zero is
// refused, while a member in it is written when the caller passes the zero.
var presentZeroMembers = map[string][]string{
	"adminAlterDatabaseDoc":  {"rf"},
	"adminClusterSetDoc":     {"stale_reads", "heartbeat_ms", "step_down_ms", "failover_ms", "dead_ms", "probe_interval_ms", "probe_timeout_ms", "probe_failures"},
	"adminMemberRowDoc":      {"down_ms"},
	"adminCreateDatabaseDoc": {"rf"},
	"adminHostDoc":           {"load_1", "load_5", "load_15", "process_used", "process_limit"},
	"adminNodeReplyDoc":      {"waiting", "waiting_for", "waiting_left_ms"},
	"adminSeedingStatusDoc":  {"slot", "limit"},
	"adminShowDatabasesDoc":  {"limit"},
	"adminShowDoc":           {"limit"},
	"ringListDoc":            {"limit"},
	"RingReplyDoc":           {"copies_confirmed", "found", "scanned", "skipped", "count", "epoch", "state_seq", "expand_filtered"},
}

// TestRingConstantsMarkTheMembersWhoseZeroIsWritten holds present_zero_written to the list
// above, member by member, in both directions.
func TestRingConstantsMarkTheMembersWhoseZeroIsWritten(t *testing.T) {
	text, err := os.ReadFile(ringConstantsPath(t))
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Documents []struct {
			Name    string `json:"name"`
			Members []struct {
				Name               string `json:"name"`
				Optional           bool   `json:"optional"`
				PresentZeroWritten bool   `json:"present_zero_written"`
			} `json:"members"`
		} `json:"documents"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, document := range file.Documents {
		want := map[string]bool{}
		for _, name := range presentZeroMembers[document.Name] {
			want[name] = true
		}
		for _, member := range document.Members {
			if member.PresentZeroWritten != want[member.Name] {
				t.Errorf("%s.%s has present_zero_written %v and the wire holds it as %v: a pointer member writes a present zero, any other optional member is absent at its zero",
					document.Name, member.Name, member.PresentZeroWritten, want[member.Name])
			}
			if member.PresentZeroWritten && !member.Optional {
				t.Errorf("%s.%s is marked present_zero_written but is not optional", document.Name, member.Name)
			}
			delete(want, member.Name)
		}
		for name := range want {
			t.Errorf("%s has no member %q, which the wire holds as a pointer", document.Name, name)
		}
		seen[document.Name] = true
	}
	for name := range presentZeroMembers {
		if !seen[name] {
			t.Errorf("the file has no document %s", name)
		}
	}
}
