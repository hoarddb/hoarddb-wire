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
	"fmt"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// ringCarried is what one RING_KEYED request carries: its class byte, and the store verb when the class is
// a store verb (0 otherwise).
type ringCarried struct{ class, verb byte }

// ringExpectedCarried is every class and verb ring-constants.json names, as the pairs an exchange must
// carry: each write and read class once, and the store verb class once per verb, because one row shows one
// verb. The text is what a failure calls the missing one.
func ringExpectedCarried(constants constantsFile) map[ringCarried]string {
	want := map[ringCarried]string{}
	for _, class := range constants.WriteClasses {
		if byte(class.Value) != ringwire.OpStoreVerb {
			want[ringCarried{class: byte(class.Value)}] = fmt.Sprintf("write class 0x%02x %s", class.Value, class.Name)
			continue
		}
		for _, verb := range constants.Verbs {
			want[ringCarried{class: ringwire.OpStoreVerb, verb: byte(verb.Value)}] = fmt.Sprintf("write class 0x%02x %s verb %d %s", class.Value, class.Name, verb.Value, verb.Name)
		}
	}
	for _, class := range constants.ReadClasses {
		want[ringCarried{class: byte(class.Value)}] = fmt.Sprintf("read class 0x%02x %s", class.Value, class.Name)
	}
	return want
}

// TestEveryRingClassHasAnExchangeVector: [GUARD every keyed class and store verb of the ring has a committed
// exchange a driver can replay: a lone RING_KEYED request of that class, answered with a RING_REPLY]. A
// request answered with an error does not count, because it shows no reply of the class, and an operation
// inside a RING_BATCH does not count, because a driver sends the lone call in another frame and reads another
// reply. The classes and verbs come from ring-constants.json, so a class the wire adds fails here until a row
// carries it, and a class a row carries that the file does not name fails too.
func TestEveryRingClassHasAnExchangeVector(t *testing.T) {
	want := ringExpectedCarried(loadRingConstants(t))
	rows := map[ringCarried]int{}
	for _, row := range ringGroupVectors(t) {
		if row.Kind != "exchange" || row.Request == nil || row.Response == nil ||
			int(row.Request.Opcode) != ringwire.OpRingKeyed ||
			int(row.Response.Opcode) != ringwire.OpRingReply {
			continue
		}
		request, err := ringwire.DecodeRingKeyed(ringVectorBytes(t, row.Name, row.Request.PayloadHex))
		if err != nil {
			t.Errorf("vector %q: the request is refused: %v", row.Name, err)
			continue
		}
		switch {
		case request.Read != nil:
			rows[ringCarried{class: request.Read.Class}]++
		case request.Op.Class == ringwire.OpStoreVerb:
			rows[ringCarried{class: ringwire.OpStoreVerb, verb: request.Op.Fields[0].Verb}]++
		default:
			rows[ringCarried{class: request.Op.Class}]++
		}
	}
	for carried, text := range want {
		if rows[carried] == 0 {
			t.Errorf("no ring exchange vector carries %s: add a RING_KEYED row answered with a RING_REPLY to cmd/gen-testvectors and run 'make vectors'", text)
		}
	}
	for carried := range rows {
		if _, ok := want[carried]; !ok {
			t.Errorf("a ring exchange vector carries class 0x%02x verb %d, which ring-constants.json does not name: the file and the vectors disagree about the wire", carried.class, carried.verb)
		}
	}
}
