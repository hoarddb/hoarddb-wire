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

// withMembers unpacks a reply document in order, lets change edit the ordered members and writes it again.
// A nested document or array comes back as bson.D and bson.A, which marshal to the same bytes.
func withMembers(t *testing.T, raw []byte, change func(bson.D) bson.D) []byte {
	t.Helper()
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	out, err := bson.Marshal(change(doc))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// insertBefore puts a member before the named one, or at the end when the name is empty.
func insertBefore(name string, member bson.E) func(bson.D) bson.D {
	return func(doc bson.D) bson.D {
		if name == "" {
			return append(doc, member)
		}
		var out bson.D
		for _, existing := range doc {
			if existing.Key == name {
				out = append(out, member)
			}
			out = append(out, existing)
		}
		return out
	}
}

var unknownMember = bson.E{Key: "from_a_newer_server", Value: "x"}

// TestLenientAdminReplyIgnoresAnUnknownTopLevelMember: A10. A member no reply of this driver has is skipped
// wherever it sits, and the rest must still be the canonical layout.
func TestLenientAdminReplyIgnoresAnUnknownTopLevelMember(t *testing.T) {
	plain := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(3)}, bson.E{Key: "password_key", Value: "held"}, hostMember())
	want, err := DecodeRingAdminReply(plain)
	if err != nil {
		t.Fatal(err)
	}
	for _, before := range []string{"cluster_version", "password_key", "host", ""} {
		raw := withMembers(t, plain, insertBefore(before, unknownMember))
		got, err := DecodeRingAdminReply(raw)
		if err != nil {
			t.Fatalf("an unknown member before %q was refused: %v", before, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("before %q the reply decoded to %+v, want %+v", before, got.Node, want.Node)
		}
	}
	database, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 2, Storage: AdminStorageDisk,
		Buckets: []RingAdminListed{{Name: "User", BucketID: 0x1f4a2c9b7de30015, State: "active"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingAdminReply(withMembers(t, database, insertBefore("", unknownMember))); err != nil {
		t.Fatalf("a describe_database reply with an unknown trailing member was refused: %v", err)
	}
}

// TestLenientAdminReplyStaysStrictAboutWhatItKnows: out of order, duplicated, a stray known member and an
// unknown member inside the nested host are all still refused.
func TestLenientAdminReplyStaysStrictAboutWhatItKnows(t *testing.T) {
	plain := nodeReplyOnTheWire(t, bson.E{Key: "cluster_version", Value: int32(3)}, bson.E{Key: "password_key", Value: "held"}, hostMember())
	swapped := withMembers(t, plain, func(doc bson.D) bson.D {
		for index := range doc {
			if doc[index].Key == "cluster_version" && doc[index+1].Key == "password_key" {
				doc[index], doc[index+1] = doc[index+1], doc[index]
			}
		}
		return doc
	})
	cases := map[string][]byte{
		"known members out of order":        withMembers(t, swapped, insertBefore("", unknownMember)),
		"a duplicated unknown member":       withMembers(t, withMembers(t, plain, insertBefore("", unknownMember)), insertBefore("host", unknownMember)),
		"a duplicated known member":         withMembers(t, plain, insertBefore("", bson.E{Key: "node_id", Value: "node-b"})),
		"a known member of another command": withMembers(t, plain, insertBefore("", bson.E{Key: "bucket_id", Value: "1f4a2c9b7de30015"})),
		"an unknown member inside host": withMembers(t, plain, func(doc bson.D) bson.D {
			for index := range doc {
				if doc[index].Key == "host" {
					inner := doc[index].Value.(bson.D)
					doc[index].Value = append(inner, unknownMember)
				}
			}
			return doc
		}),
	}
	for name, raw := range cases {
		if _, err := DecodeRingAdminReply(raw); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// TestLenientRingReplyIgnoresAnUnknownTopLevelMember: a keyed get reply and a batch reply each take an unknown
// top-level member; a batch answer's own unknown member is still refused.
func TestLenientRingReplyIgnoresAnUnknownTopLevelMember(t *testing.T) {
	found := true
	get, err := EncodeRingReply(RingReply{Found: &found, Elements: [][]byte{mustDocument(t, "Name", "Ada")}})
	if err != nil {
		t.Fatal(err)
	}
	want, err := DecodeRingReply(get)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRingReply(withMembers(t, get, insertBefore("", unknownMember)))
	if err != nil {
		t.Fatalf("a get reply with an unknown trailing member was refused: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the reply decoded to %+v, want %+v", got, want)
	}
	copies, epoch, stateSeq := int32(1), int64(4), int64(9)
	batch, err := EncodeRingReply(RingReply{Outcome: BatchOK, Epoch: &epoch, StateSeq: &stateSeq, Answers: []RingAnswer{
		{Reply: &RingReply{WriteOutcome: OutcomeApplied, CopiesConfirmed: &copies, ServedBy: "node-a"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingReply(withMembers(t, batch, insertBefore("epoch", unknownMember))); err != nil {
		t.Fatalf("a batch reply with an unknown top-level member was refused: %v", err)
	}
	inside := withMembers(t, batch, func(doc bson.D) bson.D {
		for index := range doc {
			if doc[index].Key == "answers" {
				answers := doc[index].Value.(bson.A)
				first := answers[0].(bson.D)
				answers[0] = append(first, unknownMember)
			}
		}
		return doc
	})
	if _, err := DecodeRingReply(inside); err == nil {
		t.Error("an unknown member inside a batch answer was accepted")
	}
}

// TestLenientRingErrorIgnoresAnUnknownMember: a ring error with an unknown member decodes to the same code and
// message.
func TestLenientRingErrorIgnoresAnUnknownMember(t *testing.T) {
	plain, err := EncodeRingError(RingError{Code: CodeDocumentExists, Message: "document exists"})
	if err != nil {
		t.Fatal(err)
	}
	want, err := DecodeRingError(plain)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRingError(withMembers(t, plain, insertBefore("message", unknownMember)))
	if err != nil {
		t.Fatalf("an error with an unknown member was refused: %v", err)
	}
	if got.Code != want.Code || got.Message != want.Message {
		t.Fatalf("the error decoded to %+v, want %+v", got, want)
	}
}

func mustDocument(t *testing.T, pairs ...string) []byte {
	t.Helper()
	var doc bson.D
	for index := 0; index+1 < len(pairs); index += 2 {
		doc = append(doc, bson.E{Key: pairs[index], Value: pairs[index+1]})
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestRingReplyRefusesAnAdminBody: a show_buckets admin body {cmd, buckets, more, cursor} handed to the
// RING_REPLY decoder is not a reply of this kind even though more and cursor are RING_REPLY members: `cmd` is
// the admin discriminator, so the top-level member is refused, not dropped as unknown.
func TestRingReplyRefusesAnAdminBody(t *testing.T) {
	admin, err := bson.Marshal(bson.D{{Key: "cmd", Value: "show_buckets"}, {Key: "buckets", Value: bson.A{}},
		{Key: "more", Value: true}, {Key: "cursor", Value: []byte{1, 2, 3}}})
	if err != nil {
		t.Fatal(err)
	}
	if reply, err := DecodeRingReply(admin); err == nil {
		t.Fatalf("an admin show_buckets body decoded as a RING_REPLY: %+v", reply)
	}
	plain, err := EncodeRingReply(RingReply{ServedBy: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingReply(withMembers(t, plain, insertBefore("", bson.E{Key: "cmd", Value: "describe_node"}))); err == nil {
		t.Error("a RING_REPLY with a top-level cmd was accepted")
	}
}

// TestRingReplyOfOnlyAnUnknownMemberIsAnEmptyReply: {} is a valid RING_REPLY (no server reply is empty today),
// so a reply of nothing but one member from a newer server decodes to the empty reply, as it would with the
// member removed. The admin and error decoders still refuse it, because their strict path needs cmd or code.
func TestRingReplyOfOnlyAnUnknownMemberIsAnEmptyReply(t *testing.T) {
	only, err := bson.Marshal(bson.D{unknownMember})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRingReply(only)
	if err != nil {
		t.Fatalf("a reply of one unknown member was refused: %v", err)
	}
	empty, err := bson.Marshal(bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	want, err := DecodeRingReply(empty)
	if err != nil {
		t.Fatalf("the empty reply is refused: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("one unknown member decoded to %+v, the empty reply to %+v", got, want)
	}
	if _, err := DecodeRingAdminReply(only); err == nil {
		t.Error("an admin reply of one unknown member was accepted")
	}
	if _, err := DecodeRingError(only); err == nil {
		t.Error("an error payload of one unknown member was accepted")
	}
}

// TestOtherDocumentKindsAreNotRingReplies: an error payload, an admin payload and a truncated payload handed to
// the RING_REPLY decoder are refused, not read as a successful empty reply (a batch answer with an error
// document in its reply slot would read as a silent success). The discriminators of the other documents are
// cmd (admin) and code and message (error).
func TestOtherDocumentKindsAreNotRingReplies(t *testing.T) {
	failure, err := EncodeRingError(RingError{Code: CodeNotFound, Message: "document not found"})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDropBucket, BucketID: 1, State: "dropping"})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"an error payload":  failure,
		"an admin payload":  admin,
		"a truncated reply": failure[:len(failure)-3],
	}
	for name, raw := range cases {
		if reply, err := DecodeRingReply(raw); err == nil {
			t.Errorf("%s decoded as a RING_REPLY: %+v", name, reply)
		}
	}
}

// TestEachReplyDecoderRefusesTheOtherKinds: an admin payload and a reply payload handed to the error decoder, and
// a reply payload and an error payload handed to the admin decoder, are refused.
func TestEachReplyDecoderRefusesTheOtherKinds(t *testing.T) {
	failure, err := EncodeRingError(RingError{Code: CodeNotFound, Message: "document not found"})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminShowBuckets, Buckets: []RingAdminListed{}, More: true, Cursor: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := EncodeRingReply(RingReply{ServedBy: "node-a", More: true, Cursor: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingError(admin); err == nil {
		t.Error("an admin payload decoded as an error")
	}
	if _, err := DecodeRingError(reply); err == nil {
		t.Error("a reply payload decoded as an error")
	}
	if _, err := DecodeRingAdminReply(reply); err == nil {
		t.Error("a reply payload decoded as an admin reply")
	}
	if _, err := DecodeRingAdminReply(failure); err == nil {
		t.Error("an error payload decoded as an admin reply")
	}
}

// TestAReplyMayGainAMessageOrACodeAlone: code and message are an error payload's discriminator only together, so a
// newer server's additive top-level message (or code) on a RING_REPLY is skipped like any unknown member.
func TestAReplyMayGainAMessageOrACodeAlone(t *testing.T) {
	plain, err := EncodeRingReply(RingReply{ServedBy: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	want, err := DecodeRingReply(plain)
	if err != nil {
		t.Fatal(err)
	}
	for _, extra := range []bson.E{{Key: "message", Value: "from a newer server"}, {Key: "code", Value: int32(3)}} {
		got, err := DecodeRingReply(withMembers(t, plain, insertBefore("", extra)))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("a reply with an additive %s: %+v, %v", extra.Key, got, err)
		}
	}
	both := withMembers(t, plain, func(doc bson.D) bson.D {
		return append(doc, bson.E{Key: "code", Value: int32(3)}, bson.E{Key: "message", Value: "x"})
	})
	if _, err := DecodeRingReply(both); err == nil {
		t.Error("a reply with both code and message was accepted")
	}
}
