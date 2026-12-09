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
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// A batch answer is decoded by the same two decoders a lone reply and a lone error use, and the batch is compared
// with its answers as they came (an error answer's message may have been escaped for display). These tests pin what
// that accepts and what it still refuses.

// batchOf builds a canonical RING_BATCH reply document and puts answers in place of its answers member.
func batchOf(t *testing.T, answers bson.A) []byte {
	t.Helper()
	copies, epoch, stateSeq := int32(1), int64(4), int64(9)
	canonical, err := EncodeRingReply(RingReply{Outcome: BatchPartial, Epoch: &epoch, StateSeq: &stateSeq,
		Answers: []RingAnswer{{Reply: &RingReply{WriteOutcome: OutcomeApplied, CopiesConfirmed: &copies, ServedBy: "node-a"}}, {Error: &RingError{Code: CodeNotFound, Message: "gone"}}}})
	if err != nil {
		t.Fatal(err)
	}
	return withMembers(t, canonical, func(doc bson.D) bson.D {
		for index := range doc {
			if doc[index].Key == "answers" {
				doc[index].Value = answers
			}
		}
		return doc
	})
}

func innerReply(t *testing.T) []byte {
	t.Helper()
	copies := int32(1)
	raw, err := EncodeRingReply(RingReply{WriteOutcome: OutcomeApplied, CopiesConfirmed: &copies, ServedBy: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func innerError(t *testing.T, code Code, message string) []byte {
	t.Helper()
	raw, err := EncodeRingError(RingError{Code: code, Message: message})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func answerReply(raw []byte) bson.D { return bson.D{{Key: "reply", Value: raw}} }
func answerError(raw []byte) bson.D { return bson.D{{Key: "error", Value: raw}} }

// TestABatchAnswerWithAnUnregisteredCodeIsNeverSuccess: an unregistered code (0 included, and with a detail that is
// dropped) inside a batch answer decodes as a refusal that carries its number: it is not a reply, not a success, and
// it matches no registered condition.
func TestABatchAnswerWithAnUnregisteredCodeIsNeverSuccess(t *testing.T) {
	for name, payload := range map[string][]byte{
		"code 0x7f31":          mustMarshal(t, bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: "from a newer server"}}),
		"code 0":               mustMarshal(t, bson.D{{Key: "code", Value: int32(0)}, {Key: "message", Value: "no code"}}),
		"a detail it drops":    mustMarshal(t, bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: "text"}, {Key: "detail", Value: bson.D{{Key: "node", Value: "node-a"}}}}),
		"bad bytes in message": mustMarshal(t, bson.D{{Key: "code", Value: int32(CodeInvalidArgument)}, {Key: "message", Value: "cut \xe2\x82"}}),
	} {
		reply, err := DecodeRingReply(batchOf(t, bson.A{answerReply(innerReply(t)), answerError(payload)}))
		if err != nil {
			t.Errorf("%s: the batch was refused: %v", name, err)
			continue
		}
		answer := reply.Answers[1]
		if answer.Reply != nil || answer.Error == nil {
			t.Errorf("%s: the answer is %+v, want a refusal and no reply", name, answer)
			continue
		}
		if CodeRegistered(answer.Error.Code) && answer.Error.Code != CodeInvalidArgument {
			t.Errorf("%s: the code %v matches a registered condition", name, answer.Error.Code)
		}
		if answer.Error.Code == CodeNotFound {
			t.Errorf("%s: the refusal reads as NOT_FOUND", name)
		}
	}
}

// TestABatchStillRefusesWhatIsNotCanonical: the shapes the answers-as-received comparison must not let through.
func TestABatchStillRefusesWhatIsNotCanonical(t *testing.T) {
	good := answerReply(innerReply(t))
	reordered := withMembers(t, innerReply(t), func(doc bson.D) bson.D {
		return bson.D{doc[len(doc)-1], doc[0]}
	})
	copies := int32(1)
	nested, err := EncodeRingReply(RingReply{Outcome: BatchOK, Answers: []RingAnswer{{Reply: &RingReply{WriteOutcome: OutcomeApplied, CopiesConfirmed: &copies, ServedBy: "node-a"}}}})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"a reordered inner reply":                batchOf(t, bson.A{answerReply(reordered)}),
		"a widened error code":                   batchOf(t, bson.A{answerError(mustMarshal(t, bson.D{{Key: "code", Value: int64(1)}, {Key: "message", Value: "x"}}))}),
		"an error code out of range":             batchOf(t, bson.A{answerError(mustMarshal(t, bson.D{{Key: "code", Value: int32(70000)}, {Key: "message", Value: "x"}}))}),
		"an extra wrapper member":                batchOf(t, bson.A{bson.D{{Key: "reply", Value: innerReply(t)}, {Key: "note", Value: "x"}}}),
		"a duplicate wrapper member":             batchOf(t, bson.A{bson.D{{Key: "reply", Value: innerReply(t)}, {Key: "reply", Value: innerReply(t)}}}),
		"both reply and error":                   batchOf(t, bson.A{bson.D{{Key: "reply", Value: innerReply(t)}, {Key: "error", Value: innerError(t, CodeNotFound, "gone")}}}),
		"neither reply nor error":                batchOf(t, bson.A{bson.D{}}),
		"an empty error message":                 batchOf(t, bson.A{answerError(mustMarshal(t, bson.D{{Key: "code", Value: int32(CodeNotFound)}, {Key: "message", Value: ""}}))}),
		"a nested batch":                         batchOf(t, bson.A{answerReply(nested)}),
		"an error payload sent as a reply":       batchOf(t, bson.A{answerReply(innerError(t, CodeNotFound, "gone"))}),
		"a reply payload sent as an error":       batchOf(t, bson.A{answerError(innerReply(t))}),
		"a truncated inner reply":                batchOf(t, bson.A{answerReply(innerReply(t)[:len(innerReply(t))-2])}),
		"an answer that is not a document":       batchOf(t, bson.A{"reply"}),
		"an answers member that is not an array": withMembers(t, batchOf(t, bson.A{good}), func(doc bson.D) bson.D { return replaceMember(doc, "answers", "x") }),
	}
	for name, raw := range cases {
		if reply, err := DecodeRingReply(raw); err == nil {
			t.Errorf("%s was accepted: %+v", name, reply.Answers)
		}
	}
	// A wrong array index key: the answers array's elements are keyed "0", "1", ...; one keyed "5" is not canonical.
	wrongKey := withMembers(t, batchOf(t, bson.A{good}), func(doc bson.D) bson.D {
		return replaceMember(doc, "answers", bson.D{{Key: "5", Value: good}})
	})
	if _, err := DecodeRingReply(wrongKey); err == nil {
		t.Error("an answers array with the index key 5 was accepted")
	}
}

func replaceMember(doc bson.D, key string, value any) bson.D {
	for index := range doc {
		if doc[index].Key == key {
			doc[index].Value = value
		}
	}
	return doc
}

// TestABatchAnswerMayCarryAnUnknownTopLevelMember: an inner reply or an inner error with a top-level member this
// driver does not know is held to its decoder's lenient rule, as a lone reply or error is; members inside a nested
// document of an answer, and everything about the wrapper, stay strict.
func TestABatchAnswerMayCarryAnUnknownTopLevelMember(t *testing.T) {
	replyWithExtra := withMembers(t, innerReply(t), insertBefore("", unknownMember))
	errorWithExtra := withMembers(t, innerError(t, CodeNotFound, "gone"), insertBefore("message", unknownMember))
	reply, err := DecodeRingReply(batchOf(t, bson.A{answerReply(replyWithExtra), answerError(errorWithExtra)}))
	if err != nil {
		t.Fatalf("a batch whose answers carry an unknown top-level member was refused: %v", err)
	}
	if reply.Answers[0].Reply == nil || reply.Answers[1].Error == nil || reply.Answers[1].Error.Code != CodeNotFound {
		t.Fatalf("the answers are %+v", reply.Answers)
	}
}
