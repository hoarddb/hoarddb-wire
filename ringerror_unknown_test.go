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
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestUnknownErrorCodeKeepsTheServersMessage: a code this wire does not register (a newer server's, or one the
// registry lost, as USER_EXISTS was in wire v0.1.0) decodes as a RingError with the numeric code and the
// server's own text, so the developer reads what the server said.
func TestUnknownErrorCodeKeepsTheServersMessage(t *testing.T) {
	const text = `create user "ada" was not applied: a user named "ada" already exists. Run 'show users' to see it`
	raw, err := bson.Marshal(bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: text}})
	if err != nil {
		t.Fatal(err)
	}
	refusal, err := DecodeRingError(raw)
	if err != nil {
		t.Fatalf("an error with an unregistered code was refused: %v", err)
	}
	if refusal.Code != Code(0x7f31) || refusal.Message != text || refusal.Detail != nil {
		t.Fatalf("decoded %+v, want code 0x7f31 carrying the server's text and no detail", refusal)
	}
	if got := refusal.Code.String(); !strings.Contains(got, "7F31") {
		t.Fatalf("the unregistered code prints as %q, want its number", got)
	}
}

// TestUnknownErrorCodeStaysStrictAboutTheFrame: only the registry check is lifted. An empty message, a code
// outside 0 to 65535, a widened code, a missing member and a truncated frame are still refused.
func TestUnknownErrorCodeStaysStrictAboutTheFrame(t *testing.T) {
	good, err := bson.Marshal(bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: "text"}})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"an empty message":         mustMarshal(t, bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: ""}}),
		"a negative code":          mustMarshal(t, bson.D{{Key: "code", Value: int32(-1)}, {Key: "message", Value: "text"}}),
		"a code above 65535":       mustMarshal(t, bson.D{{Key: "code", Value: int32(70000)}, {Key: "message", Value: "text"}}),
		"a widened code":           mustMarshal(t, bson.D{{Key: "code", Value: int64(0x7f31)}, {Key: "message", Value: "text"}}),
		"members out of order":     mustMarshal(t, bson.D{{Key: "message", Value: "text"}, {Key: "code", Value: int32(0x7f31)}}),
		"no message":               mustMarshal(t, bson.D{{Key: "code", Value: int32(0x7f31)}}),
		"a truncated frame":        good[:len(good)-3],
		"a message over the bound": mustMarshal(t, bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: strings.Repeat("x", maxRingErrorMessage+1)}}),
	}
	for name, raw := range cases {
		if _, err := DecodeRingError(raw); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// TestUnknownErrorCodeWithADetailKeepsTheMessage: a detail document of a code with no known shape is not
// understood and is left out; the code and the text still come through.
func TestUnknownErrorCodeWithADetailKeepsTheMessage(t *testing.T) {
	raw, err := bson.Marshal(bson.D{{Key: "code", Value: int32(0x7f31)}, {Key: "message", Value: "text"},
		{Key: "detail", Value: bson.D{{Key: "node", Value: "node-a"}}}})
	if err != nil {
		t.Fatal(err)
	}
	refusal, err := DecodeRingError(raw)
	if err != nil {
		t.Fatalf("an error with an unregistered code and a detail was refused: %v", err)
	}
	if refusal.Code != Code(0x7f31) || refusal.Message != "text" || refusal.Detail != nil {
		t.Fatalf("decoded %+v", refusal)
	}
}

func mustMarshal(t *testing.T, doc bson.D) []byte {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestAnErrorMessageIsNeverRefusedForItsText: the server sends a message as it was built (a name cut inside a rune,
// a joined error with newlines, a tab), so the client keeps the code, the detail and the text and only makes the text
// safe to print: control characters other than newline and tab and every invalid byte are escaped as \xNN (or \uNNNN),
// a newline and a tab stay as they are so a multi-line message stays readable. Registered and unregistered codes alike.
func TestAnErrorMessageIsNeverRefusedForItsText(t *testing.T) {
	cases := map[string]struct{ sent, shown string }{
		"a newline":                {"two\nlines", "two\nlines"},
		"a tab":                    {"a\tb", "a\tb"},
		"an ESC":                   {"bad\x1b[31m red", "bad\\x1b[31m red"},
		"a BEL":                    {"ring\a", "ring\\x07"},
		"a byte 0xff":              {"bad \xff byte", "bad \\xff byte"},
		"a split rune":             {"cut \xe2\x82", "cut \\xe2\\x82"},
		"a C1 control":             {"nel\u0085", "nel\\x85"},
		"a right-to-left override": {"file \u202eexe.txt", "file \\u202eexe.txt"},
		"a line separator":         {"one\u2028two", "one\\u2028two"},
		"a paragraph separator":    {"one\u2029two", "one\\u2029two"},
		"a zero-width space":       {"na\u200bme", "na\\u200bme"},
		"a byte order mark":        {"\ufefftext", "\\ufefftext"},
		"a soft hyphen":            {"so\u00adft", "so\\u00adft"},
		"a tag character":          {"tag\U000e0001", "tag\\U000e0001"},
		"clean text":               {"nothing to do", "nothing to do"},
		"valid multi-byte":         {"caf\u00e9 \u20ac", "caf\u00e9 \u20ac"},
	}
	for _, code := range []int32{int32(CodeNotFound), 0x7f31} {
		for name, c := range cases {
			raw := mustMarshal(t, bson.D{{Key: "code", Value: code}, {Key: "message", Value: c.sent}})
			refusal, err := DecodeRingError(raw)
			if err != nil {
				t.Errorf("code 0x%x, %s: the frame was refused: %v", code, name, err)
				continue
			}
			if refusal.Code != Code(code) || refusal.Message != c.shown {
				t.Errorf("code 0x%x, %s: decoded code %v message %q, want the code and %q", code, name, refusal.Code, refusal.Message, c.shown)
			}
		}
	}
}

// TestABatchKeepsItsAnswersWhenOneErrorHasOddText: an error answer whose message is cut inside a rune does not make
// the whole RING_BATCH reply refused; the answers of the operations that applied are kept.
func TestABatchKeepsItsAnswersWhenOneErrorHasOddText(t *testing.T) {
	copies := int32(1)
	refused := RingError{Code: CodeInvalidArgument, Message: "name cut ab here"}
	epoch, stateSeq := int64(4), int64(9)
	canonical, err := EncodeRingReply(RingReply{Outcome: BatchPartial, Epoch: &epoch, StateSeq: &stateSeq,
		Answers: []RingAnswer{{Reply: &RingReply{WriteOutcome: OutcomeApplied, CopiesConfirmed: &copies, ServedBy: "node-a"}}, {Error: &refused}}})
	if err != nil {
		t.Fatal(err)
	}
	// The same bytes with the two letters replaced by the first two bytes of a three-byte rune (same length).
	batch := bytes.Replace(canonical, []byte("name cut ab here"), []byte("name cut \xe2\x82 here"), 1)
	if bytes.Equal(batch, canonical) {
		t.Fatal("the test did not plant the split rune")
	}
	reply, err := DecodeRingReply(batch)
	if err != nil {
		t.Fatalf("a batch reply with one odd error text was refused: %v", err)
	}
	if len(reply.Answers) != 2 || reply.Answers[0].Reply == nil || reply.Answers[1].Error == nil || reply.Answers[1].Error.Code != CodeInvalidArgument {
		t.Fatalf("the answers are %+v: want the applied answer and the refusal with its code", reply.Answers)
	}
}
