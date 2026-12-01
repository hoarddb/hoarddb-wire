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
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

var emptyDoc = []byte{5, 0, 0, 0, 0}

// The args below are the bytes next's cluster/wire encoders write for the same lists (
// ElementsArg, HeapElementsArg and KeyedElementsArg), printed by a throwaway test on next and pinned here
// so this module is held to the server's bytes and not to its own encoder.
const (
	goldenElementsArg = "28000000047673001f00000005300005000000000500000000053100050000000005000000000000"
	goldenHeapArg     = "64000000046573005b0000000330002a0000001270000700000000000000026500060000006a6f622d3100057600050000000005000000000003310026000000127000feffffffffffffff026500020000006a0005760005000000000500000000000000"
	goldenKeyedArg    = "53000000046b767300490000000330001f000000026b000600000067726163650005760005000000000500000000000331001f000000026b00060000006c696e75730005760005000000000500000000000000"
)

// TestManyVerbCodesAreSixAndSeven: the codes are the server's (cluster.VerbPushMany, VerbPutMany) and the op
// codec takes them and refuses the next one, so a record that carries them neither stalls nor reads as another verb.
func TestManyVerbCodesAreSixAndSeven(t *testing.T) {
	if VerbPushMany != 6 || VerbPutMany != 7 {
		t.Fatalf("VerbPushMany is %d and VerbPutMany is %d, the server's are 6 and 7", VerbPushMany, VerbPutMany)
	}
	for _, verb := range []byte{VerbPushMany, VerbPutMany} {
		op := opcodecHeader(Op{Class: OpStoreVerb, Fields: []FieldOp{{FieldID: 4, Verb: verb, Value: []byte("arg")}}})
		body, err := EncodeOp(op)
		if err != nil {
			t.Fatalf("encode of verb %d: %v", verb, err)
		}
		got, err := DecodeOp(body)
		if err != nil || got.Fields[0].Verb != verb {
			t.Fatalf("verb %d after a round trip is %+v, %v", verb, got.Fields, err)
		}
	}
	past := opcodecHeader(Op{Class: OpStoreVerb, Fields: []FieldOp{{FieldID: 4, Verb: VerbPutMany + 1, Value: []byte("arg")}}})
	if _, err := EncodeOp(past); err == nil {
		t.Fatal("verb 8 is past the table and was encoded")
	}
}

// TestManyArgsFrozenBytes: each encoder writes exactly the bytes next's encoder writes.
func TestManyArgsFrozenBytes(t *testing.T) {
	vs, err := ElementsArg([][]byte{emptyDoc, emptyDoc})
	if err != nil || hex.EncodeToString(vs) != goldenElementsArg {
		t.Fatalf("ElementsArg = %x, %v; next writes %s", vs, err, goldenElementsArg)
	}
	es, err := HeapElementsArg([]HeapElement{{Priority: 7, EntryID: "job-1", Element: emptyDoc}, {Priority: -2, EntryID: "j", Element: emptyDoc}})
	if err != nil || hex.EncodeToString(es) != goldenHeapArg {
		t.Fatalf("HeapElementsArg = %x, %v; next writes %s", es, err, goldenHeapArg)
	}
	kvs, err := KeyedElementsArg([]KeyedElement{{Key: "grace", Element: emptyDoc}, {Key: "linus", Element: emptyDoc}})
	if err != nil || hex.EncodeToString(kvs) != goldenKeyedArg {
		t.Fatalf("KeyedElementsArg = %x, %v; next writes %s", kvs, err, goldenKeyedArg)
	}
}

// TestManyArgItemsAreTheSingleVerbArgs: each item of a list is byte for byte the arg of the single verb
// , so a client that can build one can build the other.
func TestManyArgItemsAreTheSingleVerbArgs(t *testing.T) {
	var heap struct {
		Es []bson.Raw `bson:"es"`
	}
	arg, err := HeapElementsArg([]HeapElement{{Priority: 7, EntryID: "job-1", Element: emptyDoc}})
	if err != nil {
		t.Fatal(err)
	}
	if err := bson.Unmarshal(arg, &heap); err != nil {
		t.Fatal(err)
	}
	single, err := HeapPushArg(7, "job-1", emptyDoc)
	if err != nil || len(heap.Es) != 1 || !bytes.Equal(heap.Es[0], single) {
		t.Fatalf("the es item is %x, a single heap push's arg is %x (%v)", heap.Es, single, err)
	}
	var keyed struct {
		Kvs []bson.Raw `bson:"kvs"`
	}
	arg, err = KeyedElementsArg([]KeyedElement{{Key: "grace", Element: emptyDoc}})
	if err != nil {
		t.Fatal(err)
	}
	if err := bson.Unmarshal(arg, &keyed); err != nil {
		t.Fatal(err)
	}
	put, err := PutArg("grace", emptyDoc)
	if err != nil || len(keyed.Kvs) != 1 || !bytes.Equal(keyed.Kvs[0], put) {
		t.Fatalf("the kvs item is %x, a single put's arg is %x (%v)", keyed.Kvs, put, err)
	}
}

// TestManyArgSizeMatchesTheFormula holds the three size functions of the size formulas to the bytes the
// encoders write, over random lists that cross the one-, two- and three-digit index boundaries.
func TestManyArgSizeMatchesTheFormula(t *testing.T) {
	random := rand.New(rand.NewSource(47))
	for round := 0; round < 40; round++ {
		count := 1 + random.Intn(240)
		elements := make([][]byte, count)
		heap := make([]HeapElement, count)
		keyed := make([]KeyedElement, count)
		for i := range elements {
			doc := append([]byte{}, emptyDoc...)
			doc = append(doc, bytes.Repeat([]byte{0}, random.Intn(40))...)
			elements[i] = doc
			heap[i] = HeapElement{Priority: int64(random.Intn(100)) - 50, EntryID: strings.Repeat("e", 1+random.Intn(30)), Element: doc}
			keyed[i] = KeyedElement{Key: strings.Repeat("k", 1+random.Intn(30)), Element: doc}
		}
		if arg, err := ElementsArg(elements); err != nil || len(arg) != ElementsArgSize(elements) {
			t.Fatalf("ElementsArgSize says %d for an arg of %d bytes (%v)", ElementsArgSize(elements), len(arg), err)
		}
		if arg, err := HeapElementsArg(heap); err != nil || len(arg) != HeapElementsArgSize(heap) {
			t.Fatalf("HeapElementsArgSize says %d for an arg of %d bytes (%v)", HeapElementsArgSize(heap), len(arg), err)
		}
		if arg, err := KeyedElementsArg(keyed); err != nil || len(arg) != KeyedElementsArgSize(keyed) {
			t.Fatalf("KeyedElementsArgSize says %d for an arg of %d bytes (%v)", KeyedElementsArgSize(keyed), len(arg), err)
		}
	}
}

// refusedWith asserts err is an INVALID_ARGUMENT *Error whose message is exactly want.
func refusedWith(t *testing.T, err error, want string) {
	t.Helper()
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != CodeInvalidArgument {
		t.Fatalf("got %v, want an INVALID_ARGUMENT refusal", err)
	}
	if refusal.Message != want {
		t.Fatalf("the refusal reads\n  %q\nwant\n  %q", refusal.Message, want)
	}
}

// TestManyArgRefusesCountAndBytes: 0 elements is R1a, 1,001 elements and an arg over 1 MiB are R1, each in the
// words next's edge gives, for all three shapes.
func TestManyArgRefusesCountAndBytes(t *testing.T) {
	tooMany := func(verb string, n, size int) string {
		return fmt.Sprintf("%s takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, and this one has %d elements in %d bytes. Nothing was written. Split the elements into calls of at most 1000 elements and 1 MiB each; the elements of one call are written together or not at all.", verb, n, size)
	}
	none := func(verb string) string {
		return verb + " takes 1 to 1000 elements and this one has none. Nothing was written. Send at least one element, or leave the call out."
	}
	_, err := ElementsArg(nil)
	refusedWith(t, err, none("push many"))
	_, err = HeapElementsArg(nil)
	refusedWith(t, err, none("push many"))
	_, err = KeyedElementsArg(nil)
	refusedWith(t, err, none("put many"))

	elements := make([][]byte, MaxManyElements+1)
	heap := make([]HeapElement, MaxManyElements+1)
	keyed := make([]KeyedElement, MaxManyElements+1)
	for i := range elements {
		elements[i] = emptyDoc
		heap[i] = HeapElement{Priority: 1, EntryID: fmt.Sprint("e", i), Element: emptyDoc}
		keyed[i] = KeyedElement{Key: fmt.Sprint("k", i), Element: emptyDoc}
	}
	_, err = ElementsArg(elements)
	refusedWith(t, err, tooMany("push many", 1001, ElementsArgSize(elements)))
	_, err = HeapElementsArg(heap)
	refusedWith(t, err, tooMany("push many", 1001, HeapElementsArgSize(heap)))
	_, err = KeyedElementsArg(keyed)
	refusedWith(t, err, tooMany("put many", 1001, KeyedElementsArgSize(keyed)))

	// Two elements of 600 KiB: within the count, over the arg cap.
	big := append(append([]byte{}, emptyDoc...), bytes.Repeat([]byte{0}, 600<<10)...)
	_, err = ElementsArg([][]byte{big, big})
	refusedWith(t, err, tooMany("push many", 2, ElementsArgSize([][]byte{big, big})))
	_, err = KeyedElementsArg([]KeyedElement{{Key: "a", Element: big}, {Key: "b", Element: big}})
	refusedWith(t, err, tooMany("put many", 2, KeyedElementsArgSize([]KeyedElement{{Key: "a", Element: big}, {Key: "b", Element: big}})))

	// The boundary itself is taken: exactly 1,000 elements.
	if _, err := ElementsArg(elements[:MaxManyElements]); err != nil {
		t.Fatalf("1000 elements are refused: %v", err)
	}
}

// TestManyArgRefusalNamesTheIndex: an element that a single verb would refuse is refused with R2's words, naming
// its index and the single verb's reason, and the lowest failing index wins.
func TestManyArgRefusalNamesTheIndex(t *testing.T) {
	r2 := func(list string, i int, reason string) string {
		return fmt.Sprintf("%s: element %d (%s[%d]): %s. Nothing was written: no element of this call is stored. Fix element %d and send the whole call again.",
			map[string]string{"vs": "push many", "es": "push many", "kvs": "put many"}[list], i, list, i, reason, i)
	}
	_, err := ElementsArg([][]byte{emptyDoc, emptyDoc, nil, {}})
	refusedWith(t, err, r2("vs", 2, `"v" is empty and must be at least 1 byte (a BSON document)`))
	_, err = KeyedElementsArg([]KeyedElement{{Key: "a", Element: emptyDoc}, {Key: strings.Repeat("k", 1025), Element: emptyDoc}, {Key: "", Element: emptyDoc}})
	refusedWith(t, err, r2("kvs", 1, `"k" is 1025 bytes and must be 1 to 1024 bytes`))
	_, err = KeyedElementsArg([]KeyedElement{{Key: "\xff", Element: emptyDoc}})
	refusedWith(t, err, r2("kvs", 0, `"k" is not valid UTF-8`))
	_, err = HeapElementsArg([]HeapElement{{Priority: 1, EntryID: "a", Element: emptyDoc}, {Priority: math.MinInt64, EntryID: "", Element: nil}})
	refusedWith(t, err, r2("es", 1, fmt.Sprintf(`"p" is %d and must be between %d and %d`, int64(math.MinInt64), int64(math.MinInt64+1), int64(math.MaxInt64))))
	_, err = HeapElementsArg([]HeapElement{{Priority: 1, EntryID: "", Element: emptyDoc}})
	refusedWith(t, err, r2("es", 0, `"e" is 0 bytes and must be 1 to 1024 bytes`))
}

// TestSingleVerbRefusalTextsAreUnchanged: splitting the single verbs' checks into reasons for the many encoders
// keeps every text a single verb gave before.
func TestSingleVerbRefusalTextsAreUnchanged(t *testing.T) {
	_, err := PutArg("", emptyDoc)
	refusedWith(t, err, `"k" is 0 bytes and must be 1 to 1024 bytes. Nothing was written`)
	_, err = PutArg("\xff", emptyDoc)
	refusedWith(t, err, `"k" is not valid UTF-8. Nothing was written. Send a key and an entry id as text; encode binary values as hex or base64 first`)
	_, err = ElementArg(nil)
	refusedWith(t, err, `"v" is empty and must be at least 1 byte (a BSON document). Nothing was written`)
	_, err = HeapPushArg(math.MinInt64, "e", emptyDoc)
	refusedWith(t, err, fmt.Sprintf(`"p" is %d and must be between %d and %d. Nothing was written`, int64(math.MinInt64), int64(math.MinInt64+1), int64(math.MaxInt64)))
}

// TestManyArgsPassTheGenericVerbArgCheck: what an encoder writes is an arg CheckVerbArg takes (the check a
// request is held to before it is sent), at the largest admitted list.
func TestManyArgsPassTheGenericVerbArgCheck(t *testing.T) {
	elements := make([][]byte, MaxManyElements)
	keyed := make([]KeyedElement, MaxManyElements)
	heap := make([]HeapElement, MaxManyElements)
	for i := range elements {
		elements[i] = emptyDoc
		keyed[i] = KeyedElement{Key: fmt.Sprint("k", i), Element: emptyDoc}
		heap[i] = HeapElement{Priority: int64(i), EntryID: fmt.Sprint("e", i), Element: emptyDoc}
	}
	vs, _ := ElementsArg(elements)
	kvs, _ := KeyedElementsArg(keyed)
	es, _ := HeapElementsArg(heap)
	for name, check := range map[string]error{"vs": CheckVerbArg(VerbPushMany, vs), "es": CheckVerbArg(VerbPushMany, es), "kvs": CheckVerbArg(VerbPutMany, kvs)} {
		if check != nil {
			t.Errorf("the %s arg of 1000 elements is refused by CheckVerbArg: %v", name, check)
		}
	}
}

// TestCheckVerbArgRefusesTheManyBoundsLikeTheEdge: a request carrying verb 6 or 7 whose list is empty or holds
// more than MaxManyElements elements is refused when it is decoded, as the server's edge refuses it, in R1's and
// R1a's words, so the driver's decoder never takes a frame the server refuses whole.
func TestCheckVerbArgRefusesTheManyBoundsLikeTheEdge(t *testing.T) {
	binaries := make(bson.A, MaxManyElements+1)
	for i := range binaries {
		binaries[i] = []byte(emptyDoc)
	}
	over, err := bson.Marshal(bson.D{{Key: "vs", Value: binaries}})
	if err != nil {
		t.Fatal(err)
	}
	err = CheckVerbArg(VerbPushMany, over)
	var refusal *Error
	if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, and this one has 1001 elements in ") {
		t.Fatalf("a push many of 1001 elements gives %v, want R1", err)
	}
	empty, err := bson.Marshal(bson.D{{Key: "kvs", Value: bson.A{}}})
	if err != nil {
		t.Fatal(err)
	}
	err = CheckVerbArg(VerbPutMany, empty)
	if !errors.As(err, &refusal) || refusal.Message != "put many takes 1 to 1000 elements and this one has none. Nothing was written. Send at least one element, or leave the call out." {
		t.Fatalf("a put many of no elements gives %v, want R1a", err)
	}
	null, err := bson.Marshal(bson.D{{Key: "vs", Value: nil}})
	if err != nil {
		t.Fatal(err)
	}
	err = CheckVerbArg(VerbPushMany, null)
	if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "this one has none") {
		t.Fatalf("a push many whose list is null gives %v, want R1a", err)
	}
	ok, _ := ElementsArg([][]byte{emptyDoc})
	if err := CheckVerbArg(VerbPushMany, ok); err != nil {
		t.Fatalf("a push many of one element is refused: %v", err)
	}
}
