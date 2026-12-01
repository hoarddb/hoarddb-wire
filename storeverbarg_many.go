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
	"fmt"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// MaxManyElements is the most elements one push many or put many carries. The server's
// own constant is written into server-limits.json, and a test holds this one to it.
const MaxManyElements = 1000

// The wire documents of the many-element args: one member, an array whose every item is byte for byte the
// single verb's arg. Field order is the canonical byte layout.
type (
	// ElementsArgDoc is the {vs: [v, ...]} arg of a push many to a fifoStore or lifoStore.
	ElementsArgDoc struct {
		Vs [][]byte `bson:"vs"`
	}
	// HeapElementsArgDoc is the {es: [{p, e, v}, ...]} arg of a push many to a heapStore.
	HeapElementsArgDoc struct {
		Es []HeapPushArgDoc `bson:"es"`
	}
	// KeyedElementsArgDoc is the {kvs: [{k, v}, ...]} arg of a put many to a hashStore or btreeStore.
	KeyedElementsArgDoc struct {
		Kvs []PutArgDoc `bson:"kvs"`
	}
)

// HeapElement is one entry of a push many to a heapStore: a priority, the entry id that names it and the
// element, one BSON document.
//
// The fields are in the order a driver's push to a heapStore takes its arguments, the entry id, the priority, the
// element; the bytes of the arg keep the wire order {p, e, v}.
type HeapElement struct {
	EntryID  string
	Priority int64
	Element  []byte
}

// KeyedElement is one element of a put many: the key it is stored under and the element, one BSON document.
type KeyedElement struct {
	Key     string
	Element []byte
}

// decimalDigits is the number of decimal digits of a non-negative i: the length of its array key.
func decimalDigits(i int) int {
	digits := 1
	for ; i >= 10; i /= 10 {
		digits++
	}
	return digits
}

// ElementsArgSize is the encoded size of the {vs} arg over elements, 14 + the sum of 7 + d(i) + len(v_i)
// , so a loader cuts a list at 1 MiB without encoding it twice.
func ElementsArgSize(elements [][]byte) int {
	size := 14
	for i, element := range elements {
		size += 7 + decimalDigits(i) + len(element)
	}
	return size
}

// HeapElementsArgSize is the encoded size of the {es} arg: 14 + the sum of 34 + d(i) + len(e_i) + len(v_i).
func HeapElementsArgSize(entries []HeapElement) int {
	size := 14
	for i, entry := range entries {
		size += 34 + decimalDigits(i) + len(entry.EntryID) + len(entry.Element)
	}
	return size
}

// KeyedElementsArgSize is the encoded size of the {kvs} arg: 15 + the sum of 23 + d(i) + len(k_i) + len(v_i).
func KeyedElementsArgSize(elements []KeyedElement) int {
	size := 15
	for i, element := range elements {
		size += 23 + decimalDigits(i) + len(element.Key) + len(element.Element)
	}
	return size
}

// Many-element refusals, in the words the server's edge gives them, so
// the driver and the server say the same thing about the same list.

// manyTooLargeRefusal is R1: more than MaxManyElements elements or an arg over MaxVerbArgBytes.
func manyTooLargeRefusal(verb string, count, size int) error {
	return VerbArgRefusal("%s takes 1 to %d elements and an arg of at most %d bytes in one call, and this one has %d elements in %d bytes. "+
		"Nothing was written. Split the elements into calls of at most %d elements and 1 MiB each; the elements of one call are written together or not at all.",
		verb, MaxManyElements, MaxVerbArgBytes, count, size, MaxManyElements)
}

// manyEmptyRefusal is R1a: a list with no element.
func manyEmptyRefusal(verb string) error {
	return VerbArgRefusal("%s takes 1 to %d elements and this one has none. Nothing was written. Send at least one element, or leave the call out.", verb, MaxManyElements)
}

// manyElementRefusal is R2: element index of list is refused for reason, the single verb's own reason.
func manyElementRefusal(verb, list string, index int, reason string) error {
	return VerbArgRefusal("%s: element %d (%s[%d]): %s. Nothing was written: no element of this call is stored. Fix element %d and send the whole call again.",
		verb, index, list, index, reason, index)
}

// manyBoundsRefusal is R1 or R1a for a list of count elements whose arg would be size bytes, nil when it fits.
func manyBoundsRefusal(verb string, count, size int) error {
	switch {
	case count == 0:
		return manyEmptyRefusal(verb)
	case count > MaxManyElements || size > MaxVerbArgBytes:
		return manyTooLargeRefusal(verb, count, size)
	}
	return nil
}

// ElementsArg is the {vs: [v, ...]} arg of a push many to a fifoStore or lifoStore: 1 to 1,000 elements in
// an arg of at most 1 MiB, each a non-empty BSON document, appended in list order. The owner writes every
// element or none.
func ElementsArg(elements [][]byte) ([]byte, error) {
	if err := manyBoundsRefusal("push many", len(elements), ElementsArgSize(elements)); err != nil {
		return nil, err
	}
	for i, element := range elements {
		if reason := verbElementReason(element); reason != "" {
			return nil, manyElementRefusal("push many", "vs", i, reason)
		}
	}
	return marshalManyArg(ElementsArgDoc{Vs: elements})
}

// HeapElementsArg is the {es: [{p, e, v}, ...]} arg of a push many to a heapStore: each item is the arg a
// single heap push of that entry takes. A (priority, entry id) pair named twice is refused by the owner.
func HeapElementsArg(entries []HeapElement) ([]byte, error) {
	if err := manyBoundsRefusal("push many", len(entries), HeapElementsArgSize(entries)); err != nil {
		return nil, err
	}
	items := make([]HeapPushArgDoc, len(entries))
	for i, entry := range entries {
		if reason := heapItemReason(entry); reason != "" {
			return nil, manyElementRefusal("push many", "es", i, reason)
		}
		items[i] = HeapPushArgDoc{P: entry.Priority, E: entry.EntryID, V: entry.Element}
	}
	return marshalManyArg(HeapElementsArgDoc{Es: items})
}

// KeyedElementsArg is the {kvs: [{k, v}, ...]} arg of a put many to a hashStore or btreeStore: each item is
// the arg a single put of that key takes. A key named twice is refused by the owner.
func KeyedElementsArg(elements []KeyedElement) ([]byte, error) {
	if err := manyBoundsRefusal("put many", len(elements), KeyedElementsArgSize(elements)); err != nil {
		return nil, err
	}
	items := make([]PutArgDoc, len(elements))
	for i, element := range elements {
		if reason := keyedItemReason(element); reason != "" {
			return nil, manyElementRefusal("put many", "kvs", i, reason)
		}
		items[i] = PutArgDoc{K: element.Key, V: element.Element}
	}
	return marshalManyArg(KeyedElementsArgDoc{Kvs: items})
}

// heapItemReason is why one heap entry is refused, in the single verb's order of checks (priority, entry
// id, element), "" when it is taken.
func heapItemReason(entry HeapElement) string {
	if reason := verbPriorityReason(entry.Priority); reason != "" {
		return reason
	}
	if reason, _ := verbKeyReason("e", len(entry.EntryID), utf8.ValidString(entry.EntryID)); reason != "" {
		return reason
	}
	return verbElementReason(entry.Element)
}

// keyedItemReason is why one keyed element is refused, in the single put's order (key, element).
func keyedItemReason(element KeyedElement) string {
	if reason, _ := verbKeyReason("k", len(element.Key), utf8.ValidString(element.Key)); reason != "" {
		return reason
	}
	return verbElementReason(element.Element)
}

// marshalManyArg writes a many-element arg document.
func marshalManyArg(doc any) ([]byte, error) {
	arg, err := bson.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encoding a many-element store verb arg: %w", err)
	}
	return arg, nil
}

// checkManyCount is the edge's count check of a decoded push many or put many arg (R1 and R1a): the arg's one
// member holds a list of 1 to MaxManyElements items. The layout of the items is the encoders' and the owner's
// to check; a request that carries an item this driver would not write is refused by the owner.
func checkManyCount(verb byte, doc bson.D, size int) error {
	name := "push many"
	if verb == VerbPutMany {
		name = "put many"
	}
	if len(doc) != 1 {
		return nil
	}
	if doc[0].Value == nil {
		// A nil Go list marshals to null: an empty list.
		return manyEmptyRefusal(name)
	}
	list, isList := doc[0].Value.(bson.A)
	if !isList {
		return nil
	}
	return manyBoundsRefusal(name, len(list), size)
}
