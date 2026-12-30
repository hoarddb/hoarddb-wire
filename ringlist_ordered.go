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
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

const (
	// maxOrderedCursor bounds the cursor of a list by an ordered index: it holds the up to four
	// component values of the last entry, each of at most maxIndexValueBytes.
	maxOrderedCursor = 5147
	// maxIndexValueBytes is the longest value an ordered index holds.
	maxIndexValueBytes = 1024
	// ringMaxRangeBytes bounds the range member of a list or count: one field name and two values.
	ringMaxRangeBytes = ringMaxFieldName + 2*maxIndexValueBytes + 64
	// orderedCursorVersion is the first byte of the cursor of a list by an ordered index.
	orderedCursorVersion = 2
)

// RangeBound bounds one field of an ordered index in a list or count that names the index with By:
// the first field of the index that the filter does not fix with an equality.
type RangeBound struct {
	// Field is the declared name of the bounded field.
	Field string
	// From and To are the inclusive ends in the field's declared order, as BSON values; the zero
	// RawValue leaves that end open.
	From, To bson.RawValue
	// Prefix takes every value of a string field that begins with it; "" is none. It excludes From and To.
	Prefix string
}

// rangeShape is the form the refusals of a malformed range quote.
const rangeShape = `write range: {<Field>: {from: <low>, to: <high>}}, with either end left out, or range: {<Field>: {prefix: "<start>"}}`

// ringRangeDocOf is the wire document of bound: {<Field>: {from, to}} or {<Field>: {prefix}}, the
// members that are set, in that order. nil is no member.
func ringRangeDocOf(bound *RangeBound) (bson.Raw, error) {
	if bound == nil {
		return nil, nil
	}
	ends := bson.D{}
	if !bound.From.IsZero() {
		ends = append(ends, bson.E{Key: "from", Value: bound.From})
	}
	if !bound.To.IsZero() {
		ends = append(ends, bson.E{Key: "to", Value: bound.To})
	}
	if bound.Prefix != "" {
		ends = append(ends, bson.E{Key: "prefix", Value: bound.Prefix})
	}
	raw, err := bson.Marshal(bson.D{{Key: bound.Field, Value: ends}})
	if err != nil {
		return nil, Refusal("range on %q holds a value that cannot be written as BSON: %v. Nothing was read; %s", bound.Field, err, rangeShape)
	}
	return raw, nil
}

// ringRangeOf reads the range member of a list or count. It refuses anything but one field with from
// and to, either left out, or with a prefix alone.
func ringRangeOf(raw bson.Raw) (*RangeBound, error) {
	fields, err := raw.Elements()
	if err != nil || len(fields) != 1 {
		return nil, Refusal("range does not name exactly one field. Nothing was read; %s", rangeShape)
	}
	bound := &RangeBound{Field: fields[0].Key()}
	ends, isDocument := fields[0].Value().DocumentOK()
	if !isDocument {
		return nil, Refusal("range on %q is a %s and must be a document. Nothing was read; %s", bound.Field, fields[0].Value().Type, rangeShape)
	}
	members, err := ends.Elements()
	if err != nil {
		return nil, Refusal("range on %q is not a valid document: %v. Nothing was read; %s", bound.Field, err, rangeShape)
	}
	for _, member := range members {
		switch member.Key() {
		case "from":
			bound.From = member.Value()
		case "to":
			bound.To = member.Value()
		case "prefix":
			prefix, isString := member.Value().StringValueOK()
			if !isString || prefix == "" {
				return nil, Refusal("the prefix of range on %q must be a string of at least one character. Nothing was read; %s", bound.Field, rangeShape)
			}
			bound.Prefix = prefix
		default:
			return nil, Refusal("range on %q has a member %q, and a range takes from, to and prefix. Nothing was read; %s", bound.Field, member.Key(), rangeShape)
		}
	}
	return bound, checkRangeBound(bound)
}

// checkRangeBound refuses a bound that names no field, bounds nothing, or mixes a prefix with ends.
func checkRangeBound(bound *RangeBound) error {
	switch {
	case bound == nil:
		return nil
	case len(bound.Field) == 0 || len(bound.Field) > ringMaxFieldName:
		return Refusal("the field name of range is %d bytes and must be 1 to %d. Nothing was read; %s", len(bound.Field), ringMaxFieldName, rangeShape)
	case bound.Prefix != "" && (!bound.From.IsZero() || !bound.To.IsZero()):
		return Refusal("range on %q has a prefix and also from or to, and it takes one or the other. Nothing was read; %s", bound.Field, rangeShape)
	case bound.Prefix == "" && bound.From.IsZero() && bound.To.IsZero():
		return Refusal("range on %q has no from, to or prefix, so it bounds nothing. Nothing was read; %s", bound.Field, rangeShape)
	}
	return nil
}

// checkRingBy judges the by and range members of a list or count, and a list's reverse: an index
// name is 1 to MaxName bytes of text, and a range or a reverse needs one.
func checkRingBy(verb, database, bucket, by string, bound *RangeBound, reverse bool) error {
	if by == "" {
		if bound != nil || reverse {
			return Refusal("range and reverse read an ordered index, and this %s of %s.%s names none with by. Nothing was read. "+
				"Run 'describe bucket %s in %s' to see the indexes and add by: \"<Index>\", or leave range and reverse out", verb, database, bucket, bucket, database)
		}
		return nil
	}
	if len(by) > MaxName || !utf8.ValidString(by) {
		return Refusal("by is %d bytes and an index name is 1 to %d bytes of text. Send a name 'describe bucket %s in %s' lists", len(by), MaxName, bucket, database)
	}
	return checkRangeBound(bound)
}

// checkIndexedBucketName is checkRingBucketName for a request that may read an index: with by, an empty
// bucket asks for the documents of every bucket of a global index.
func checkIndexedBucketName(database, bucket, by string) error {
	if by != "" && bucket == "" {
		return checkRingName("database", database)
	}
	return checkRingBucketName(database, bucket)
}

// rawRange reads the range member of a list or count from the raw document, so a wrong shape is
// refused naming range. It is nil when the member is absent.
func rawRange(raw []byte) (*RangeBound, error) {
	member, err := bson.Raw(raw).LookupErr("range")
	if err != nil {
		return nil, nil //nolint:nilerr // an absent member is no range
	}
	document, isDocument := member.DocumentOK()
	if !isDocument {
		return nil, Refusal("range is a %s and must be a document. Nothing was read; %s", member.Type, rangeShape)
	}
	if len(document) > ringMaxRangeBytes {
		return nil, Refusal("range is %d bytes and at most %d are taken. Nothing was read; %s", len(document), ringMaxRangeBytes, rangeShape)
	}
	return ringRangeOf(document)
}
