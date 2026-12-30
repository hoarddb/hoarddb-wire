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
	"fmt"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// MaxName bounds a database or bucket name on the wire: a bucket name is at most 1021
// bytes, and a database name is held to the same.
const MaxName = 1021

// ringListDepth is the nesting a filter may use: equality matches on scalar fields.
const ringListDepth = 4

// MaxSortKeys bounds the keys of one sorted list.
const MaxSortKeys = 4

// MaxSortCursor bounds a sorted list's cursor.
const MaxSortCursor = 5164

// RingListSort is one key of a sorted list: Field is a declared scalar field or
// "_id_", and Direction is 1 ascending or -1 descending.
type RingListSort struct {
	Field     string
	Direction int32
}

// RingListRequest is the RING_LIST body: one BSON document that names a bucket, a filter and a page.
type RingListRequest struct {
	// Database and Bucket name the bucket. Bucket is empty only with By naming a global index, to
	// read the documents of every bucket the index is over.
	Database, Bucket string
	// Filter is one BSON document of equality matches, or nil.
	Filter []byte
	// Fields names the scalar fields to return besides _id_, or nil for every field.
	Fields []string
	// Sort orders the whole bucket before the page: 1 to 4 declared scalar fields or _id_,
	// each ascending (1) or descending (-1), none twice; nil is the plain list.
	Sort []RingListSort
	// By names an index to read the page from, in the index's order: an ordered index of the bucket,
	// or a global index the bucket is in. "" is the plain list. It excludes Sort, which the node says.
	By string
	// Range bounds the first field of the index By that Filter does not fix; nil bounds nothing.
	Range *RangeBound
	// Reverse reads the index By backwards.
	Reverse bool
	// Limit is the page size; nil leaves it out and asks for the default. A value below 0
	// is carried to the node, which refuses it with the registered text of that refusal.
	Limit *int32
	// Cursor is the opaque resume point of the previous page, or nil for the first.
	Cursor []byte
	// Epoch is the epoch of the client's table; 0 asks the node to route.
	Epoch int64
	// Options is what the list carries besides its filter and page: local, expand and snapshot.
	Options RingReadOptions
}

// RingCountRequest is the RING_COUNT body: one BSON document that names a bucket and a filter.
type RingCountRequest struct {
	// Database and Bucket name the bucket.
	Database, Bucket string
	// Filter is one BSON document of equality matches, or nil.
	Filter []byte
	// By names an index: the count is of the documents a list by it returns. "" names none.
	By string
	// Range bounds the first field of the index By that Filter does not fix; nil bounds nothing.
	Range *RangeBound
}

// The wire documents. Member order is queries Formats' order and is the canonical layout.
type ringListDoc struct {
	Database string          `bson:"database"`
	Bucket   string          `bson:"bucket"`
	Filter   bson.Raw        `bson:"filter,omitempty"`
	Fields   []string        `bson:"fields,omitempty"`
	Sort     []bson.Raw      `bson:"sort,omitempty"`
	By       string          `bson:"by,omitempty"`
	Range    bson.Raw        `bson:"range,omitempty"`
	Reverse  bool            `bson:"reverse,omitempty"`
	Limit    *int32          `bson:"limit,omitempty"`
	Cursor   []byte          `bson:"cursor,omitempty"`
	Epoch    int64           `bson:"epoch,omitempty"`
	Local    bool            `bson:"local,omitempty"`
	Expand   []ringExpandDoc `bson:"expand,omitempty"`
	Snapshot []byte          `bson:"snapshot,omitempty"`
}

type ringCountDoc struct {
	Database string   `bson:"database"`
	Bucket   string   `bson:"bucket"`
	Filter   bson.Raw `bson:"filter,omitempty"`
	By       string   `bson:"by,omitempty"`
	Range    bson.Raw `bson:"range,omitempty"`
}

// checkRingBucketName checks the database name before the bucket name, in that fixed
// order, so a request with both invalid is always refused naming the database: a
// refusal is read, quoted and pinned by tests, so it cannot depend on map order.
func checkRingBucketName(database, bucket string) error {
	if err := checkRingName("database", database); err != nil {
		return err
	}
	return checkRingName("bucket", bucket)
}

// checkRingName applies the one name-length rule to what, so checkRingBucketName can
// order the two names instead of ranging over them.
func checkRingName(what, name string) error {
	if len(name) == 0 || len(name) > MaxName {
		return Refusal("the %s name is %d bytes and must be 1 to %d. Send the name 'show %ss' lists", what, len(name), MaxName, what)
	}
	return nil
}

// checkRingFilter validates a filter document with the library's bounded validator.
func checkRingFilter(filter []byte) error {
	if len(filter) == 0 {
		return nil
	}
	if _, err := bson.Validate(filter, bson.Limits{Depth: ringListDepth, Size: MaxVerbArgBytes}); err != nil {
		return Refusal("the filter is not a valid BSON document: %v. Send one document of equality matches such as {City: \"Oslo\"}", err)
	}
	return nil
}

func checkRingList(req RingListRequest) error {
	if err := checkIndexedBucketName(req.Database, req.Bucket, req.By); err != nil {
		return err
	}
	if err := checkRingFilter(req.Filter); err != nil {
		return err
	}
	if req.Fields != nil {
		if err := CheckFieldNames("fields", req.Fields); err != nil {
			return err
		}
	}
	if err := checkRingSort(req.Sort); err != nil {
		return err
	}
	if err := checkRingBy("list", req.Database, req.Bucket, req.By, req.Range, req.Reverse); err != nil {
		return err
	}
	switch {
	case len(req.Sort) > 0 && len(req.Cursor) > MaxSortCursor:
		return Refusal("the list cursor is %d bytes and at most %d are taken for a sorted list", len(req.Cursor), MaxSortCursor)
	case len(req.Sort) == 0 && req.By != "" && len(req.Cursor) > maxOrderedCursor:
		return Refusal("the list cursor is %d bytes and at most %d are taken for a list by an index", len(req.Cursor), maxOrderedCursor)
	case len(req.Sort) == 0 && req.By == "" && len(req.Cursor) > MaxAfter:
		return Refusal("the list cursor is %d bytes and at most %d are taken", len(req.Cursor), MaxAfter)
	case len(req.Sort) == 0 && len(req.Cursor) >= 30 && req.Cursor[0] == 0x03:
		return Refusal("this cursor continues a sorted list and this list has no sort. Drop the cursor or send the sort it continues")
	case req.Epoch < 0:
		return Refusal("epoch is %d and an epoch counts from 0", req.Epoch)
	}
	return checkRingReadOptions(req.Options)
}

// checkRingSort refuses a sort that is not 1 to 4 keys, each a field name of 1 to
// 255 bytes of UTF-8, none twice, with direction 1 or -1.
func checkRingSort(sorts []RingListSort) error {
	if sorts == nil {
		return nil
	}
	if len(sorts) < 1 || len(sorts) > MaxSortKeys {
		return Refusal("sort is not a list of 1 to %d fields, each written {<field>: 1} for ascending or {<field>: -1} for descending and none named twice: it holds %d entries. Nothing was read. Run 'db.<bucket>.list({sort: [{<field>: -1}], limit: 100})'", MaxSortKeys, len(sorts))
	}
	seen := make(map[string]struct{}, len(sorts))
	for _, key := range sorts {
		if len(key.Field) == 0 || len(key.Field) > 255 || !utf8.ValidString(key.Field) {
			return Refusal("sort is not a list of 1 to %d fields, each written {<field>: 1} for ascending or {<field>: -1} for descending and none named twice: a field name is 1 to 255 bytes of UTF-8. Nothing was read. Run 'db.<bucket>.list({sort: [{<field>: -1}], limit: 100})'", MaxSortKeys)
		}
		if _, twice := seen[key.Field]; twice {
			return Refusal("sort is not a list of 1 to %d fields, each written {<field>: 1} for ascending or {<field>: -1} for descending and none named twice: %q is named twice. Nothing was read. Run 'db.<bucket>.list({sort: [{<field>: -1}], limit: 100})'", MaxSortKeys, key.Field)
		}
		seen[key.Field] = struct{}{}
		if key.Direction != 1 && key.Direction != -1 {
			return Refusal("sort is not a list of 1 to %d fields, each written {<field>: 1} for ascending or {<field>: -1} for descending and none named twice: the direction of %q is %d. Nothing was read. Run 'db.<bucket>.list({sort: [{<field>: -1}], limit: 100})'", MaxSortKeys, key.Field, key.Direction)
		}
	}
	return nil
}

func ringSortDocsOf(sorts []RingListSort) ([]bson.Raw, error) {
	if sorts == nil {
		return nil, nil
	}
	docs := make([]bson.Raw, len(sorts))
	for index, key := range sorts {
		raw, err := bson.Marshal(bson.D{{Key: key.Field, Value: key.Direction}})
		if err != nil {
			return nil, fmt.Errorf("encoding sort key %d: %w", index, err)
		}
		docs[index] = raw
	}
	return docs, nil
}

func ringSortsOf(docs []bson.Raw) ([]RingListSort, error) {
	if docs == nil {
		return nil, nil
	}
	sorts := make([]RingListSort, len(docs))
	for index, doc := range docs {
		elements, err := doc.Elements()
		if err != nil {
			return nil, Refusal("sort entry %d is not a document: %v", index, err)
		}
		if len(elements) != 1 {
			return nil, Refusal("sort entry %d holds %d members and each sort entry is one document of exactly one field", index, len(elements))
		}
		direction, ok := elements[0].Value().Int32OK()
		if !ok {
			return nil, Refusal("sort entry %d names %q and its value is %s; a sort direction is int32 1 ascending or -1 descending", index, elements[0].Key(), elements[0].Value().Type)
		}
		sorts[index] = RingListSort{Field: elements[0].Key(), Direction: direction}
	}
	return sorts, nil
}

// ringListDocOf builds the wire document of a request.
func ringListDocOf(req RingListRequest) (ringListDoc, error) {
	sorts, err := ringSortDocsOf(req.Sort)
	if err != nil {
		return ringListDoc{}, err
	}
	bound, err := ringRangeDocOf(req.Range)
	if err != nil {
		return ringListDoc{}, err
	}
	return ringListDoc{Database: req.Database, Bucket: req.Bucket, Filter: req.Filter, Fields: req.Fields, Sort: sorts, By: req.By, Range: bound, Reverse: req.Reverse, Limit: req.Limit, Cursor: req.Cursor, Epoch: req.Epoch, Local: req.Options.Local, Expand: ringExpandDocsOf(req.Options.Expand), Snapshot: snapshotMemberOf(req.Options.Snapshot)}, nil
}

// EncodeRingList returns the RING_LIST body for req. It refuses a request DecodeRingList
// would not accept, with INVALID_ARGUMENT.
func EncodeRingList(req RingListRequest) ([]byte, error) {
	if err := checkRingList(req); err != nil {
		return nil, err
	}
	doc, err := ringListDocOf(req)
	if err != nil {
		return nil, err
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encoding a list request: %w", err)
	}
	return raw, nil
}

// DecodeRingList reads a RING_LIST body written by EncodeRingList. It never panics: the
// document is validated (size, depth) before it is unpacked, and it is accepted only if it
// re-encodes to the same bytes, so a reordered, duplicated or extra member, a widened
// number and a written default are all refused.
func DecodeRingList(raw []byte) (RingListRequest, error) {
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringListDepth + 1, Size: MaxVerbArgBytes + 3*MaxName + MaxSortCursor + ringMaxFieldsBytes + ringMaxRangeBytes + MaxOptionsTrailer}); err != nil {
		return RingListRequest{}, Refusal("a list request is not a valid BSON document: %v", err)
	}
	// The fields member is judged from the raw document first, so a wrong type or an empty
	// array is refused naming the member, not as a generic unpacking error.
	fieldNames, hasFields, err := rawFieldNames(raw)
	if err != nil {
		return RingListRequest{}, err
	}
	if hasFields {
		if err := CheckFieldNames("fields", fieldNames); err != nil {
			return RingListRequest{}, err
		}
	}
	if err := checkSnapshotMember(raw, "a list request"); err != nil {
		return RingListRequest{}, err
	}
	bound, err := rawRange(raw)
	if err != nil {
		return RingListRequest{}, err
	}
	var doc ringListDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingListRequest{}, Refusal("a list request is not the document of a list (database, bucket, filter, fields as an array of strings, sort as an array of single-field documents, by as a string, range as a document, reverse as a bool, limit as int32, cursor as binary, epoch as int64): %v", err)
	}
	sorts, err := ringSortsOf(doc.Sort)
	if err != nil {
		return RingListRequest{}, err
	}
	req := RingListRequest{Database: doc.Database, Bucket: doc.Bucket, Filter: doc.Filter, Fields: doc.Fields, Sort: sorts, By: doc.By, Range: bound, Reverse: doc.Reverse, Limit: doc.Limit, Cursor: doc.Cursor, Epoch: doc.Epoch,
		Options: RingReadOptions{Local: doc.Local, Expand: ringExpandSpecsOf(doc.Expand), Snapshot: snapshotIDOf(doc.Snapshot)}}
	if err := checkRingList(req); err != nil {
		return RingListRequest{}, err
	}
	canonical, err := ringListDocOf(req)
	if err != nil {
		return RingListRequest{}, err
	}
	again, err := bson.Marshal(canonical)
	if err != nil {
		return RingListRequest{}, Refusal("a list request holds a value that cannot be read back: %v", err)
	}
	if !bytes.Equal(again, raw) {
		return RingListRequest{}, Refusal("a list request does not have the canonical layout (members in order, none duplicated or extra, the stated types, absent rather than empty or 0 for the epoch and the cursor)")
	}
	return req, nil
}

func ringCountDocOf(req RingCountRequest) (ringCountDoc, error) {
	bound, err := ringRangeDocOf(req.Range)
	if err != nil {
		return ringCountDoc{}, err
	}
	return ringCountDoc{Database: req.Database, Bucket: req.Bucket, Filter: req.Filter, By: req.By, Range: bound}, nil
}

func checkRingCount(req RingCountRequest) error {
	if err := checkIndexedBucketName(req.Database, req.Bucket, req.By); err != nil {
		return err
	}
	if err := checkRingFilter(req.Filter); err != nil {
		return err
	}
	return checkRingBy("count", req.Database, req.Bucket, req.By, req.Range, false)
}

// EncodeRingCount returns the RING_COUNT body for req. It refuses a request
// DecodeRingCount would not accept, with INVALID_ARGUMENT.
func EncodeRingCount(req RingCountRequest) ([]byte, error) {
	if err := checkRingCount(req); err != nil {
		return nil, err
	}
	doc, err := ringCountDocOf(req)
	if err != nil {
		return nil, err
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encoding a count request: %w", err)
	}
	return raw, nil
}

// DecodeRingCount reads a RING_COUNT body written by EncodeRingCount, with the rules of
// DecodeRingList. A count takes no limit and no cursor: a limited count is a wrong number.
func DecodeRingCount(raw []byte) (RingCountRequest, error) {
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringListDepth + 1, Size: MaxVerbArgBytes + 3*MaxName + ringMaxRangeBytes}); err != nil {
		return RingCountRequest{}, Refusal("a count request is not a valid BSON document: %v", err)
	}
	if _, err := bson.Raw(raw).LookupErr("snapshot"); err == nil {
		return RingCountRequest{}, snapshotUnserved("count")
	}
	bound, err := rawRange(raw)
	if err != nil {
		return RingCountRequest{}, err
	}
	var doc ringCountDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingCountRequest{}, Refusal("a count request is not the document of a count (database, bucket, filter, by as a string, range as a document): %v", err)
	}
	req := RingCountRequest{Database: doc.Database, Bucket: doc.Bucket, Filter: doc.Filter, By: doc.By, Range: bound}
	if err := checkRingCount(req); err != nil {
		return RingCountRequest{}, err
	}
	canonical, err := ringCountDocOf(req)
	if err != nil {
		return RingCountRequest{}, err
	}
	again, err := bson.Marshal(canonical)
	if err != nil {
		return RingCountRequest{}, Refusal("a count request holds a value that cannot be read back: %v", err)
	}
	if !bytes.Equal(again, raw) {
		return RingCountRequest{}, Refusal("a count request does not have the canonical layout (database, bucket and an optional filter, by and range in that order, and nothing else: a count takes no limit)")
	}
	return req, nil
}
