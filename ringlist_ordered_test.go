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
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// orderedValue is given as the typed value a range end carries.
func orderedValue(t *testing.T, given any) bson.RawValue {
	t.Helper()
	kind, raw, err := bson.MarshalValue(given)
	if err != nil {
		t.Fatal(err)
	}
	return bson.RawValue{Type: kind, Value: raw}
}

// indexPageEntries is a page of one empty document.
func indexPageEntries(t *testing.T) []byte {
	t.Helper()
	entries, err := sgEncodeEntries([]ListEntry{{Slot: 7, EncID: []byte{0x50, 'a', 0, 0}, Body: []byte{5, 0, 0, 0, 0}}})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

// TestAListByAnIndexEncodesAsTheVectorsDo: by, range and reverse sit where the server's own rows have them,
// in a list and in a count, and an index read of every bucket names none.
func TestAListByAnIndexEncodesAsTheVectorsDo(t *testing.T) {
	filter, err := bson.Marshal(bson.D{{Key: "To", Value: "u1"}})
	if err != nil {
		t.Fatal(err)
	}
	one := int32(1)
	lists := map[string]RingListRequest{
		"ring list: by a global index": {Database: "social", Bucket: "Follow", Filter: filter, By: "FollowersOf"},
		"ring list: by a global index, a range, in reverse, one page": {Database: "social", Bucket: "Follow", Filter: filter, Limit: &one, By: "FollowersOf",
			Range: &RangeBound{Field: "At", From: orderedValue(t, int64(1)), To: orderedValue(t, int64(9))}, Reverse: true},
		"ring list: every bucket of a global index": {Database: "social", Filter: filter, By: "FollowersOf"},
	}
	for name, request := range lists {
		row := dropVectorRows(t, name)[name]
		raw, err := EncodeRingList(request)
		if err != nil || !bytes.Equal(raw, row.Request) {
			t.Errorf("%s: encoded\n     %x, %v\nwant %x", name, raw, err, row.Request)
		}
		if decoded, err := DecodeRingList(row.Request); err != nil || !reflect.DeepEqual(decoded, request) {
			t.Errorf("%s: decoded %+v, %v; want %+v", name, decoded, err, request)
		}
	}
	const counted = "ring count: by a global index"
	row, count := dropVectorRows(t, counted)[counted], RingCountRequest{Database: "social", Bucket: "Follow", Filter: filter, By: "FollowersOf"}
	raw, err := EncodeRingCount(count)
	if err != nil || !bytes.Equal(raw, row.Request) {
		t.Errorf("%s: encoded\n     %x, %v\nwant %x", counted, raw, err, row.Request)
	}
	if decoded, err := DecodeRingCount(row.Request); err != nil || !reflect.DeepEqual(decoded, count) {
		t.Errorf("%s: decoded %+v, %v; want %+v", counted, decoded, err, count)
	}
}

// TestAMalformedIndexReadIsRefusedInTheServersWords: what no server takes is refused before it is sent, with
// the text the server gives.
func TestAMalformedIndexReadIsRefusedInTheServersWords(t *testing.T) {
	end := orderedValue(t, int64(1))
	for name, tc := range map[string]struct {
		request RingListRequest
		want    string
	}{
		"a range without by":   {RingListRequest{Range: &RangeBound{Field: "At", From: end}}, "this list of app.Post names none with by"},
		"reverse without by":   {RingListRequest{Reverse: true}, `Run 'describe bucket Post in app' to see the indexes and add by: "<Index>"`},
		"a range of no field":  {RingListRequest{By: "ByAt", Range: &RangeBound{From: end}}, "the field name of range is 0 bytes"},
		"an unbounded range":   {RingListRequest{By: "ByAt", Range: &RangeBound{Field: "At"}}, "has no from, to or prefix, so it bounds nothing"},
		"a prefix with an end": {RingListRequest{By: "ByAt", Range: &RangeBound{Field: "At", From: end, Prefix: "a"}}, "has a prefix and also from or to"},
		"a name too long":      {RingListRequest{By: strings.Repeat("n", MaxName+1)}, "by is 1022 bytes and an index name is 1 to 1021 bytes of text"},
	} {
		tc.request.Database, tc.request.Bucket = "app", "Post"
		if _, err := EncodeRingList(tc.request); err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "read") && name != "a name too long" {
			t.Errorf("%s: a list answers %v, want a refusal with %q", name, err, tc.want)
		}
		if tc.request.Reverse {
			continue // a count has no direction
		}
		_, err := EncodeRingCount(RingCountRequest{Database: "app", Bucket: "Post", By: tc.request.By, Range: tc.request.Range})
		if want := strings.Replace(tc.want, "this list", "this count", 1); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: a count answers %v, want a refusal with %q", name, err, want)
		}
	}
	for name, bound := range map[string]any{
		"a range that is no document": "At",
		"a range of two fields":       bson.D{{Key: "At", Value: bson.D{{Key: "from", Value: 1}}}, {Key: "To", Value: bson.D{{Key: "from", Value: 1}}}},
		"a range with another member": bson.D{{Key: "At", Value: bson.D{{Key: "above", Value: 1}}}},
		"an empty prefix":             bson.D{{Key: "At", Value: bson.D{{Key: "prefix", Value: ""}}}},
	} {
		raw, err := bson.Marshal(bson.D{{Key: "database", Value: "app"}, {Key: "bucket", Value: "Post"}, {Key: "by", Value: "ByAt"}, {Key: "range", Value: bound}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := DecodeRingList(raw); err == nil || !strings.Contains(err.Error(), "write range: {<Field>: {from: <low>, to: <high>}}") {
			t.Errorf("%s answers %v, want a refusal that quotes the form of a range", name, err)
		}
	}
}

// TestAReplyCarriesTheFieldsFilteredAfterTheIndex: the last member of a page names the filter's fields the index
// did not bound, and kinds the bucket of each document of a read of every bucket.
func TestAReplyCarriesTheFieldsFilteredAfterTheIndex(t *testing.T) {
	reply := RingReply{Entries: indexPageEntries(t), FilteredAfterIndex: []string{"Note", "Kind"}}
	raw, err := EncodeRingReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	elements, err := bson.Raw(raw).Elements()
	if err != nil || elements[len(elements)-1].Key() != "filtered_after_index" {
		t.Fatalf("the last member is not filtered_after_index: %v, %v", bson.Raw(raw), err)
	}
	if decoded, err := DecodeRingReply(raw); err != nil || !reflect.DeepEqual(decoded.FilteredAfterIndex, reply.FilteredAfterIndex) {
		t.Errorf("read back %q, %v; want %q", decoded.FilteredAfterIndex, err, reply.FilteredAfterIndex)
	}
	if _, err := EncodeRingReply(RingReply{FilteredAfterIndex: []string{"Note", "Note"}}); err == nil {
		t.Error("a reply that names one field twice is accepted")
	}
	const every = "ring list: every bucket of a global index"
	if decoded, err := DecodeRingReply(dropVectorRows(t, every)[every].Response); err != nil || !reflect.DeepEqual(decoded.Kinds, []string{"Follow"}) {
		t.Errorf("%s: kinds are %q, %v; want Follow", every, decoded.Kinds, err)
	}
}

// TestAnOrderedCursorAtItsLargestIsAccepted: a cursor of an ordered index holds up to four components of 1,024
// bytes, more than a store list's. The page that carries it is read, and the next page's request takes it back.
func TestAnOrderedCursorAtItsLargestIsAccepted(t *testing.T) {
	const largest = 5147
	entries := indexPageEntries(t)
	cursor := append([]byte{2}, bytes.Repeat([]byte{0xAB}, largest-1)...)
	raw, err := EncodeRingReply(RingReply{Entries: entries, More: true, Cursor: cursor})
	if err != nil {
		t.Fatalf("a page with a cursor of %d bytes is refused: %v", largest, err)
	}
	if decoded, err := DecodeRingReply(raw); err != nil || !bytes.Equal(decoded.Cursor, cursor) {
		t.Errorf("the cursor reads back as %d bytes, %v", len(decoded.Cursor), err)
	}
	body, err := EncodeRingList(RingListRequest{Database: "app", Bucket: "Post", By: "ByAt", Cursor: cursor})
	if err != nil {
		t.Fatalf("a list by an index with that cursor is refused: %v", err)
	}
	if decoded, err := DecodeRingList(body); err != nil || !bytes.Equal(decoded.Cursor, cursor) {
		t.Errorf("the request's cursor reads back as %d bytes, %v", len(decoded.Cursor), err)
	}
	over := append(cursor, 0)
	if _, err := EncodeRingReply(RingReply{Entries: entries, More: true, Cursor: over}); err == nil {
		t.Errorf("a page with a cursor of %d bytes is accepted", len(over))
	}
	if _, err := EncodeRingList(RingListRequest{Database: "app", Bucket: "Post", By: "ByAt", Cursor: over}); err == nil {
		t.Errorf("a list with a cursor of %d bytes is accepted", len(over))
	}
	if _, err := EncodeRingReply(RingReply{Elements: [][]byte{{5, 0, 0, 0, 0}}, More: true, Cursor: cursor}); err == nil {
		t.Error("a store page, which has no entries, takes a cursor of an ordered index's length")
	}
}

// TestTheProgressOfAnOrderedBuildIsRead: ordered_built is a member of the reply, 0 to 8192 and set only while an
// ordered index is building.
func TestTheProgressOfAnOrderedBuildIsRead(t *testing.T) {
	const name = "ring admin: describe a bucket whose ordered index is building"
	row := dropVectorRows(t, name)[name]
	reply, err := DecodeRingAdminReply(row.Response)
	if err != nil || reply.OrderedBuilt != 4096 {
		t.Fatalf("ordered_built reads %d, %v; want 4096", reply.OrderedBuilt, err)
	}
	if raw, err := EncodeRingAdminReply(reply); err != nil || !bytes.Equal(raw, row.Response) {
		t.Errorf("the reply writes back\n     %x, %v\nwant %x", raw, err, row.Response)
	}
	for _, built := range []int{-1, Slots + 1} {
		reply.OrderedBuilt = built
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("ordered_built %d is accepted", built)
		}
	}
	reply.OrderedBuilt, reply.Indexes[0].State = 1, AdminIndexReady
	if _, err := EncodeRingAdminReply(reply); err == nil {
		t.Error("progress is accepted when no ordered index is building")
	}
}
