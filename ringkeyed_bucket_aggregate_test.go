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
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// The hex below is what the server's own codec writes for the same request or reply (its
// EncodeRingKeyed and EncodeRingReply, at the commit that added aggregate kinds 4 to 6), so a
// byte this module writes differently is a request the server reads as something else.
const (
	bucketSumHex     = "00000000000000090000000000000004000000008b00000000000000070000000000000003000000000000000200000000000000000000000000000000000005040543656e7473000000000000000000"
	bucketSumByHex   = "00000000000000090000000000000004000000008b00000000000000070000000000000003000000000000000200000000000000000000000000000000000005050543656e747303736b75003200030102030000001414000000024369747900050000004f736c6f0000"
	bucketCountByHex = "00000000000000090000000000000004000000008b00000000000000070000000000000003000000000000000200000000000000000000000000000000000005060003736b7503e8000000000000"
	documentSumHex   = "00000000000000090000000000000004000000008b000000000000000700000000000000030000000000000002000000000000000000000000000000005061646100000005010543656e74730000000000"
	bucketReplyHex   = "5300000008666f756e640001107363616e6e65640009000000086d6f7265000105637572736f7200030000000001020305616767726567617465001200000000120000001273756d002a000000000000000000"
)

func osloFilter(t *testing.T) []byte {
	t.Helper()
	filter, err := bson.Marshal(bson.D{{Key: "City", Value: "Oslo"}})
	if err != nil {
		t.Fatal(err)
	}
	return filter
}

// bucketAggregateRead is a bucket-wide aggregate read of store field 5 of bucket 7: no document id.
func bucketAggregateRead(aggregate RingAggregateRead, limit uint16, after []byte) RingRead {
	return RingRead{Class: RingClassAggregate, BucketID: 7, DeclVersion: 3, SchemaVersionSeen: 2, FieldID: 5,
		Limit: limit, After: after, Aggregate: &aggregate}
}

func encodeKeyedRead(read RingRead) ([]byte, error) {
	return EncodeRingKeyed(RingKeyedRequest{Prologue: RingPrologue{Epoch: 9, StateSeq: 4}, Read: &read})
}

func fromHex(t *testing.T, text string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// A bucket-wide aggregate read writes 0x00 where a document read writes its id, and ends with a
// 4-byte filter length and the filter, byte for byte as the server writes it.
func TestBucketAggregateWireRoundTripsWithMarkerAndFilter(t *testing.T) {
	rows := []struct {
		name string
		read RingRead
		want string
	}{
		{"bucket sum", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents"}, 0, nil), bucketSumHex},
		{"bucket sum by, a filter and a page cursor", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSumBy, Field: "Cents", By: "sku", Filter: osloFilter(t)}, 50, []byte{1, 2, 3}), bucketSumByHex},
		{"bucket count by", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketCountBy, By: "sku"}, 1000, nil), bucketCountByHex},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			raw, err := encodeKeyedRead(row.read)
			if err != nil {
				t.Fatalf("EncodeRingKeyed refused a bucket aggregate read: %v", err)
			}
			if got := hex.EncodeToString(raw); got != row.want {
				t.Fatalf("bytes differ from the server's\n got %s\nwant %s", got, row.want)
			}
			if marker := raw[RingPrologueLen+1+HeaderLen]; marker != 0x00 {
				t.Errorf("the byte after the header is 0x%02x, want the 0x00 marker that stands for no document id", marker)
			}
			decoded, err := DecodeRingKeyed(raw)
			if err != nil || decoded.Read == nil {
				t.Fatalf("DecodeRingKeyed: %+v, %v", decoded, err)
			}
			if !reflect.DeepEqual(*decoded.Read, row.read) {
				t.Errorf("decoded %+v (aggregate %+v)\n   want %+v (aggregate %+v)", *decoded.Read, *decoded.Read.Aggregate, row.read, *row.read.Aggregate)
			}
		})
	}
}

// The marker belongs to kinds 4 to 6 only: a document kind keeps its id, a bucket kind has none,
// and no other read class starts with it.
func TestBucketAggregateWireRefusesMarkerOnDocumentKinds(t *testing.T) {
	ada := []byte{0x50, 'a', 'd', 'a', 0, 0}
	withID := bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents"}, 0, nil)
	withID.EncID = ada
	noID := bucketAggregateRead(RingAggregateRead{Kind: AggregateReadSum, Field: "Cents"}, 0, nil)
	filtered := bucketAggregateRead(RingAggregateRead{Kind: AggregateReadSum, Field: "Cents", Filter: osloFilter(t)}, 0, nil)
	filtered.EncID = ada
	encodes := []struct {
		name string
		read RingRead
		want string
	}{
		{"a bucket kind with a document id", withID, "carries no document id"},
		{"a document kind without a document id", noID, "needs its document id"},
		{"a document kind with a filter", filtered, "takes no filter"},
	}
	for _, row := range encodes {
		if _, err := encodeKeyedRead(row.read); err == nil || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: EncodeRingKeyed answered %v, want a refusal containing %q", row.name, err, row.want)
		}
	}

	// The bucket sum's bytes with the kind byte turned to 1 (a document sum): marker and no id.
	documentKind := fromHex(t, bucketSumHex)
	kindAt := RingPrologueLen + 1 + HeaderLen + 1 + 2
	documentKind[kindAt] = AggregateReadSum
	if _, err := DecodeRingKeyed(documentKind); err == nil || !strings.Contains(err.Error(), "marker is only for bucket kinds 4 to 6") {
		t.Errorf("DecodeRingKeyed of a document kind behind the marker answered %v, want the marker refusal", err)
	}
	// The same bytes under the store count class: no other class takes the marker.
	otherClass := fromHex(t, bucketSumHex)
	otherClass[RingPrologueLen] = RingClassStoreCount
	if _, err := DecodeRingKeyed(otherClass); err == nil || !strings.Contains(err.Error(), "only a bucket aggregate read (kind 4 to 6) or a bucket-wide nearest takes it") {
		t.Errorf("DecodeRingKeyed of a store count behind the marker answered %v, want the marker refusal", err)
	}
	// A document kind with bytes after its cursor: it has no filter trailer.
	trailing := append(fromHex(t, documentSumHex), 0, 0, 0, 0)
	if _, err := DecodeRingKeyed(trailing); err == nil {
		t.Error("DecodeRingKeyed accepted a document aggregate read with a filter trailer")
	}
	// A bucket kind cut before its filter length.
	short := fromHex(t, bucketSumHex)
	if _, err := DecodeRingKeyed(short[:len(short)-2]); err == nil || !strings.Contains(err.Error(), "4-byte filter length") {
		t.Errorf("DecodeRingKeyed of a bucket read cut inside its filter length answered %v", err)
	}
	// A filter length that claims more than the frame holds.
	lying := fromHex(t, bucketSumHex)
	lying[len(lying)-1] = 9
	if _, err := DecodeRingKeyed(lying); err == nil || !strings.Contains(err.Error(), "claims 9 bytes") {
		t.Errorf("DecodeRingKeyed of a filter length past the frame answered %v", err)
	}
}

// A page of a bucket by form holds at most 1,000 values, a plain bucket sum takes no limit or
// cursor, and the filter is one valid BSON document of at most 1 MiB.
func TestBucketAggregateWireLimitAndFilterBounds(t *testing.T) {
	if BucketAggregateMaxLimit != 1000 {
		t.Fatalf("BucketAggregateMaxLimit is %d, and the server takes at most 1000", BucketAggregateMaxLimit)
	}
	huge, err := bson.Marshal(bson.D{{Key: "City", Value: strings.Repeat("x", 1<<20)}})
	if err != nil {
		t.Fatal(err)
	}
	noField := bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents"}, 0, nil)
	noField.FieldID = 0
	refused := []struct {
		name string
		read RingRead
		want string
	}{
		{"limit 1001 on a by form", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSumBy, Field: "Cents", By: "sku"}, 1001, nil), "must be 0 (the default 100) to 1000"},
		{"limit 1001 on a count by", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketCountBy, By: "sku"}, 1001, nil), "must be 0 (the default 100) to 1000"},
		{"a limit on a plain sum", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents"}, 1, nil), "takes no limit"},
		{"a cursor on a plain sum", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents"}, 0, []byte{1}), "takes no cursor"},
		{"a by on a plain sum", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents", By: "sku"}, 0, nil), "a sum has no by"},
		{"a sum by without its field", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSumBy, By: "sku"}, 0, nil), "names the element field to sum"},
		{"a count by without its by", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketCountBy}, 0, nil), "names the element field to group by"},
		{"a count by with a field", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketCountBy, Field: "Cents", By: "sku"}, 0, nil), "a count by has no field"},
		{"a filter that is not BSON", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents", Filter: []byte{1, 2, 3}}, 0, nil), "not a valid BSON document"},
		{"an empty filter that is not nil", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents", Filter: []byte{}}, 0, nil), "not a valid BSON document"},
		{"a filter above 1 MiB", bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketSum, Field: "Cents", Filter: huge}, 0, nil), "not a valid BSON document"},
		{"kind 7", bucketAggregateRead(RingAggregateRead{Kind: 7, Field: "Cents"}, 0, nil), "6 (bucket count by)"},
		{"field id 0", noField, "field id 0 is never allocated"},
	}
	for _, row := range refused {
		_, err := encodeKeyedRead(row.read)
		if err == nil || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: EncodeRingKeyed answered %v, want a refusal containing %q", row.name, err, row.want)
		}
	}
	for _, limit := range []uint16{0, 1, 1000} {
		if _, err := encodeKeyedRead(bucketAggregateRead(RingAggregateRead{Kind: AggregateReadBucketCountBy, By: "sku"}, limit, nil)); err != nil {
			t.Errorf("limit %d on a bucket count by was refused: %v", limit, err)
		}
	}
	// A document kind keeps its own, larger page.
	document := bucketAggregateRead(RingAggregateRead{Kind: AggregateReadCountBy, By: "sku"}, AggregateMaxLimit, nil)
	document.EncID = []byte{0x50, 'a', 'd', 'a', 0, 0}
	if _, err := encodeKeyedRead(document); err != nil {
		t.Errorf("limit %d on a document count by was refused: %v", AggregateMaxLimit, err)
	}
}

// Kinds 0 to 3 are written as before: a document id, no marker and no filter trailer.
func TestExistingAggregateBytesUnchanged(t *testing.T) {
	read := bucketAggregateRead(RingAggregateRead{Kind: AggregateReadSum, Field: "Cents"}, 0, nil)
	read.EncID = []byte{0x50, 'a', 'd', 'a', 0, 0}
	raw, err := encodeKeyedRead(read)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(raw); got != documentSumHex {
		t.Fatalf("a document sum's bytes moved\n got %s\nwant %s", got, documentSumHex)
	}
	decoded, err := DecodeRingKeyed(raw)
	if err != nil || decoded.Read == nil || !reflect.DeepEqual(*decoded.Read, read) {
		t.Fatalf("decoded %+v, %v; want %+v", decoded.Read, err, read)
	}
}

// A bucket aggregate's reply counts the elements it scanned and never sends skipped, which only
// a nearest has.
func TestBucketAggregateReplyCarriesScannedWithoutSkipped(t *testing.T) {
	raw := fromHex(t, bucketReplyHex)
	reply, err := DecodeRingReply(raw)
	if err != nil {
		t.Fatalf("DecodeRingReply refused the server's bucket aggregate reply: %v", err)
	}
	if reply.Scanned == nil || *reply.Scanned != 9 || reply.Skipped != nil {
		t.Fatalf("scanned %v, skipped %v; want scanned 9 and no skipped", reply.Scanned, reply.Skipped)
	}
	if !reply.More || !bytes.Equal(reply.Cursor, []byte{1, 2, 3}) || len(reply.Aggregate) == 0 {
		t.Errorf("more %v, cursor %x, aggregate %x", reply.More, reply.Cursor, reply.Aggregate)
	}
	again, err := EncodeRingReply(reply)
	if err != nil || !bytes.Equal(again, raw) {
		t.Fatalf("EncodeRingReply wrote %x, %v; want the bytes it read", again, err)
	}

	zero, negative := int32(0), int32(-1)
	withSkipped := reply
	withSkipped.Skipped = &zero
	if _, err := EncodeRingReply(withSkipped); err == nil || !strings.Contains(err.Error(), "never skipped") {
		t.Errorf("an aggregate reply with skipped answered %v, want it refused", err)
	}
	below := reply
	below.Scanned = &negative
	if _, err := EncodeRingReply(below); err == nil {
		t.Error("an aggregate reply with a negative scanned was accepted")
	}
	// A sorted list page sends scanned alone and never skipped, even with elements.
	if _, err := EncodeRingReply(RingReply{Elements: [][]byte{{5, 0, 0, 0, 0}}, Scanned: &zero}); err != nil {
		t.Errorf("a sorted page with elements and scanned but no skipped was refused: %v", err)
	}
}
