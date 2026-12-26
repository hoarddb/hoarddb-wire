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

// The request hex is what the server's own codec writes for a bucket-wide nearest (the rows
// "ring bucket: nearest ..." of the shared vectors): field 4 of bucket 0x1f4a2c9b7de30017, cosine,
// k 2, the query (1, 0, 0), without and with the filter {Lang: "en"}.
const (
	bucketNearestHex         = "00000000000000040000000000000009000013888a1f4a2c9b7de300170000000000000001000000000000000100000000000000000000000000000000000004010200000c0000803f000000000000000000000000"
	bucketNearestFilteredHex = "00000000000000040000000000000009000013888a1f4a2c9b7de300170000000000000001000000000000000100000000000000000000000000000000000004010200000c0000803f00000000000000000000001212000000024c616e670003000000656e0000"
)

var unitX = []byte{0, 0, 0x80, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0}

// bucketNearestRead is a bucket-wide nearest of vector field 4: no document id and no element name.
func bucketNearestRead(nearest RingNearest) RingRead {
	return RingRead{Class: RingClassNearest, BucketID: 0x1f4a2c9b7de30017, DeclVersion: 1, SchemaVersionSeen: 1, FieldID: 4, Nearest: &nearest}
}

func encodeNearestRead(read RingRead) ([]byte, error) {
	return EncodeRingKeyed(RingKeyedRequest{Prologue: RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}, Read: &read})
}

func englishFilter(t *testing.T) []byte {
	t.Helper()
	filter, err := bson.Marshal(bson.D{{Key: "Lang", Value: "en"}})
	if err != nil {
		t.Fatal(err)
	}
	return filter
}

// A bucket-wide nearest writes 0x00 where a store nearest writes its document id, a name length
// of 0, and a 4-byte filter length and the filter after the vector, byte for byte as the server
// writes it.
func TestBucketNearestWireRoundTripsWithMarkerAndFilter(t *testing.T) {
	rows := []struct {
		name string
		read RingRead
		want string
	}{
		{"every document", bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Vector: unitX}), bucketNearestHex},
		{"the documents a filter keeps", bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Vector: unitX, Filter: englishFilter(t)}), bucketNearestFilteredHex},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			raw, err := encodeNearestRead(row.read)
			if err != nil {
				t.Fatalf("EncodeRingKeyed refused a bucket-wide nearest: %v", err)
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
				t.Errorf("decoded %+v (nearest %+v)\n   want %+v (nearest %+v)", *decoded.Read, *decoded.Read.Nearest, row.read, *row.read.Nearest)
			}
		})
	}
}

// The two forms do not mix: a name belongs to the store form, the filter to the bucket form, and
// no other class but a bucket aggregate starts with the marker.
func TestBucketNearestWireRefusesMixedForms(t *testing.T) {
	ada := []byte{0x50, 'a', 'd', 'a', 0, 0}
	named := bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Field: "Vector", Vector: unitX})
	filtered := bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Field: "Vector", Vector: unitX, Filter: englishFilter(t)})
	filtered.EncID = ada
	unnamed := bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Vector: unitX})
	unnamed.EncID = ada
	emptyFilter := bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Vector: unitX, Filter: []byte{}})
	badFilter := bucketNearestRead(RingNearest{Metric: RingMetricCosine, K: 2, Vector: unitX, Filter: []byte{1, 2, 3}})
	encodes := []struct {
		name string
		read RingRead
		want string
	}{
		{"a name behind the marker", named, "names no element field"},
		{"a filter with a document id", filtered, "takes no filter"},
		{"no name with a document id", unnamed, "1 to 255 bytes"},
		{"a filter that is empty but not nil", emptyFilter, "not a valid BSON document"},
		{"a filter that is not a document", badFilter, "not a valid BSON document"},
	}
	for _, row := range encodes {
		if _, err := encodeNearestRead(row.read); err == nil || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: EncodeRingKeyed answered %v, want a refusal containing %q", row.name, err, row.want)
		}
	}

	whole := fromHex(t, bucketNearestFilteredHex)
	plain := fromHex(t, bucketNearestHex)
	nameAt := RingPrologueLen + 1 + HeaderLen + 1 + 2 + 2
	withName := append(append(bytes.Clone(plain[:nameAt]), 1, 'v'), plain[nameAt+1:]...)
	lyingFilter := bytes.Clone(plain)
	lyingFilter[len(lyingFilter)-1] = 9
	decodes := []struct {
		name string
		raw  []byte
		want string
	}{
		{"no filter length after the vector", plain[:len(plain)-4], "4-byte filter length"},
		{"a filter length past the frame", lyingFilter, "claims 9 bytes and 0 remain"},
		{"a byte after the filter", append(bytes.Clone(whole), 0), "after its last field"},
		{"a name behind the marker", withName, "names no element field"},
	}
	for _, row := range decodes {
		if _, err := DecodeRingKeyed(row.raw); err == nil || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: DecodeRingKeyed answered %v, want a refusal containing %q", row.name, err, row.want)
		}
	}

	// A get with the marker is still refused, and the refusal names both bucket forms.
	get := bytes.Clone(plain[:RingPrologueLen+1+HeaderLen+1])
	get[RingPrologueLen] = RingClassGet
	if _, err := DecodeRingKeyed(get); err == nil || !strings.Contains(err.Error(), "a bucket-wide nearest") {
		t.Errorf("a get with the marker: %v, want a refusal naming the bucket-wide nearest", err)
	}
}

// The bounds of a query hold in the bucket form as in the store form.
func TestBucketNearestWireKeepsTheQueryBounds(t *testing.T) {
	rows := []struct {
		name    string
		nearest RingNearest
		want    string
	}{
		{"k 0", RingNearest{Metric: RingMetricCosine, K: 0, Vector: unitX}, "k 0"},
		{"k 101", RingNearest{Metric: RingMetricCosine, K: 101, Vector: unitX}, "k 101"},
		{"metric 4", RingNearest{Metric: 4, K: 1, Vector: unitX}, "metric 0x04"},
		{"a vector of 6 bytes", RingNearest{Metric: RingMetricDot, K: 1, Vector: unitX[:6]}, "6 bytes"},
		{"a NaN", RingNearest{Metric: RingMetricDot, K: 1, Vector: []byte{0, 0, 0xc0, 0x7f}}, "NaN or infinite"},
	}
	for _, row := range rows {
		if _, err := encodeNearestRead(bucketNearestRead(row.nearest)); err == nil || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: EncodeRingKeyed answered %v, want a refusal containing %q", row.name, err, row.want)
		}
	}
}
