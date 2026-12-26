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

// The kinds of an aggregate read (RingAggregateRead.Kind).
const (
	// AggregateReadDescribe lists every aggregate of the store field and its value.
	AggregateReadDescribe uint8 = 0
	// AggregateReadSum reads a plain sum; AggregateReadSumBy a sum per by value;
	// AggregateReadCountBy a count per by value.
	AggregateReadSum     uint8 = 1
	AggregateReadSumBy   uint8 = 2
	AggregateReadCountBy uint8 = 3
	// AggregateReadBucketSum sums a field across every document of a bucket;
	// AggregateReadBucketSumBy groups that sum by a by value, and AggregateReadBucketCountBy
	// counts elements per by value across the bucket. They name no document: the request
	// carries the 0x00 marker where the document id goes.
	AggregateReadBucketSum     uint8 = 4
	AggregateReadBucketSumBy   uint8 = 5
	AggregateReadBucketCountBy uint8 = 6
)

// AggregateMaxLimit is the most by values one aggregate read of a document returns.
const AggregateMaxLimit = 10000

// BucketAggregateMaxLimit is the most by values one page of a bucket-wide aggregate read returns.
// It is below AggregateMaxLimit because every owner of the bucket keeps a page in memory.
const BucketAggregateMaxLimit = 1000

// MaxAggregateFilterBytes bounds the filter of a bucket-wide aggregate read.
const MaxAggregateFilterBytes = 1 << 20

// bucketAggregateMarker stands where a document read writes its id. No key component starts
// with 0x00, so the decoder tells the two forms apart by this byte alone.
const bucketAggregateMarker = 0x00

// RingAggregateRead is the form of a RingClassAggregate: the kind and the element paths that
// name one declared aggregate. Field is the summed path (sum and sum by), By the grouping path
// (sum by and count by); both are empty for describe. Filter is one BSON document of equality
// matches that narrows the documents a bucket kind (4 to 6) reads, or nil; a document kind takes
// none.
type RingAggregateRead struct {
	Kind      uint8
	Field, By string
	Filter    []byte
}

// IsBucketAggregateKind reports whether kind is one of the bucket-wide aggregate kinds 4 to 6.
func IsBucketAggregateKind(kind uint8) bool {
	return kind >= AggregateReadBucketSum && kind <= AggregateReadBucketCountBy
}
