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
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

// vectorAdminRequests are a create_bucket and an alter_bucket that declare one field of the type.
func vectorAdminRequests(word string) []RingAdminRequest {
	field := []RingAdminField{{Name: "Embedding", Type: word}}
	return []RingAdminRequest{
		{Cmd: AdminCreateBucket, Database: "app", Name: "Article", Fields: field},
		{Cmd: AdminAlterBucket, Database: "app", Bucket: "Article", Add: field, Drop: []string{}},
	}
}

// isInvalidArgument reports that err is this module's INVALID_ARGUMENT refusal.
func isInvalidArgument(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Code == CodeInvalidArgument
}

// A create_bucket and an alter_bucket take vector and vector(n) for n of 1 to 4096 and refuse
// every other spelling with the sentence the server gives, on encode and on decode, so a
// driver refuses exactly the words the server would.
func TestAdminTypeWordVector(t *testing.T) {
	for _, word := range []string{"vector", "vector(1)", "vector(8)", "vector(1536)", "vector(4096)"} {
		for _, request := range vectorAdminRequests(word) {
			raw, err := EncodeRingAdmin(request)
			if err != nil {
				t.Fatalf("EncodeRingAdmin refused a %s with a field of type %q: %v", request.Cmd, word, err)
			}
			decoded, err := DecodeRingAdmin(raw)
			if err != nil || !reflect.DeepEqual(decoded, request) {
				t.Fatalf("DecodeRingAdmin read %+v, %v; want %+v", decoded, err, request)
			}
		}
	}

	const rangeSentence = "which is not a type: a vector declares 1 to 4096 dimensions, written 'Embedding vector(1536)', or none, written 'Embedding vector'"
	refused := []struct{ word, want string }{
		{"vector(0)", rangeSentence},
		{"vector(4097)", rangeSentence},
		{"vector(abc)", rangeSentence},
		{"vector()", rangeSentence},
		{"vector(08)", rangeSentence},
		{"vector(+8)", rangeSentence},
		{"vector(-8)", rangeSentence},
		{"vector(8", rangeSentence},
		{"vector8", rangeSentence},
		{"vectors", rangeSentence},
		{"vector(8)x", rangeSentence},
		{"vector(99999999999999999999)", rangeSentence},
		{"Vector", `spelled wrongly. Send "vector" exactly`},
		{"VECTOR(8)", `spelled wrongly. Send "vector(8)" exactly`},
		{"vector( 8 )", `spelled wrongly. Send "vector(8)" exactly`},
		{"vector (8)", `spelled wrongly. Send "vector(8)" exactly`},
		{" vector", `spelled wrongly. Send "vector" exactly`},
	}
	for _, row := range refused {
		for _, request := range vectorAdminRequests(row.word) {
			_, err := EncodeRingAdmin(request)
			if err == nil {
				t.Fatalf("EncodeRingAdmin took a %s with a field of type %q; want a refusal", request.Cmd, row.word)
			}
			prefix := request.Cmd + `: field 0 (Embedding) has type "` + row.word + `", `
			if !isInvalidArgument(err) || !strings.HasPrefix(err.Error(), prefix) || !strings.HasSuffix(err.Error(), row.want) {
				t.Fatalf("EncodeRingAdmin refused type %q with\n     %v\nwant INVALID_ARGUMENT %s%s", row.word, err, prefix, row.want)
			}
		}
	}

	// The decoder refuses the same words: a request another client wrote is held to the same rule.
	good, err := EncodeRingAdmin(vectorAdminRequests("vector(8)")[0])
	if err != nil {
		t.Fatalf("EncodeRingAdmin: %v", err)
	}
	// "vector(8)" and "vector(0)" are the same length, so the swap keeps every length prefix.
	bad := []byte(strings.Replace(string(good), "vector(8)", "vector(0)", 1))
	if _, err := DecodeRingAdmin(bad); err == nil || !strings.HasSuffix(err.Error(), rangeSentence) {
		t.Fatalf("DecodeRingAdmin read a field of type vector(0): %v; want the range sentence", err)
	}

	// The list sentence of a word that is no type names vector with the other scalar words.
	_, err = EncodeRingAdmin(vectorAdminRequests("embedding")[0])
	if err == nil || !strings.Contains(err.Error(), "binary, vector, uuid") {
		t.Fatalf("the refusal of an unknown word is %v; want it to list vector after binary", err)
	}
}

// baseWord gives every lookup by type word the base of both vector forms, and leaves every
// other word alone.
func TestBaseWord(t *testing.T) {
	for _, word := range append(append([]string(nil), adminScalarWords...), adminStoreWords...) {
		base, dims, ok := baseWord(word)
		if base != word || dims != 0 || !ok {
			t.Fatalf("baseWord(%q) = %q, %d, %v; want the word, 0, true", word, base, dims, ok)
		}
	}
	rows := []struct {
		word string
		base string
		dims int
		ok   bool
	}{
		{"vector", "vector", 0, true},
		{"vector(1)", "vector", 1, true},
		{"vector(1536)", "vector", 1536, true},
		{"vector(4096)", "vector", 4096, true},
		{"vector(4097)", "vector", 0, false},
		{"vector(0)", "vector", 0, false},
		{"vector(08)", "vector", 0, false},
		{"vector(+8)", "vector", 0, false},
		{"vector()", "vector", 0, false},
		{"vector(abc)", "vector", 0, false},
		{"Vector", "vector", 0, false},
		{"VECTOR(8)", "vector", 0, false},
		{"vector( 8 )", "vector", 0, false},
		{"vector (8)", "vector", 0, false},
		{"vectors", "vector", 0, false},
		{"vect", "vect", 0, true},
		{"binary(8)", "binary(8)", 0, true},
		{"", "", 0, true},
	}
	for _, row := range rows {
		base, dims, ok := baseWord(row.word)
		if base != row.base || dims != row.dims || ok != row.ok {
			t.Fatalf("baseWord(%q) = %q, %d, %v; want %q, %d, %v", row.word, base, dims, ok, row.base, row.dims, row.ok)
		}
	}
	if MaxVectorDimensions != 4096 || MaxVectorDimensions*4 != MaxNearestVector {
		t.Fatalf("MaxVectorDimensions is %d; want 4096, a quarter of MaxNearestVector (%d): a stored vector must fit a nearest query", MaxVectorDimensions, MaxNearestVector)
	}
}

// floatsLE is the stored form of a vector: little-endian float32 values.
func floatsLE(values ...float32) []byte {
	raw := make([]byte, 0, 4*len(values))
	for _, value := range values {
		raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(value))
	}
	return raw
}

// CheckVectorValue accepts what the server's write door accepts in a vector field and names
// the fix for everything else.
func TestCheckVectorValue(t *testing.T) {
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	accepted := []struct {
		word    string
		subtype byte
		raw     []byte
	}{
		{"vector", 0, floatsLE(1, 0)},
		{"vector", 0, floatsLE(1)},
		{"vector(2)", 0, floatsLE(1, 0)},
		{"vector(2)", 0, floatsLE(0, 0)},
		{"vector(4096)", 0, make([]byte, 16384)},
		{"vector", 0, make([]byte, 16384)},
	}
	for _, row := range accepted {
		if err := CheckVectorValue("Embedding", row.word, row.subtype, row.raw); err != nil {
			t.Fatalf("CheckVectorValue refused %d bytes of subtype %#02x in a %s field: %v", len(row.raw), row.subtype, row.word, err)
		}
	}
	refused := []struct {
		word    string
		subtype byte
		raw     []byte
		want    string
	}{
		{"vector", 4, floatsLE(1, 0), "is binary data of subtype 0x04"},
		{"vector", 0x80, floatsLE(1, 0), "is binary data of subtype 0x80"},
		{"vector", 0, nil, "is 0 bytes"},
		{"vector", 0, make([]byte, 6), "is 6 bytes, which is not a whole number of float32 values"},
		{"vector", 0, make([]byte, 16388), "is 16388 bytes, which is 4097 dimensions"},
		{"vector(4)", 0, floatsLE(1, 0), "is 8 bytes, which is 2 dimensions"},
		{"vector(2)", 0, floatsLE(1, nan), "holds a NaN or infinite value at element 1"},
		{"vector", 0, floatsLE(inf, 1), "holds a NaN or infinite value at element 0"},
		{"vector", 0, floatsLE(1, -inf), "holds a NaN or infinite value at element 1"},
		{"binary", 0, floatsLE(1, 0), "is not a vector type"},
		{"vector(0)", 0, floatsLE(1, 0), "is not a vector type"},
	}
	for _, row := range refused {
		err := CheckVectorValue("Embedding", row.word, row.subtype, row.raw)
		if err == nil || !isInvalidArgument(err) || !strings.Contains(err.Error(), row.want) || !strings.Contains(err.Error(), `"Embedding"`) {
			t.Fatalf("CheckVectorValue of %d bytes of subtype %#02x in a %s field: %v; want INVALID_ARGUMENT naming Embedding and %q", len(row.raw), row.subtype, row.word, err, row.want)
		}
	}
	// A wrong dimension names the bytes the field takes, so the fix is in the sentence.
	err := CheckVectorValue("Embedding", "vector(4)", 0, floatsLE(1, 0))
	if err == nil || !strings.Contains(err.Error(), "Send 4 little-endian float32 values (16 bytes)") {
		t.Fatalf("the wrong-dimension refusal is %v; want it to name 4 values and 16 bytes", err)
	}
}
