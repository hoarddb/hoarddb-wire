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
	"fmt"
	"math"
	"strings"
	"unicode"
)

// MaxVectorDimensions is the most float32 values a vector field declares or holds: a stored
// vector must fit a nearest query, which is MaxNearestVector bytes at most.
const MaxVectorDimensions = MaxNearestVector / 4

// vectorWord is the scalar type word of a float32 vector. A field declares it bare, or with
// its dimension as vector(n).
const vectorWord = "vector"

// foldTypeWord is word in lower case with its white space removed: the form in which a word
// that is only spelled wrongly equals the canonical one.
func foldTypeWord(word string) string {
	return strings.Map(func(letter rune) rune {
		if unicode.IsSpace(letter) {
			return -1
		}
		return unicode.ToLower(letter)
	}, word)
}

// vectorDimensions reads n from the exact form vector(n): decimal digits with no sign and no
// leading zero, from 1 to MaxVectorDimensions.
func vectorDimensions(word string) (int, bool) {
	digits, opened := strings.CutPrefix(word, vectorWord+"(")
	digits, closed := strings.CutSuffix(digits, ")")
	// Four digits hold MaxVectorDimensions, so a longer run is out of range before it is summed.
	if !opened || !closed || digits == "" || digits[0] == '0' || len(digits) > 4 {
		return 0, false
	}
	count := 0
	for _, digit := range []byte(digits) {
		if digit < '0' || digit > '9' {
			return 0, false
		}
		count = count*10 + int(digit-'0')
	}
	if count > MaxVectorDimensions {
		return 0, false
	}
	return count, true
}

// baseWord splits a type word into its base and its dimension, so a lookup by type word sees
// "vector" for both forms of it: vector is ("vector", 0, true) and vector(n) is
// ("vector", n, true). A word that reads as vector once folded and is neither form is
// ("vector", 0, false). Every other word comes back unchanged with ok true. The server's
// codec holds the same rule, and TestAdminTypeWordVector holds the two to the same rows.
func baseWord(word string) (base string, dims int, ok bool) {
	if word == vectorWord {
		return vectorWord, 0, true
	}
	if !strings.HasPrefix(foldTypeWord(word), vectorWord) {
		return word, 0, true
	}
	dims, ok = vectorDimensions(word)
	return vectorWord, dims, ok
}

// IsVectorWord reports that word declares a vector field, with or without a dimension: the
// type a bucket-wide nearest searches.
func IsVectorWord(word string) bool { return isVectorWord(word) }

// isVectorWord reports that word declares a vector field, with or without a dimension.
func isVectorWord(word string) bool {
	base, _, ok := baseWord(word)
	return base == vectorWord && ok
}

// vectorWordRefusal is the refusal of a type word that means vector and is not one of its two
// forms: the canonical spelling when only case or spacing is wrong, the range otherwise.
func vectorWordRefusal(cmd string, index int, field RingAdminField) error {
	if canonical := foldTypeWord(field.Type); isVectorWord(canonical) {
		return Refusal("%s: field %d (%s) has type %q, spelled wrongly. Send %q exactly", cmd, index, field.Name, field.Type, canonical)
	}
	return Refusal("%s: field %d (%s) has type %q, which is not a type: a vector declares 1 to %d dimensions, written '%s vector(1536)', or none, written '%s vector'",
		cmd, index, field.Name, field.Type, MaxVectorDimensions, field.Name, field.Name)
}

// CheckVectorValue reports whether a BSON binary of the given subtype and bytes is a value the
// server's write door takes in a field declared word, which is vector or vector(n): subtype
// 0x00, a whole number of little-endian float32 values from 1 to MaxVectorDimensions, exactly n
// when the word declares it, and every value finite. A null is accepted by the server and is not
// this function's to check. field names the field in the refusal, which says what to send.
func CheckVectorValue(field, word string, subtype byte, raw []byte) error {
	base, dims, ok := baseWord(word)
	if base != vectorWord || !ok {
		return Refusal("field %q is declared %q, which is not a vector type. A vector field is declared vector or vector(n), n from 1 to %d", field, word, MaxVectorDimensions)
	}
	send := fmt.Sprintf("Send 1 to %d little-endian float32 values (4 to %d bytes) in a BSON binary of subtype 0x00", MaxVectorDimensions, MaxNearestVector)
	if dims > 0 {
		send = fmt.Sprintf("Send %d little-endian float32 values (%d bytes) in a BSON binary of subtype 0x00", dims, 4*dims)
	}
	switch {
	case subtype != 0:
		return Refusal("field %q is declared %s, but its value is binary data of subtype %#02x. %s", field, word, subtype, send)
	case len(raw) == 0:
		return Refusal("field %q is declared %s, but its value is 0 bytes, which is no vector. %s", field, word, send)
	case len(raw)%4 != 0:
		return Refusal("field %q is declared %s, but its value is %d bytes, which is not a whole number of float32 values. %s", field, word, len(raw), send)
	case len(raw) > MaxNearestVector || dims > 0 && len(raw) != 4*dims:
		return Refusal("field %q is declared %s, but its value is %d bytes, which is %d dimensions. %s", field, word, len(raw), len(raw)/4, send)
	}
	for offset := 0; offset < len(raw); offset += 4 {
		value := math.Float32frombits(binary.LittleEndian.Uint32(raw[offset:]))
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return Refusal("field %q is declared %s, but its value holds a NaN or infinite value at element %d. Send finite values only", field, word, offset/4)
		}
	}
	return nil
}
