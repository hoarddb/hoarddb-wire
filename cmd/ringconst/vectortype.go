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

package main

// vector-type.json is the vector field type as data: every spelling of the type word a
// create_bucket or alter_bucket takes or refuses, and every value a field of the type takes or
// refuses, each with the verdict of clients/wire. A driver in Python or Node.js cannot import
// the Go module, so it holds its own check to these rows; the Go live test sends the value rows
// to a server and holds the server's verdict to them too.
//
// Regenerate the committed file with:
//
//	HOARDDB_VECTOR_TYPE_UPDATE=1 go test ./cmd/ringconst -run VectorType

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

const (
	// vectorTypeFileName is the file beside v1.json that holds the rows.
	vectorTypeFileName = "vector-type.json"
	// vectorTypeFormat is the file's format, so a driver refuses a file it does not know.
	vectorTypeFormat = "hoarddb-vector-type/1"
	// vectorTypeUpdateVar is the switch that regenerates the committed file.
	vectorTypeUpdateVar = "HOARDDB_VECTOR_TYPE_UPDATE"
	// vectorTypeField is the field every row's message names.
	vectorTypeField = "Embedding"
)

// The refusal kinds of a type word, and the reasons a value is refused. A driver's own
// sentence differs from the wire's; the kind is what the two must agree on.
const (
	vectorRefusalSpelling = "spelling"
	vectorRefusalRange    = "range"

	vectorReasonSubtype   = "subtype"
	vectorReasonEmpty     = "empty"
	vectorReasonLength    = "length"
	vectorReasonDimension = "dimension"
	vectorReasonNonFinite = "non_finite"
)

// vectorTypeFile is vector-type.json.
type vectorTypeFile struct {
	Format        string            `json:"format"`
	License       string            `json:"license"`
	Source        string            `json:"source"`
	Notes         []string          `json:"notes"`
	Word          string            `json:"word"`
	MinDimensions int               `json:"min_dimensions"`
	MaxDimensions int               `json:"max_dimensions"`
	Words         []vectorWordRow   `json:"words"`
	Values        []vectorValueCase `json:"values"`
}

// vectorWordRow is one spelling of the type word and what the wire does with it.
type vectorWordRow struct {
	Word     string `json:"word"`
	Accepted bool   `json:"accepted"`
	// Dimensions is n of an accepted vector(n), and 0 for the bare word.
	Dimensions int `json:"dimensions,omitempty"`
	// Refusal is spelling (only case or spacing is wrong; Canonical is the word to send) or range.
	Refusal   string `json:"refusal,omitempty"`
	Canonical string `json:"canonical,omitempty"`
	// Message is the wire's refusal of a create_bucket whose field 0, Embedding, has the word.
	Message string `json:"message,omitempty"`
}

// vectorValueCase is one binary value written to a field declared Declared.
type vectorValueCase struct {
	Name     string `json:"name"`
	Declared string `json:"declared"`
	Subtype  int    `json:"subtype"`
	ValueHex string `json:"value_hex"`
	Accepted bool   `json:"accepted"`
	Reason   string `json:"reason,omitempty"`
	// Message is the wire's refusal, for a field named Embedding.
	Message string `json:"message,omitempty"`
}

// vectorWordSpellings are the spellings the file carries: both forms, the two ends of the
// range, and every way of getting the word wrong that the server's own table names.
var vectorWordSpellings = []string{
	"vector", "vector(1)", "vector(4)", "vector(8)", "vector(768)", "vector(1536)", "vector(4096)",
	"vector(0)", "vector(4097)", "vector(5000)", "vector(abc)", "vector()", "vector(08)", "vector(+8)", "vector(-8)",
	"vector(8", "vector8", "vectors", "vector(8)x", "vector(1.5)", "vector(99999999999999999999)",
	"Vector", "VECTOR", "VECTOR(8)", "Vector(1536)", "vector( 8 )", "vector (8)", " vector", "vector ",
}

// vectorBytes is the stored form of a vector: little-endian float32 values.
func vectorBytes(values ...float32) []byte {
	raw := make([]byte, 0, 4*len(values))
	for _, value := range values {
		raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(value))
	}
	return raw
}

// vectorValueSeed is a value row before the wire has judged it: reason is what the author
// expects, and the generator refuses to write a row the wire judges otherwise.
type vectorValueSeed struct {
	name, declared string
	subtype        byte
	raw            []byte
	reason         string
}

// vectorValueSeeds are the value rows.
func vectorValueSeeds() []vectorValueSeed {
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	return []vectorValueSeed{
		{"two values in a bare vector field", "vector", 0, vectorBytes(1, 0), ""},
		{"one value in a bare vector field", "vector", 0, vectorBytes(0.5), ""},
		{"three values in a bare vector field", "vector", 0, vectorBytes(1, 2, 3), ""},
		{"the declared four values", "vector(4)", 0, vectorBytes(0.25, -0.5, 0.75, 1), ""},
		{"an all-zero vector", "vector(2)", 0, vectorBytes(0, 0), ""},
		{"the largest and smallest finite values", "vector(2)", 0, vectorBytes(math.MaxFloat32, -math.MaxFloat32), ""},
		{"4096 values, the most a vector holds", "vector", 0, make([]byte, 4*ringwire.MaxVectorDimensions), ""},
		{"a UUID subtype", "vector", 4, vectorBytes(1, 0), vectorReasonSubtype},
		{"a user-defined subtype", "vector(2)", 0x80, vectorBytes(1, 0), vectorReasonSubtype},
		{"no bytes", "vector", 0, nil, vectorReasonEmpty},
		{"six bytes, not a whole number of values", "vector", 0, make([]byte, 6), vectorReasonLength},
		{"three bytes in a declared field", "vector(1)", 0, make([]byte, 3), vectorReasonLength},
		{"4097 values, one past the most", "vector", 0, make([]byte, 4*ringwire.MaxVectorDimensions+4), vectorReasonDimension},
		{"two values where four are declared", "vector(4)", 0, vectorBytes(1, 0), vectorReasonDimension},
		{"four values where two are declared", "vector(2)", 0, vectorBytes(1, 0, 0, 0), vectorReasonDimension},
		{"a NaN", "vector(2)", 0, vectorBytes(1, nan), vectorReasonNonFinite},
		{"a positive infinity", "vector", 0, vectorBytes(inf, 1), vectorReasonNonFinite},
		{"a negative infinity", "vector", 0, vectorBytes(1, 2, -inf), vectorReasonNonFinite},
	}
}

// vectorWordRowOf asks the wire codec about one spelling by encoding a create_bucket with it.
func vectorWordRowOf(word string) (vectorWordRow, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateBucket, Database: "app", Name: "Article",
		Fields: []ringwire.RingAdminField{{Name: vectorTypeField, Type: word}}}
	raw, err := ringwire.EncodeRingAdmin(request)
	if err == nil {
		decoded, err := ringwire.DecodeRingAdmin(raw)
		if err != nil {
			return vectorWordRow{}, fmt.Errorf("the wire encodes a field of type %q and refuses to decode it: %w", word, err)
		}
		row := vectorWordRow{Word: decoded.Fields[0].Type, Accepted: true}
		if _, err := fmt.Sscanf(word, "vector(%d)", &row.Dimensions); err != nil && word != "vector" {
			return vectorWordRow{}, fmt.Errorf("the wire takes %q, which is neither form of the word; remove it from vectorWordSpellings", word)
		}
		return row, nil
	}
	var refusal *ringwire.Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument {
		return vectorWordRow{}, fmt.Errorf("the wire answers a field of type %q with %w, which is not its INVALID_ARGUMENT refusal", word, err)
	}
	row := vectorWordRow{Word: word, Refusal: vectorRefusalRange, Message: refusal.Message}
	const sendMark = `spelled wrongly. Send "`
	if at := strings.Index(refusal.Message, sendMark); at >= 0 {
		row.Refusal = vectorRefusalSpelling
		row.Canonical, _, _ = strings.Cut(refusal.Message[at+len(sendMark):], `"`)
	} else if !strings.Contains(refusal.Message, "a vector declares 1 to") {
		return vectorWordRow{}, fmt.Errorf("the wire refuses %q with %q, which is neither the spelling nor the range sentence", word, refusal.Message)
	}
	return row, nil
}

// vectorValueCaseOf asks the wire about one value and holds its verdict to the seed's.
func vectorValueCaseOf(seed vectorValueSeed) (vectorValueCase, error) {
	row := vectorValueCase{Name: seed.name, Declared: seed.declared, Subtype: int(seed.subtype), ValueHex: hex.EncodeToString(seed.raw), Reason: seed.reason}
	err := ringwire.CheckVectorValue(vectorTypeField, seed.declared, seed.subtype, seed.raw)
	if (err == nil) != (seed.reason == "") {
		return vectorValueCase{}, fmt.Errorf("value row %q expects reason %q and the wire answers %v; fix the row or CheckVectorValue", seed.name, seed.reason, err)
	}
	if err == nil {
		row.Accepted = true
		return row, nil
	}
	row.Message = err.Error()
	return row, nil
}

// currentVectorType builds the file's content from the wire module.
func currentVectorType() (vectorTypeFile, error) {
	file := vectorTypeFile{
		Format:  vectorTypeFormat,
		License: "Apache-2.0",
		Source:  "github.com/hoarddb/hoarddb-wire",
		Notes: []string{
			"The vector field type: a field is declared vector, or vector(n) with n from min_dimensions to max_dimensions in decimal with no sign and no leading zero.",
			"words: a spelling of the type word in a create_bucket or alter_bucket field. refusal is spelling (case or spacing only; canonical is the word to send) or range. message is the wire's sentence for a create_bucket whose field 0 is named Embedding; a driver's own sentence may differ, its verdict, refusal and canonical may not.",
			"values: a BSON binary of the given subtype whose bytes are value_hex, written to a field declared with the word in declared. A value is little-endian float32. reason is subtype, empty, length (not a whole number of values), dimension (not the declared count, or more than max_dimensions) or non_finite. A null is accepted in every declared field and has no row.",
			"The server holds the same rules at its write door and answers FIELD_TYPE; the Go driver's live test sends every value row to a server and holds its answer to accepted.",
		},
		Word:          "vector",
		MinDimensions: 1,
		MaxDimensions: ringwire.MaxVectorDimensions,
	}
	for _, word := range vectorWordSpellings {
		row, err := vectorWordRowOf(word)
		if err != nil {
			return vectorTypeFile{}, err
		}
		file.Words = append(file.Words, row)
	}
	for _, seed := range vectorValueSeeds() {
		row, err := vectorValueCaseOf(seed)
		if err != nil {
			return vectorTypeFile{}, err
		}
		file.Values = append(file.Values, row)
	}
	return file, nil
}

// encodeVectorType is the file's bytes: indented JSON and a final newline.
func encodeVectorType() ([]byte, error) {
	file, err := currentVectorType()
	if err != nil {
		return nil, err
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(file); err != nil {
		return nil, fmt.Errorf("encoding the vector type rows: %w", err)
	}
	return encoded.Bytes(), nil
}

// writeVectorType writes vector-type.json into outDir and returns its path.
func writeVectorType(outDir string) (string, error) {
	encoded, err := encodeVectorType()
	if err != nil {
		return "", err
	}
	target := filepath.Join(outDir, vectorTypeFileName)
	if err := os.WriteFile(target, encoded, 0o644); err != nil {
		return "", fmt.Errorf("writing %s: %w", target, err)
	}
	return target, nil
}

// checkVectorType compares the committed file at target with a fresh generation and names the
// command that fixes a difference.
func checkVectorType(target string) error {
	committed, err := os.ReadFile(target)
	if err != nil {
		return fmt.Errorf("reading the committed vector type rows: %w (regenerate with %s=1 go test ./cmd/ringconst -run VectorType)", err, vectorTypeUpdateVar)
	}
	current, err := encodeVectorType()
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, current) {
		return fmt.Errorf("%s does not match clients/wire at this commit; regenerate it with %s=1 go test ./cmd/ringconst -run VectorType and review the diff: a changed row is a change to every driver", target, vectorTypeUpdateVar)
	}
	return nil
}
