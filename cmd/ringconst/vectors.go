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

import (
	"encoding/json"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// ringGroup is the v1.json group that holds every ring row.
const ringGroup = "ring"

// opClusterProbe is the opcode of the node-to-node probe rows. They sit in the ring group but are not a
// driver's request, so the inputs file counts them and renders nothing for them.
const opClusterProbe = 0x9A

// The part of clients/testdata/driver-vectors/v1.json this tool reads. The normative description of
// the file is clients/handbook/testing.md section 1.1; next's generator (hoardDB/cmd/gen-testvectors)
// writes it and this tool only reads it, so the members listed here are the ones the two files below
// depend on and nothing else.

// vectorFile is the whole file.
type vectorFile struct {
	Format  string   `json:"format"`
	Vectors []vector `json:"vectors"`
}

// vector is one row.
type vector struct {
	Name     string          `json:"name"`
	Group    string          `json:"group"`
	Kind     string          `json:"kind"`
	Request  *vectorRequest  `json:"request,omitempty"`
	Response *vectorResponse `json:"response,omitempty"`
	Error    *vectorError    `json:"error,omitempty"`
	Refuse   *vectorRefusal  `json:"refuse,omitempty"`
}

// vectorRequest is the request as the server's own encoder produced it.
type vectorRequest struct {
	Opcode        uint8    `json:"opcode"`
	OpcodeName    string   `json:"opcode_name"`
	RequestIDHex  string   `json:"request_id_hex"`
	PayloadHex    string   `json:"payload_hex"`
	AllowedFields []string `json:"allowed_fields"`
}

// vectorResponse is the server's answer as captured.
type vectorResponse struct {
	Opcode       uint8    `json:"opcode"`
	OpcodeName   string   `json:"opcode_name"`
	RequestIDHex string   `json:"request_id_hex"`
	PayloadHex   string   `json:"payload_hex"`
	Fields       []string `json:"fields"`
}

// vectorError is the error an ERROR answer must become in a driver.
type vectorError struct {
	Code            int      `json:"code"`
	Name            string   `json:"name"`
	MessageContains []string `json:"message_contains"`
}

// vectorRefusal says who must refuse a malformed payload and how.
type vectorRefusal struct {
	Direction string `json:"direction"`
	Code      int    `json:"code"`
	Name      string `json:"name"`
}

// decodeVectorFile reads the committed file.
func decodeVectorFile(encoded []byte) (vectorFile, error) {
	var file vectorFile
	if err := json.Unmarshal(encoded, &file); err != nil {
		return vectorFile{}, fmt.Errorf("decoding the vector file: %w", err)
	}
	return file, nil
}

// ptrInt32 is a pointer to a copy of value, for the optional members of a request.
func ptrInt32(value int32) *int32 { return &value }

// extendedJSON is canonical Extended JSON v2 of a BSON document.
func extendedJSON(payload []byte) (json.RawMessage, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	encoded, err := bson.MarshalExtJSON(bson.Raw(payload), true, false)
	if err != nil {
		return nil, fmt.Errorf("rendering Extended JSON: %w", err)
	}
	return encoded, nil
}
