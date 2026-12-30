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
	"reflect"
	"slices"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// This file is create_global_index {cmd, database, name, kinds}, which declares an index over the
// documents of several buckets. Its reply is {cmd, name, state, kinds}.

// maxAdminIndexKinds is the most buckets one global index spans.
const maxAdminIndexKinds = 8

// RingAdminIndexKind is one kind of a global index: a bucket and its fields in order. The first
// field is the value the index is read by, and takes no direction.
type RingAdminIndexKind struct {
	Bucket     string
	Components []RingAdminIndexComponent
}

// RingAdminGlobalIndex is a global index as a create_global_index reply names it.
type RingAdminGlobalIndex struct {
	Name string
	// State is AdminIndexReady, AdminIndexBuilding or AdminIndexDropping.
	State string
	Kinds []RingAdminIndexKind
}

// adminIndexKindDoc is one kind on the wire: the bucket, its fields in order, and the ones that sort
// descending, in the same order, left out when none does.
type adminIndexKindDoc struct {
	Bucket string   `bson:"bucket"`
	Fields []string `bson:"fields"`
	Desc   []string `bson:"desc,omitempty"`
}

type adminCreateGlobalIndexDoc struct {
	Cmd      string              `bson:"cmd"`
	Database string              `bson:"database"`
	Name     string              `bson:"name"`
	Kinds    []adminIndexKindDoc `bson:"kinds"`
}

type adminGlobalIndexReplyDoc struct {
	Cmd   string              `bson:"cmd"`
	Name  string              `bson:"name"`
	State string              `bson:"state"`
	Kinds []adminIndexKindDoc `bson:"kinds"`
}

func adminIndexKindDocs(kinds []RingAdminIndexKind) []adminIndexKindDoc {
	docs := make([]adminIndexKindDoc, 0, len(kinds))
	for _, kind := range kinds {
		doc := adminIndexKindDoc{Bucket: kind.Bucket, Fields: make([]string, 0, len(kind.Components))}
		for _, component := range kind.Components {
			doc.Fields = append(doc.Fields, component.Field)
			if component.Desc {
				doc.Desc = append(doc.Desc, component.Field)
			}
		}
		docs = append(docs, doc)
	}
	return docs
}

// adminIndexKindsOf reads kinds back. A desc name that is no field of its kind is refused here; one out
// of order or repeated encodes to other bytes, which the strict layout check refuses.
func adminIndexKindsOf(cmd string, docs []adminIndexKindDoc) ([]RingAdminIndexKind, error) {
	kinds := make([]RingAdminIndexKind, 0, len(docs))
	for _, doc := range docs {
		kind := RingAdminIndexKind{Bucket: doc.Bucket, Components: make([]RingAdminIndexComponent, 0, len(doc.Fields))}
		for _, field := range doc.Fields {
			kind.Components = append(kind.Components, RingAdminIndexComponent{Field: field, Desc: slices.Contains(doc.Desc, field)})
		}
		for _, field := range doc.Desc {
			if !slices.Contains(doc.Fields, field) {
				return nil, Refusal("%s: kind %.64q lists %.64q under desc, and desc names only fields the kind lists under fields. Remove it from desc or add it to fields", cmd, doc.Bucket, field)
			}
		}
		kinds = append(kinds, kind)
	}
	return kinds, nil
}

func checkAdminIndexKinds(cmd string, kinds []RingAdminIndexKind) error {
	for _, kind := range kinds {
		if err := checkAdminName(cmd, "bucket", kind.Bucket); err != nil {
			return err
		}
		for _, component := range kind.Components {
			if len(component.Field) == 0 || len(component.Field) > ringMaxFieldWord || !utf8.ValidString(component.Field) {
				return Refusal("%s: kind %.64q names a field of %d bytes (or not valid UTF-8), and a field name is 1 to %d bytes of UTF-8", cmd, kind.Bucket, len(component.Field), ringMaxFieldWord)
			}
		}
	}
	return nil
}

// checkAdminCreateGlobalIndex checks the shape of the request. What an index may span (how many kinds,
// which fields, the directions) is the server's to refuse, with the statement to run.
func checkAdminCreateGlobalIndex(req RingAdminRequest) error {
	if err := adminStray(req, "database name kinds"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "name", req.Name); err != nil {
		return err
	}
	if len(req.Kinds) == 0 {
		return Refusal("create_global_index: kinds is missing, and an index spans 1 to %d buckets. Run 'create global index %s in %s on <Bucket> (<Field>)'",
			maxAdminIndexKinds, req.Name, req.Database)
	}
	return checkAdminIndexKinds(req.Cmd, req.Kinds)
}

func unpackCreateGlobalIndex(raw []byte) (RingAdminRequest, error) {
	var doc adminCreateGlobalIndexDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminRequest{}, Refusal("a %s request is not the document of that command (cmd, database, name and kinds, each of its stated type): %v", AdminCreateGlobalIndex, err)
	}
	kinds, err := adminIndexKindsOf(AdminCreateGlobalIndex, doc.Kinds)
	if err != nil {
		return RingAdminRequest{}, err
	}
	return RingAdminRequest{Cmd: AdminCreateGlobalIndex, Database: doc.Database, Name: doc.Name, Kinds: kinds}, nil
}

// checkGlobalIndexReply checks a create_global_index reply.
func checkGlobalIndexReply(reply RingAdminReply) error {
	index := reply.GlobalIndex
	if index == nil || !reflect.DeepEqual(reply, RingAdminReply{Cmd: reply.Cmd, GlobalIndex: index}) {
		return Refusal("a %s reply is name, state and the index's kinds, and nothing else", reply.Cmd)
	}
	if err := checkAdminName(reply.Cmd, "name", index.Name); err != nil {
		return err
	}
	if index.State != AdminIndexReady && index.State != AdminIndexBuilding && index.State != AdminIndexDropping {
		return Refusal("a %s reply has index state %q, and an index is ready, building or dropping. Run the client and the node on the same release", reply.Cmd, index.State)
	}
	if len(index.Kinds) < 1 || len(index.Kinds) > maxAdminIndexKinds {
		return Refusal("a %s reply names %d kinds for index %.64q, and an index spans 1 to %d", reply.Cmd, len(index.Kinds), index.Name, maxAdminIndexKinds)
	}
	return checkAdminIndexKinds(reply.Cmd, index.Kinds)
}

func unpackGlobalIndexReply(cmd string, raw []byte) (RingAdminReply, error) {
	var doc adminGlobalIndexReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, Refusal("a %s reply is not the document of that command (its members, each of its stated type): %v", cmd, err)
	}
	kinds, err := adminIndexKindsOf(cmd, doc.Kinds)
	if err != nil {
		return RingAdminReply{}, err
	}
	return RingAdminReply{Cmd: cmd, GlobalIndex: &RingAdminGlobalIndex{Name: doc.Name, State: doc.State, Kinds: kinds}}, nil
}
