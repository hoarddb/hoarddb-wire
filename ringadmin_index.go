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
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// This file is the index members of RING_ADMIN: the index word of a field, the ordered indexes of a
// bucket, and what alter_bucket adds and drops, in the request and in the reply.

// The index words of a field.
const (
	// AdminIndexIndexed is an equality index: a list or a count with an equality filter reads it.
	AdminIndexIndexed = "indexed"
	// AdminIndexUnique is an equality index that refuses a second document with the same value.
	AdminIndexUnique = "unique"
)

// The state words of a described index. A ready field index carries no state; an ordered index names
// all three.
const (
	// AdminIndexReady is an ordered index that lists use.
	AdminIndexReady = "ready"
	// AdminIndexBuilding is an index whose build has started and not finished.
	AdminIndexBuilding = "building"
	// AdminIndexConflicted is an index whose build failed on the documents there are.
	AdminIndexConflicted = "conflicted"
	// AdminIndexDropping is a global index whose drop started and has not finished.
	AdminIndexDropping = "dropping"
)

const (
	// maxAdminIndexedFields is the most indexed fields of one bucket.
	maxAdminIndexedFields = 64
	// maxAdminOrderedIndexes is the largest ordered index id, and so the most of one bucket.
	maxAdminOrderedIndexes = 127
	// maxAdminIndexComponents is the most fields of one ordered index.
	maxAdminIndexComponents = 4
	// maxAdminGlobalIndexes is the most global indexes one bucket is in.
	maxAdminGlobalIndexes = 16
	// maxAdminIndexFailure bounds index_failure: two document ids, a value's prefix and the words around them.
	maxAdminIndexFailure = 4096
)

// adminIndexableWords are the type words a field with an index may have.
var adminIndexableWords = []string{"null", "bool", "int32", "int", "double", "number", "datetime", "string", "binary", "uuid", "objectid", "any"}

// RingAdminIndex is one ordered index of a create_bucket or an alter_bucket: a name and one to four
// fields in their order.
type RingAdminIndex struct {
	Name       string
	Components []RingAdminIndexComponent
}

// RingAdminIndexComponent is one field of an ordered index and its direction.
type RingAdminIndexComponent struct {
	Field string
	Desc  bool
}

// RingAdminFieldIndex is one declared field an alter_bucket starts to index.
type RingAdminFieldIndex struct {
	Field string
	// Unique asks for an index that refuses a second document with the same value.
	Unique bool
}

// RingAdminReplyIndex is one ordered index of a bucket, as describe bucket prints it.
type RingAdminReplyIndex struct {
	ID         uint8
	Name       string
	Components []RingAdminIndexComponent
	// State is ready, building or conflicted.
	State string
}

type adminIndexDoc struct {
	Name       string                   `bson:"name"`
	Components []adminIndexComponentDoc `bson:"components"`
}

type adminIndexComponentDoc struct {
	Field string `bson:"field"`
	Desc  bool   `bson:"desc,omitempty"`
}

type adminFieldIndexDoc struct {
	Field  string `bson:"field"`
	Unique bool   `bson:"unique,omitempty"`
}

type adminReplyIndexDoc struct {
	ID         int32                    `bson:"id"`
	Name       string                   `bson:"name"`
	Components []adminIndexComponentDoc `bson:"components"`
	State      string                   `bson:"state"`
}

// checkAdminIndexWord refuses an index word that is not a word, or that the field cannot carry: on _id_,
// on a store field and on a type with no index key.
func checkAdminIndexWord(cmd string, field RingAdminField) error {
	switch {
	case field.Index == "":
		return nil
	case field.Index != AdminIndexIndexed && field.Index != AdminIndexUnique:
		return Refusal("%s: field %q asks for index %q, and index is \"indexed\", \"unique\" or absent. Nothing was created or changed. Send one of the two words, or leave index out", cmd, field.Name, field.Index)
	case field.Name == "_id_":
		return Refusal("%s: _id_ is the document key of every bucket, already unique and already the one-hop lookup, so it takes no index. Nothing was created or changed. Leave index out for _id_", cmd)
	case slices.Contains(adminStoreWords, field.Type):
		return Refusal("%s: field %q is a %s, and a store field cannot be indexed: an index is on one scalar value and a store holds elements. Nothing was created or changed. Leave index out", cmd, field.Name, field.Type)
	case !slices.Contains(adminIndexableWords, field.Type):
		return Refusal("%s: field %q is declared %s, and an index key must be null, bool, number, date, string, binary or ObjectId. Nothing was created or changed. Declare the field as one of those types, or leave index out", cmd, field.Name, field.Type)
	}
	return nil
}

// checkAdminIndexes bounds the sizes of the ordered indexes and of the names an alter drops. What an index
// may name, and how many fields, is the server's to refuse, with the statement to run.
func checkAdminIndexes(cmd string, indexes []RingAdminIndex, drops []string) error {
	// A dropped word names an ordered index or an indexed field, so the drops are bounded by both.
	if len(indexes) > maxAdminOrderedIndexes || len(drops) > maxAdminOrderedIndexes+maxAdminIndexedFields {
		return Refusal("%s: %d indexes and %d drop_indexes, and a bucket has at most %d ordered indexes and %d indexed fields. Send fewer", cmd, len(indexes), len(drops), maxAdminOrderedIndexes, maxAdminIndexedFields)
	}
	words := slices.Clone(drops)
	for _, index := range indexes {
		if len(index.Components) > MaxUserFields {
			return Refusal("%s: an index has %d components, and a bucket declares at most %d fields. Send 1 to %d components", cmd, len(index.Components), MaxUserFields, maxAdminIndexComponents)
		}
		words = append(words, index.Name)
		for _, component := range index.Components {
			words = append(words, component.Field)
		}
	}
	for _, word := range words {
		if len(word) == 0 || len(word) > ringMaxFieldWord || !utf8.ValidString(word) || strings.IndexFunc(word, unicode.IsControl) >= 0 {
			return Refusal("%s: an index name or field name of %d bytes is not 1 to %d printable UTF-8 bytes. Send a name in that range", cmd, len(word), ringMaxFieldWord)
		}
	}
	return nil
}

// checkAdminAddIndex bounds the declared fields an alter_bucket starts to index.
func checkAdminAddIndex(asked []RingAdminFieldIndex) error {
	if len(asked) > MaxUserFields {
		return Refusal("alter_bucket: add_index holds %d entries, and a bucket declares at most %d fields. Name each field once", len(asked), MaxUserFields)
	}
	names := make([]string, len(asked))
	for i, field := range asked {
		names[i] = field.Field
	}
	return checkAdminFieldNames("add_index", names)
}

// checkReplyFieldIndex refuses a field row whose index word is not one, or whose index state, progress or
// failure do not go together.
func checkReplyFieldIndex(cmd string, field RingAdminReplyField) error {
	switch {
	case field.Index != "" && field.Index != AdminIndexIndexed && field.Index != AdminIndexUnique:
		return Refusal("field %d (%s) carries index %q in a %s reply, and the only index words are \"indexed\" and \"unique\". Run the client and the node on the same release", field.ID, field.Name, field.Index, cmd)
	case field.IndexState != "" && field.IndexState != AdminIndexBuilding && field.IndexState != AdminIndexConflicted:
		return Refusal("field %d (%s) carries index_state %q in a %s reply, and the only states named are \"building\" and \"conflicted\". Run the client and the node on the same release", field.ID, field.Name, field.IndexState, cmd)
	case field.Index == "" && (field.IndexState != "" || field.IndexBuilt != 0 || field.IndexFailure != ""):
		return Refusal("field %d (%s) carries no index in a %s reply, and index_state, index_built and index_failure describe one. Run the client and the node on the same release", field.ID, field.Name, cmd)
	case field.IndexBuilt < 0 || field.IndexBuilt > Slots || (field.IndexBuilt != 0 && field.IndexState != AdminIndexBuilding):
		return Refusal("field %d (%s) carries index_built %d in a %s reply, and it is 0 to %d and set only while index_state is \"building\". Run the client and the node on the same release", field.ID, field.Name, field.IndexBuilt, cmd, Slots)
	case len(field.IndexFailure) > maxAdminIndexFailure:
		return Refusal("field %d (%s) carries an index_failure of %d bytes in a %s reply, and it is at most %d", field.ID, field.Name, len(field.IndexFailure), cmd, maxAdminIndexFailure)
	}
	return nil
}

// checkReplyIndexes bounds the ordered indexes and the global index names of a bucket reply.
func checkReplyIndexes(reply RingAdminReply) error {
	if len(reply.GlobalIndexes) > maxAdminGlobalIndexes {
		return Refusal("a describe_bucket reply names %d global indexes and a bucket is in at most %d", len(reply.GlobalIndexes), maxAdminGlobalIndexes)
	}
	for _, name := range reply.GlobalIndexes {
		if err := checkAdminName(reply.Cmd, "global_indexes", name); err != nil {
			return err
		}
	}
	if len(reply.Indexes) > maxAdminOrderedIndexes {
		return Refusal("a bucket reply holds %d indexes and at most %d", len(reply.Indexes), maxAdminOrderedIndexes)
	}
	for _, index := range reply.Indexes {
		if index.ID < 1 || index.ID > maxAdminOrderedIndexes || index.Name == "" || len(index.Components) < 1 || len(index.Components) > maxAdminIndexComponents {
			return Refusal("index %d (%q) with %d components is not an index of a bucket: ids are 1 to %d and an index has 1 to %d components. Run the client and the node on the same release",
				index.ID, index.Name, len(index.Components), maxAdminOrderedIndexes, maxAdminIndexComponents)
		}
		if index.State != AdminIndexReady && index.State != AdminIndexBuilding && index.State != AdminIndexConflicted {
			return Refusal("index %q has state %q, which is not ready, building or conflicted. Run the client and the node on the same release", index.Name, index.State)
		}
	}
	return nil
}

func adminComponentDocs(components []RingAdminIndexComponent) []adminIndexComponentDoc {
	docs := make([]adminIndexComponentDoc, 0, len(components))
	for _, component := range components {
		docs = append(docs, adminIndexComponentDoc(component))
	}
	return docs
}

func adminComponentsOf(docs []adminIndexComponentDoc) []RingAdminIndexComponent {
	components := make([]RingAdminIndexComponent, 0, len(docs))
	for _, doc := range docs {
		components = append(components, RingAdminIndexComponent(doc))
	}
	return components
}

func adminIndexDocs(indexes []RingAdminIndex) []adminIndexDoc {
	var docs []adminIndexDoc
	for _, index := range indexes {
		docs = append(docs, adminIndexDoc{Name: index.Name, Components: adminComponentDocs(index.Components)})
	}
	return docs
}

func adminIndexesOf(docs []adminIndexDoc) []RingAdminIndex {
	var indexes []RingAdminIndex
	for _, doc := range docs {
		indexes = append(indexes, RingAdminIndex{Name: doc.Name, Components: adminComponentsOf(doc.Components)})
	}
	return indexes
}

func adminFieldIndexDocs(asked []RingAdminFieldIndex) []adminFieldIndexDoc {
	var docs []adminFieldIndexDoc
	for _, field := range asked {
		docs = append(docs, adminFieldIndexDoc(field))
	}
	return docs
}

func adminFieldIndexesOf(docs []adminFieldIndexDoc) []RingAdminFieldIndex {
	var asked []RingAdminFieldIndex
	for _, doc := range docs {
		asked = append(asked, RingAdminFieldIndex(doc))
	}
	return asked
}

func adminReplyIndexDocs(indexes []RingAdminReplyIndex) []adminReplyIndexDoc {
	var docs []adminReplyIndexDoc
	for _, index := range indexes {
		docs = append(docs, adminReplyIndexDoc{ID: int32(index.ID), Name: index.Name, Components: adminComponentDocs(index.Components), State: index.State})
	}
	return docs
}

func adminReplyIndexesOf(docs []adminReplyIndexDoc) ([]RingAdminReplyIndex, error) {
	var indexes []RingAdminReplyIndex
	for _, doc := range docs {
		if doc.ID < 1 || doc.ID > maxAdminOrderedIndexes {
			return nil, Refusal("index id %d is not 1 to %d", doc.ID, maxAdminOrderedIndexes)
		}
		indexes = append(indexes, RingAdminReplyIndex{ID: uint8(doc.ID), Name: doc.Name, Components: adminComponentsOf(doc.Components), State: doc.State})
	}
	return indexes, nil
}

// checkOrderedBuilt refuses a count of built slots outside 0 to all of them, and one on a reply that
// describes no ordered index as building.
func checkOrderedBuilt(reply RingAdminReply) error {
	building := slices.ContainsFunc(reply.Indexes, func(index RingAdminReplyIndex) bool { return index.State == AdminIndexBuilding })
	if reply.OrderedBuilt < 0 || reply.OrderedBuilt > Slots || (reply.OrderedBuilt != 0 && !building) {
		return Refusal("a %s reply carries ordered_built %d, and it is 0 to %d and set only while an ordered index is building. Run the client and the node on the same release",
			reply.Cmd, reply.OrderedBuilt, Slots)
	}
	return nil
}
