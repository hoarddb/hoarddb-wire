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
	"reflect"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// Lenient reply decoding (cut-over gap A10). A reply is decoded strictly first: decode, check, re-encode,
// compare the bytes. Only when that fails does the decoder look for top-level members it has no field for
// anywhere, drop them, and run the strict path again on what is left. So every member the driver knows keeps
// today's order, type, absence and value checks, and a newer server's new optional member no longer breaks
// the release. Members inside a nested document stay strict.
//
// A RING_BATCH reply's answers are each an inner reply or an inner error, and each inner payload goes through its own
// decoder, so the same rule holds for it: an unknown top-level member of an inner reply or error is skipped, an
// unregistered error code is kept as a number (never read as success) and the message of an error answer is escaped
// for display. The batch itself is compared with its answers as they came; its own members, their order, the
// answers' index keys and the wrapper of each answer (exactly one of reply and error, nothing else) stay strict.

// memberNamesOf is the set of bson member names of the given document types.
func memberNamesOf(docs ...any) map[string]bool {
	names := map[string]bool{}
	for _, doc := range docs {
		kind := reflect.TypeOf(doc)
		for index := 0; index < kind.NumField(); index++ {
			tag := kind.Field(index).Tag.Get("bson")
			name, _, _ := strings.Cut(tag, ",")
			if name != "" && name != "-" {
				names[name] = true
			}
		}
	}
	return names
}

// addMemberNames adds the named members to a set of member names.
func addMemberNames(names map[string]bool, more ...string) map[string]bool {
	for _, name := range more {
		names[name] = true
	}
	return names
}

// withoutUnknownMembers walks the top-level members of a valid BSON document, refuses a name that appears
// twice, drops the members whose name is not in known, and returns the document rebuilt from the rest in
// their original order with the names it dropped.
func withoutUnknownMembers(raw []byte, known map[string]bool, what string) ([]byte, []string, error) {
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		return nil, nil, Refusal("%s is not a valid BSON document: %v", what, err)
	}
	seen := make(map[string]bool, len(members))
	kept := make([]byte, 4, len(raw))
	var dropped []string
	for _, member := range members {
		name := member.Key()
		if seen[name] {
			return nil, nil, Refusal("%s names %q twice. Each member is written once", what, name)
		}
		seen[name] = true
		if !known[name] {
			dropped = append(dropped, name)
			continue
		}
		kept = append(kept, member...)
	}
	kept = append(kept, 0)
	binary.LittleEndian.PutUint32(kept, uint32(len(kept)))
	return kept, dropped, nil
}

// lenientDecode runs strict on raw and, when that refuses it, on raw without its unknown top-level members.
// A document with none keeps the first refusal, and so does one that carries one of the foreign groups: the
// names that together are another kind of body's discriminator (an admin reply's cmd; an error payload's code and
// message, both, because every error payload has both and a newer server may add one of them alone to a reply), which marks the document as not a reply of this
// kind however many of its other members the decoder knows. What is left after the drop goes through the
// strict path, so an otherwise empty document is accepted exactly when strict accepts an empty one (a
// RING_REPLY may be empty; an admin reply or an error payload may not).
func lenientDecode[T any](raw []byte, known map[string]bool, what string, strict func([]byte) (T, error), foreign ...[]string) (T, error) {
	value, err := strict(raw)
	if err == nil {
		return value, nil
	}
	kept, dropped, walkErr := withoutUnknownMembers(raw, known, what)
	if walkErr != nil {
		var none T
		return none, walkErr
	}
	if len(dropped) == 0 || slices.ContainsFunc(foreign, func(group []string) bool {
		return !slices.ContainsFunc(group, func(name string) bool { return !slices.Contains(dropped, name) })
	}) {
		var none T
		return none, err
	}
	return strict(kept)
}
