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
	"strings"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// AdminShowMembers lists every committed member of the cluster, in id order.
const AdminShowMembers = "show_members"

// The member state words of a show_members reply.
var memberStateWords = []string{"joining", "active", "down", "leaving", "dead", "removed", "retiring"}

// RingAdminMembers is the reply of show_members: the node that answered, the state it
// answered from, and every committed member in id order.
type RingAdminMembers struct {
	NodeID   string
	StateSeq int64
	Members  []RingAdminMember
}

// RingAdminMember is one member of a show_members reply. DownMS is present for a down member
// and no other; DownMSMinimum is true only when the node first saw the member already down.
type RingAdminMember struct {
	ID            string
	State         string
	DownMS        *int64
	DownMSMinimum bool
}

type adminMembersReplyDoc struct {
	Cmd      string              `bson:"cmd"`
	NodeID   string              `bson:"node_id"`
	StateSeq int64               `bson:"state_seq"`
	Members  []adminMemberRowDoc `bson:"members"`
}

type adminMemberRowDoc struct {
	ID            string `bson:"id"`
	State         string `bson:"state"`
	DownMS        *int64 `bson:"down_ms,omitempty"`
	DownMSMinimum bool   `bson:"down_ms_minimum,omitempty"`
}

func checkShowMembersReply(reply RingAdminReply, zeroRest bool) error {
	members := reply.Members
	if members == nil || !zeroRest {
		return Refusal("a show_members reply is node_id, state_seq and members, and nothing else")
	}
	if len(members.NodeID) == 0 || len(members.NodeID) > MaxName || !utf8.ValidString(members.NodeID) {
		return Refusal("a show_members reply has a node_id of %d bytes (or not valid UTF-8) and it is 1 to %d bytes of UTF-8", len(members.NodeID), MaxName)
	}
	if members.StateSeq < 1 {
		return Refusal("a show_members reply has state_seq %d and it is 1 or more", members.StateSeq)
	}
	seen := ""
	for index, member := range members.Members {
		if len(member.ID) == 0 || len(member.ID) > MaxNodeText || !utf8.ValidString(member.ID) {
			return Refusal("show_members member %d has an id of %d bytes and an id is 1 to %d bytes of UTF-8", index, len(member.ID), MaxNodeText)
		}
		if index > 0 && member.ID <= seen {
			return Refusal("show_members lists members in ascending id order with none twice, and %q follows %q", member.ID, seen)
		}
		seen = member.ID
		if !containsWord(memberStateWords, member.State) {
			return Refusal("show_members member %q has state %q, and a member state is %s", member.ID, member.State, strings.Join(memberStateWords, ", "))
		}
		if member.State == "down" {
			if member.DownMS == nil {
				return Refusal("show_members member %q is down and carries no down_ms", member.ID)
			}
			if *member.DownMS < 0 {
				return Refusal("show_members member %q has down_ms %d and it is 0 or more", member.ID, *member.DownMS)
			}
		} else {
			if member.DownMS != nil {
				return Refusal("show_members member %q has state %q and carries down_ms, which only a down member carries", member.ID, member.State)
			}
			if member.DownMSMinimum {
				return Refusal("show_members member %q has state %q and carries down_ms_minimum, which only a down member carries", member.ID, member.State)
			}
		}
		if member.DownMSMinimum && member.DownMS == nil {
			return Refusal("show_members member %q carries down_ms_minimum with no down_ms", member.ID)
		}
	}
	return nil
}

func containsWord(words []string, word string) bool {
	for _, candidate := range words {
		if candidate == word {
			return true
		}
	}
	return false
}

func adminMembersReplyDocOf(members *RingAdminMembers) adminMembersReplyDoc {
	rows := make([]adminMemberRowDoc, 0, len(members.Members))
	for _, member := range members.Members {
		rows = append(rows, adminMemberRowDoc{ID: member.ID, State: member.State, DownMS: member.DownMS, DownMSMinimum: member.DownMSMinimum})
	}
	return adminMembersReplyDoc{Cmd: AdminShowMembers, NodeID: members.NodeID, StateSeq: members.StateSeq, Members: rows}
}

func unpackShowMembersReply(raw []byte) (RingAdminReply, error) {
	var doc adminMembersReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, Refusal("a show_members reply is a document with cmd, node_id, state_seq and members, in that order: %v", err)
	}
	rows := make([]RingAdminMember, 0, len(doc.Members))
	for _, row := range doc.Members {
		rows = append(rows, RingAdminMember{ID: row.ID, State: row.State, DownMS: row.DownMS, DownMSMinimum: row.DownMSMinimum})
	}
	return RingAdminReply{Cmd: AdminShowMembers, Members: &RingAdminMembers{NodeID: doc.NodeID, StateSeq: doc.StateSeq, Members: rows}}, nil
}
