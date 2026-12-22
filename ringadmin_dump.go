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
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// The codec of the dump session commands: dump_open pins one snapshot on every data member not down,
// dump_keepalive keeps it from ending idle and dump_close ends it. A read names the session through
// RingReadOptions.Snapshot.
const (
	// AdminDumpOpen opens a dump snapshot session, optionally naming the databases it covers.
	AdminDumpOpen = "dump_open"
	// AdminDumpKeepalive resets the idle time of an open dump snapshot session.
	AdminDumpKeepalive = "dump_keepalive"
	// AdminDumpClose ends a dump snapshot session.
	AdminDumpClose = "dump_close"
)

// MaxDumpDatabases bounds the databases one dump_open names.
const MaxDumpDatabases = 256

// dumpSnapshotLen is the length of a dump session id.
const dumpSnapshotLen = 16

type adminDumpOpenDoc struct {
	Cmd       string   `bson:"cmd"`
	Databases []string `bson:"databases,omitempty"`
}

type adminDumpSnapshotDoc struct {
	Cmd      string `bson:"cmd"`
	Snapshot []byte `bson:"snapshot"`
}

type adminDumpOpenReplyDoc struct {
	Cmd           string `bson:"cmd"`
	Snapshot      []byte `bson:"snapshot"`
	SnapshotEpoch int64  `bson:"snapshot_epoch"`
	Nodes         int32  `bson:"nodes"`
	ExpiresMs     int64  `bson:"expires_ms"`
	IdleMs        int32  `bson:"idle_ms"`
}

type adminDumpKeepaliveReplyDoc struct {
	Cmd       string `bson:"cmd"`
	Nodes     int32  `bson:"nodes"`
	ExpiresMs int64  `bson:"expires_ms"`
}

type adminDumpCloseReplyDoc struct {
	Cmd   string `bson:"cmd"`
	Nodes int32  `bson:"nodes"`
}

// RingAdminDump is the reply of a dump session command. dump_open sets every member; dump_keepalive
// sets Nodes and ExpiresMs; dump_close sets Nodes, how many members still held the snapshot.
type RingAdminDump struct {
	// Snapshot is the session id the reads, dump_keepalive and dump_close name.
	Snapshot [16]byte
	// SnapshotEpoch is the epoch the snapshot was taken at: a later one ends it.
	SnapshotEpoch int64
	// Nodes is how many members hold the snapshot.
	Nodes int32
	// ExpiresMs is the time left until the snapshot's maximum age.
	ExpiresMs int64
	// IdleMs is how long the snapshot lives without a call.
	IdleMs int32
}

// isDumpCmd reports whether cmd is one of the three dump session commands.
func isDumpCmd(cmd string) bool {
	return cmd == AdminDumpOpen || cmd == AdminDumpKeepalive || cmd == AdminDumpClose
}

func checkDumpOpenRequest(req RingAdminRequest) error {
	if err := adminStray(req, "databases"); err != nil {
		return err
	}
	if req.Databases == nil {
		return nil
	}
	if len(req.Databases) == 0 || len(req.Databases) > MaxDumpDatabases {
		return Refusal("dump_open: databases holds %d names and a dump names 1 to %d databases, or leaves databases out for every database. Send 1 to %d names, or remove databases", len(req.Databases), MaxDumpDatabases, MaxDumpDatabases)
	}
	seen := make(map[string]bool, len(req.Databases))
	for _, name := range req.Databases {
		if err := checkAdminName(req.Cmd, "databases", name); err != nil {
			return err
		}
		if seen[name] {
			return Refusal("dump_open: databases names %q twice; each database may be named once. Remove the repeat", name)
		}
		seen[name] = true
	}
	return nil
}

func checkDumpSnapshotRequest(req RingAdminRequest) error {
	if err := adminStray(req, "snapshot"); err != nil {
		return err
	}
	if len(req.Snapshot) != dumpSnapshotLen {
		return Refusal("%s: snapshot is %d bytes and a dump session id is %d bytes. Send the 16-byte snapshot that dump_open answered", req.Cmd, len(req.Snapshot), dumpSnapshotLen)
	}
	return nil
}

func dumpRequestDocOf(req RingAdminRequest) any {
	if req.Cmd == AdminDumpOpen {
		return adminDumpOpenDoc{Cmd: req.Cmd, Databases: req.Databases}
	}
	return adminDumpSnapshotDoc{Cmd: req.Cmd, Snapshot: req.Snapshot}
}

func unpackDumpRequest(cmd string, raw []byte) (RingAdminRequest, error) {
	if cmd == AdminDumpOpen {
		var doc adminDumpOpenDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return RingAdminRequest{}, Refusal("a %s request is the document of cmd and an optional databases (an array of names): %v", cmd, err)
		}
		return RingAdminRequest{Cmd: cmd, Databases: doc.Databases}, nil
	}
	var doc adminDumpSnapshotDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminRequest{}, Refusal("a %s request is the document of cmd and snapshot (16 bytes of binary): %v", cmd, err)
	}
	return RingAdminRequest{Cmd: cmd, Snapshot: doc.Snapshot}, nil
}

// checkDumpReply holds a dump session reply to the members of its command. onlyDump says the reply
// sets no member of another command.
func checkDumpReply(reply RingAdminReply, onlyDump bool) error {
	if reply.Dump == nil || !onlyDump {
		return Refusal("a %s reply holds the dump session members and nothing else", reply.Cmd)
	}
	dump := *reply.Dump
	switch reply.Cmd {
	case AdminDumpOpen:
		if dump.Snapshot == ([16]byte{}) {
			return Refusal("a dump_open reply has an all-zero snapshot, which no read could name")
		}
		if dump.SnapshotEpoch < 0 || dump.Nodes < 1 || dump.ExpiresMs < 0 || dump.IdleMs < 1 {
			return Refusal("a dump_open reply has snapshot_epoch %d, nodes %d, expires_ms %d and idle_ms %d: nodes and idle_ms are 1 or more, the others 0 or more", dump.SnapshotEpoch, dump.Nodes, dump.ExpiresMs, dump.IdleMs)
		}
	case AdminDumpKeepalive:
		if dump != (RingAdminDump{Nodes: dump.Nodes, ExpiresMs: dump.ExpiresMs}) {
			return Refusal("a dump_keepalive reply is nodes and expires_ms, and nothing else")
		}
		if dump.Nodes < 1 || dump.ExpiresMs < 0 {
			return Refusal("a dump_keepalive reply has nodes %d and expires_ms %d: nodes is 1 or more and expires_ms is 0 or more", dump.Nodes, dump.ExpiresMs)
		}
	default:
		if dump != (RingAdminDump{Nodes: dump.Nodes}) {
			return Refusal("a dump_close reply is nodes, and nothing else")
		}
		if dump.Nodes < 0 {
			return Refusal("a dump_close reply has nodes %d and it is 0 or more", dump.Nodes)
		}
	}
	return nil
}

func dumpReplyDocOf(cmd string, dump RingAdminDump) any {
	switch cmd {
	case AdminDumpOpen:
		return adminDumpOpenReplyDoc{Cmd: cmd, Snapshot: dump.Snapshot[:], SnapshotEpoch: dump.SnapshotEpoch, Nodes: dump.Nodes, ExpiresMs: dump.ExpiresMs, IdleMs: dump.IdleMs}
	case AdminDumpKeepalive:
		return adminDumpKeepaliveReplyDoc{Cmd: cmd, Nodes: dump.Nodes, ExpiresMs: dump.ExpiresMs}
	}
	return adminDumpCloseReplyDoc{Cmd: cmd, Nodes: dump.Nodes}
}

func unpackDumpReply(cmd string, raw []byte) (RingAdminReply, error) {
	var dump RingAdminDump
	var err error
	switch cmd {
	case AdminDumpOpen:
		var doc adminDumpOpenReplyDoc
		if err = bson.Unmarshal(raw, &doc); err == nil && len(doc.Snapshot) != dumpSnapshotLen {
			err = fmt.Errorf("snapshot is %d bytes and a dump session id is %d", len(doc.Snapshot), dumpSnapshotLen)
		}
		dump = RingAdminDump{Snapshot: snapshotIDOf(doc.Snapshot), SnapshotEpoch: doc.SnapshotEpoch, Nodes: doc.Nodes, ExpiresMs: doc.ExpiresMs, IdleMs: doc.IdleMs}
	case AdminDumpKeepalive:
		var doc adminDumpKeepaliveReplyDoc
		err = bson.Unmarshal(raw, &doc)
		dump = RingAdminDump{Nodes: doc.Nodes, ExpiresMs: doc.ExpiresMs}
	default:
		var doc adminDumpCloseReplyDoc
		err = bson.Unmarshal(raw, &doc)
		dump = RingAdminDump{Nodes: doc.Nodes}
	}
	if err != nil {
		return RingAdminReply{}, Refusal("a %s reply does not unpack: %v", cmd, err)
	}
	return RingAdminReply{Cmd: cmd, Dump: &dump}, nil
}
