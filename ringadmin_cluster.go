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
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
)

// The codec of alter_cluster, the RING_ADMIN command that sets the one boolean cluster setting
// stale_reads and answers the value after the commit. The request is {cmd, set}, the reply
// {cmd, node_id, state_seq, settings: [{key, value, was, default, source}]}. Every other setting and
// the reset form are refused, each refusal naming the statement that works.

// AdminAlterCluster sets a committed cluster setting; stale_reads is the only one it changes.
const AdminAlterCluster = "alter_cluster"

// settingStaleReads is the one key alter_cluster sets.
const settingStaleReads = "stale_reads"

// clusterSettingsFixed are the cluster settings a node runs on fixed values: alter_cluster refuses
// each by name, so the refusal says it is a setting and not an unknown word.
var clusterSettingsFixed = []string{"heartbeat_ms", "step_down_ms", "failover_ms", "dead_ms",
	"probe_interval_ms", "probe_timeout_ms", "probe_failures"}

// alterClusterFix is the statement every alter_cluster refusal of a request names.
const alterClusterFix = "Run 'alter cluster { stale_reads: on }' or 'alter cluster { stale_reads: off }'"

// RingAdminSettings is the reply of alter_cluster: the node that answered, the state it read the
// values from after the commit, and one row per setting the reply covers (stale_reads only).
type RingAdminSettings struct {
	NodeID   string
	StateSeq int64
	Rows     []RingAdminSetting
}

// RingAdminSetting is one row of an alter_cluster reply. Value is read after the commit, Was before
// it; Source is "set" when Value differs from Default, otherwise "default".
type RingAdminSetting struct {
	Key                 string
	Value, Was, Default bool
	Source              string
}

// The values of RingAdminSetting.Source.
const (
	settingSourceSet     = "set"
	settingSourceDefault = "default"
)

type adminAlterClusterDoc struct {
	Cmd string             `bson:"cmd"`
	Set adminClusterSetDoc `bson:"set"`
}

type adminClusterSetDoc struct {
	StaleReads bool `bson:"stale_reads"`
}

type adminClusterReplyDoc struct {
	Cmd      string                `bson:"cmd"`
	NodeID   string                `bson:"node_id"`
	StateSeq int64                 `bson:"state_seq"`
	Settings []adminSettingsRowDoc `bson:"settings"`
}

type adminSettingsRowDoc struct {
	Key     string `bson:"key"`
	Value   bool   `bson:"value"`
	Was     bool   `bson:"was"`
	Default bool   `bson:"default"`
	Source  string `bson:"source"`
}

// checkAlterClusterRequest checks a request: set, and stale_reads in it, and nothing else.
func checkAlterClusterRequest(req RingAdminRequest) error {
	if err := adminStray(req, "set"); err != nil {
		return err
	}
	if req.StaleReads == nil {
		return Refusal("alter cluster: name the setting to change, for example 'alter cluster { stale_reads: on }'. alter cluster changes stale_reads only in this release")
	}
	return nil
}

// unpackAlterClusterRequest reads the request member by member, so a key alter_cluster does not
// set, a value that is not a boolean and the reset form each get the refusal that names the fix,
// before the strict re-encoding compares the layout.
func unpackAlterClusterRequest(raw []byte) (RingAdminRequest, error) {
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		return RingAdminRequest{}, Refusal("an alter_cluster request is a document with cmd and set: %v", err)
	}
	req := RingAdminRequest{Cmd: AdminAlterCluster}
	for _, member := range members {
		switch key := member.Key(); key {
		case "cmd":
		case "set":
			set, isDocument := member.Value().DocumentOK()
			if !isDocument {
				return RingAdminRequest{}, Refusal("alter cluster: set is a document of settings, for example {stale_reads: true}, and this request sends %s. %s", member.Value().Type, alterClusterFix)
			}
			on, err := unpackClusterSet(set)
			if err != nil {
				return RingAdminRequest{}, err
			}
			req.StaleReads = on
		case "reset":
			return RingAdminRequest{}, Refusal("alter cluster: reset is not available yet, and alter cluster sets stale_reads only. Nothing was changed. " +
				"Run 'alter cluster { stale_reads: off }' to return stale_reads to its default, off")
		default:
			return RingAdminRequest{}, Refusal("alter_cluster takes only set and cmd, and this request also sets %s. Remove %s", echoClipped(key), echoClipped(key))
		}
	}
	return req, nil
}

// unpackClusterSet reads the set document: stale_reads as a boolean, and no other key. It returns
// nil for an empty set, which checkAlterClusterRequest refuses.
func unpackClusterSet(set bson.Raw) (*bool, error) {
	settings, err := set.Elements()
	if err != nil {
		return nil, Refusal("alter cluster: set is not a valid document: %v", err)
	}
	var on *bool
	for _, setting := range settings {
		key := setting.Key()
		if key != settingStaleReads {
			if slices.Contains(clusterSettingsFixed, key) {
				return nil, Refusal("alter cluster: %s is a cluster setting that alter cluster cannot change yet: it changes stale_reads only in this release, "+
					"and %s keeps its committed value. Nothing was changed. %s", echoClipped(key), echoClipped(key), alterClusterFix)
			}
			return nil, Refusal("alter cluster: %s is not a cluster setting, and alter cluster changes stale_reads only. Nothing was changed. %s", echoClipped(key), alterClusterFix)
		}
		if setting.Value().Type != bsontype.Boolean {
			return nil, Refusal("alter cluster: stale_reads takes on or off (a boolean on the wire), and this request sends %s. Nothing was changed. %s", setting.Value().Type, alterClusterFix)
		}
		value := setting.Value().Boolean()
		on = &value
	}
	return on, nil
}

// checkAlterClusterReply checks an alter_cluster reply; zeroRest says no other member is set.
func checkAlterClusterReply(reply RingAdminReply, zeroRest bool) error {
	settings := reply.Settings
	if settings == nil || !zeroRest {
		return Refusal("an alter_cluster reply is node_id, state_seq and settings, and nothing else")
	}
	if len(settings.NodeID) == 0 || len(settings.NodeID) > MaxName || !utf8.ValidString(settings.NodeID) {
		return Refusal("an alter_cluster reply has a node_id of %d bytes (or not valid UTF-8) and it is 1 to %d bytes of UTF-8", len(settings.NodeID), MaxName)
	}
	if settings.StateSeq < 1 {
		return Refusal("an alter_cluster reply has state_seq %d and it is 1 or more", settings.StateSeq)
	}
	if len(settings.Rows) != 1 || settings.Rows[0].Key != settingStaleReads {
		return Refusal("an alter_cluster reply holds one settings row, stale_reads, and this one holds %d", len(settings.Rows))
	}
	row := settings.Rows[0]
	want := settingSourceDefault
	if row.Value != row.Default {
		want = settingSourceSet
	}
	if row.Source != want {
		return Refusal("an alter_cluster reply row has value %t, default %t and source %q, and the source is %q when the value differs from the default and %q when it does not",
			row.Value, row.Default, row.Source, settingSourceSet, settingSourceDefault)
	}
	return nil
}

func alterClusterReplyDocOf(settings *RingAdminSettings) adminClusterReplyDoc {
	rows := make([]adminSettingsRowDoc, 0, len(settings.Rows))
	for _, row := range settings.Rows {
		rows = append(rows, adminSettingsRowDoc(row))
	}
	return adminClusterReplyDoc{Cmd: AdminAlterCluster, NodeID: settings.NodeID, StateSeq: settings.StateSeq, Settings: rows}
}

func unpackAlterClusterReply(raw []byte) (RingAdminReply, error) {
	var doc adminClusterReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, Refusal("an alter_cluster reply is a document with cmd, node_id, state_seq and settings, in that order: %v", err)
	}
	rows := make([]RingAdminSetting, 0, len(doc.Settings))
	for _, row := range doc.Settings {
		rows = append(rows, RingAdminSetting(row))
	}
	return RingAdminReply{Cmd: AdminAlterCluster, Settings: &RingAdminSettings{NodeID: doc.NodeID, StateSeq: doc.StateSeq, Rows: rows}}, nil
}
