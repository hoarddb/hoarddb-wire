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
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// The codecs of the cluster setting commands. alter_cluster sets or resets any of the
// eight committed settings and answers the value after the commit; show_cluster_settings
// reads the rows the answering node has applied without was.

// AdminAlterCluster changes committed cluster settings.
const AdminAlterCluster = "alter_cluster"

// AdminShowClusterSettings reads the cluster settings the answering node has applied.
const AdminShowClusterSettings = "show_cluster_settings"

// The cluster settings in the canonical order of a set document and a reply's rows.
const (
	settingStaleReads      = "stale_reads"
	settingHeartbeatMS     = "heartbeat_ms"
	settingStepDownMS      = "step_down_ms"
	settingFailoverMS      = "failover_ms"
	settingDeadMS          = "dead_ms"
	settingProbeIntervalMS = "probe_interval_ms"
	settingProbeTimeoutMS  = "probe_timeout_ms"
	settingProbeFailures   = "probe_failures"
)

var clusterSettingOrder = []string{
	settingStaleReads, settingHeartbeatMS, settingStepDownMS, settingFailoverMS,
	settingDeadMS, settingProbeIntervalMS, settingProbeTimeoutMS, settingProbeFailures,
}

// ClusterSettingNames returns the eight cluster setting names in the canonical order of
// a set document, a reset array and a reply's rows.
func ClusterSettingNames() []string {
	return append([]string(nil), clusterSettingOrder...)
}

var clusterSettingTypes = map[string]string{
	settingStaleReads:      "bool",
	settingHeartbeatMS:     "int64",
	settingStepDownMS:      "int64",
	settingFailoverMS:      "int64",
	settingDeadMS:          "int64",
	settingProbeIntervalMS: "int64",
	settingProbeTimeoutMS:  "int64",
	settingProbeFailures:   "int32",
}

// alterClusterFix is the statement every alter_cluster refusal of a request names.
const alterClusterFix = "Run 'alter cluster { stale_reads: on }' or 'alter cluster { stale_reads: off }'"

// RingAdminSettings is the reply of alter_cluster or show_cluster_settings: the node that
// answered, the state it read the values from after the commit, and one row per setting the
// reply covers (all eight committed settings).
type RingAdminSettings struct {
	NodeID   string
	StateSeq int64
	Rows     []RingAdminSetting
}

// RingAdminSetting is one row of an alter_cluster or show_cluster_settings reply. Value is
// read after the commit, Was before it (nil on show_cluster_settings); Source is "set" when
// Value differs from Default, otherwise "default". Value, Was and Default carry the setting's
// own BSON type: bool for stale_reads, int32 for probe_failures and int64 for the rest.
type RingAdminSetting struct {
	Key     string
	Value   any
	Was     any
	Default any
	Source  string
}

// The values of RingAdminSetting.Source.
const (
	settingSourceSet     = "set"
	settingSourceDefault = "default"
)

type adminAlterClusterDoc struct {
	Cmd   string              `bson:"cmd"`
	Set   *adminClusterSetDoc `bson:"set,omitempty"`
	Reset []string            `bson:"reset,omitempty"`
}

type adminClusterSetDoc struct {
	StaleReads      *bool  `bson:"stale_reads,omitempty"`
	HeartbeatMS     *int64 `bson:"heartbeat_ms,omitempty"`
	StepDownMS      *int64 `bson:"step_down_ms,omitempty"`
	FailoverMS      *int64 `bson:"failover_ms,omitempty"`
	DeadMS          *int64 `bson:"dead_ms,omitempty"`
	ProbeIntervalMS *int64 `bson:"probe_interval_ms,omitempty"`
	ProbeTimeoutMS  *int64 `bson:"probe_timeout_ms,omitempty"`
	ProbeFailures   *int32 `bson:"probe_failures,omitempty"`
}

type adminClusterReplyDoc struct {
	Cmd      string                `bson:"cmd"`
	NodeID   string                `bson:"node_id"`
	StateSeq int64                 `bson:"state_seq"`
	Settings []adminSettingsRowDoc `bson:"settings"`
}

type adminSettingsRowDoc struct {
	Key     string `bson:"key"`
	Value   any    `bson:"value"`
	Was     any    `bson:"was"`
	Default any    `bson:"default"`
	Source  string `bson:"source"`
}

type adminClusterSettingsReplyDoc struct {
	Cmd      string                    `bson:"cmd"`
	NodeID   string                    `bson:"node_id"`
	StateSeq int64                     `bson:"state_seq"`
	Settings []adminSettingValueRowDoc `bson:"settings"`
}

type adminSettingValueRowDoc struct {
	Key     string `bson:"key"`
	Value   any    `bson:"value"`
	Default any    `bson:"default"`
	Source  string `bson:"source"`
}

func clusterSettingIndex(key string) int {
	return slices.Index(clusterSettingOrder, key)
}

// normalizedClusterSet merges StaleReads into ClusterSet and validates every setting's name
// and value type.
func normalizedClusterSet(req RingAdminRequest) (map[string]any, error) {
	set := make(map[string]any, len(req.ClusterSet)+1)
	for key, value := range req.ClusterSet {
		if clusterSettingIndex(key) < 0 {
			return nil, Refusal("alter cluster: %s is not a cluster setting, and alter cluster changes %s only. Nothing was changed. %s", echoClipped(key), strings.Join(clusterSettingOrder, ", "), alterClusterFix)
		}
		if err := checkClusterSettingType(key, value); err != nil {
			return nil, err
		}
		set[key] = value
	}
	if req.StaleReads != nil {
		if value, present := set[settingStaleReads]; present && value != *req.StaleReads {
			return nil, Refusal("alter cluster: stale_reads is both %v and %v. Send one value for it", value, *req.StaleReads)
		}
		set[settingStaleReads] = *req.StaleReads
	}
	return set, nil
}

// checkClusterSettingType refuses a value that is not the setting's BSON type.
func checkClusterSettingType(key string, value any) error {
	ok := false
	switch clusterSettingTypes[key] {
	case "bool":
		_, ok = value.(bool)
	case "int32":
		_, ok = value.(int32)
	case "int64":
		_, ok = value.(int64)
	}
	if !ok {
		word := clusterSettingTypes[key]
		return Refusal("alter cluster: %s takes a %s, and this request sends %T. Nothing was changed. %s", key, word, value, alterClusterFix)
	}
	return nil
}

// checkAlterClusterRequest checks a request: set and/or reset, at least one present and
// non-empty, no setting in both, and every setting name and value valid.
func checkAlterClusterRequest(req RingAdminRequest) error {
	if err := adminStray(req, "set reset"); err != nil {
		return err
	}
	set, err := normalizedClusterSet(req)
	if err != nil {
		return err
	}
	if len(set) == 0 && len(req.ClusterReset) == 0 {
		return Refusal("alter cluster: name the setting to change, for example 'alter cluster { stale_reads: on }'. alter cluster changes %s only in this release", strings.Join(clusterSettingOrder, ", "))
	}
	last := -1
	for _, key := range req.ClusterReset {
		index := clusterSettingIndex(key)
		if index < 0 {
			return Refusal("alter cluster: %s is not a cluster setting. Nothing was changed. %s", echoClipped(key), alterClusterFix)
		}
		if index <= last {
			return Refusal("alter cluster: reset names %s out of order or twice; write the names in the order %s", echoClipped(key), strings.Join(clusterSettingOrder, ", "))
		}
		last = index
		if _, both := set[key]; both {
			return Refusal("alter cluster: %s is both set and reset. A setting is given a value or returned to its default, not both. Nothing was changed", echoClipped(key))
		}
	}
	return nil
}

// unpackAlterClusterRequest reads the request member by member, so a key alter_cluster does
// not set, a value of the wrong type and the reset form each get a refusal naming the fix,
// before the strict re-encoding compares the layout.
func unpackAlterClusterRequest(raw []byte) (RingAdminRequest, error) {
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		return RingAdminRequest{}, Refusal("an alter_cluster request is a document with cmd and optionally set and reset: %v", err)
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
			parsed, err := unpackClusterSet(set)
			if err != nil {
				return RingAdminRequest{}, err
			}
			req.ClusterSet = parsed
			if on, present := parsed[settingStaleReads]; present {
				value := on.(bool)
				req.StaleReads = &value
			}
		case "reset":
			reset, err := unpackClusterReset(member)
			if err != nil {
				return RingAdminRequest{}, err
			}
			req.ClusterReset = reset
		default:
			return RingAdminRequest{}, Refusal("alter_cluster takes only set, reset and cmd, and this request also sets %s. Remove %s", echoClipped(key), echoClipped(key))
		}
	}
	return req, nil
}

// unpackClusterSet reads the set document in canonical setting order and refuses a wrong
// value type or an unknown key by name.
func unpackClusterSet(set bson.Raw) (map[string]any, error) {
	settings, err := set.Elements()
	if err != nil {
		return nil, Refusal("alter cluster: set is not a valid document: %v", err)
	}
	parsed := make(map[string]any, len(settings))
	last := -1
	for _, setting := range settings {
		key := setting.Key()
		index := clusterSettingIndex(key)
		if index < 0 {
			return nil, Refusal("alter cluster: %s is not a cluster setting, and alter cluster changes %s only. Nothing was changed. %s", echoClipped(key), strings.Join(clusterSettingOrder, ", "), alterClusterFix)
		}
		if index <= last {
			return nil, Refusal("alter cluster: settings are written in the order %s, and %s is out of order or repeated. Nothing was changed", strings.Join(clusterSettingOrder, ", "), echoClipped(key))
		}
		last = index
		value := setting.Value()
		switch clusterSettingTypes[key] {
		case "bool":
			on, ok := value.BooleanOK()
			if !ok {
				return nil, Refusal("alter cluster: %s takes a boolean (on or off), and this request sends %s. Nothing was changed. %s", key, value.Type, alterClusterFix)
			}
			parsed[key] = on
		case "int32":
			number, ok := value.Int32OK()
			if !ok {
				return nil, Refusal("alter cluster: %s takes an int32, and this request sends %s. Nothing was changed. %s", key, value.Type, alterClusterFix)
			}
			parsed[key] = number
		case "int64":
			number, ok := value.Int64OK()
			if !ok {
				return nil, Refusal("alter cluster: %s takes an int64, and this request sends %s. Nothing was changed. %s", key, value.Type, alterClusterFix)
			}
			parsed[key] = number
		}
	}
	return parsed, nil
}

// unpackClusterReset reads reset: an array of setting names in canonical setting order.
func unpackClusterReset(member bson.RawElement) ([]string, error) {
	array, isArray := member.Value().ArrayOK()
	if !isArray {
		return nil, Refusal("alter cluster: reset is an array of setting names, and this request sends %s. %s", member.Value().Type, alterClusterFix)
	}
	elements, err := array.Elements()
	if err != nil {
		return nil, Refusal("alter cluster: reset is not a valid array: %v", err)
	}
	if len(elements) == 0 {
		return nil, Refusal("alter cluster: reset is empty. Leave reset out when nothing is reset, or name the settings returned to their defaults")
	}
	reset := make([]string, 0, len(elements))
	last := -1
	for index, element := range elements {
		key, isString := element.Value().StringValueOK()
		if !isString {
			return nil, Refusal("alter cluster: reset[%d] is %s and a setting name is text. %s", index, element.Value().Type, alterClusterFix)
		}
		at := clusterSettingIndex(key)
		if at < 0 {
			return nil, Refusal("alter cluster: %s is not a cluster setting. Nothing was changed. %s", echoClipped(key), alterClusterFix)
		}
		if at <= last {
			return nil, Refusal("alter cluster: reset names %s out of order or twice; write the names in the order %s", echoClipped(key), strings.Join(clusterSettingOrder, ", "))
		}
		last = at
		reset = append(reset, key)
	}
	return reset, nil
}

func adminClusterSetDocOf(set map[string]any) *adminClusterSetDoc {
	if len(set) == 0 {
		return nil
	}
	doc := &adminClusterSetDoc{}
	for key, value := range set {
		switch key {
		case settingStaleReads:
			v := value.(bool)
			doc.StaleReads = &v
		case settingHeartbeatMS:
			v := value.(int64)
			doc.HeartbeatMS = &v
		case settingStepDownMS:
			v := value.(int64)
			doc.StepDownMS = &v
		case settingFailoverMS:
			v := value.(int64)
			doc.FailoverMS = &v
		case settingDeadMS:
			v := value.(int64)
			doc.DeadMS = &v
		case settingProbeIntervalMS:
			v := value.(int64)
			doc.ProbeIntervalMS = &v
		case settingProbeTimeoutMS:
			v := value.(int64)
			doc.ProbeTimeoutMS = &v
		case settingProbeFailures:
			v := value.(int32)
			doc.ProbeFailures = &v
		}
	}
	return doc
}

func alterClusterRequestDocOf(req RingAdminRequest) (adminAlterClusterDoc, error) {
	set, err := normalizedClusterSet(req)
	if err != nil {
		return adminAlterClusterDoc{}, err
	}
	return adminAlterClusterDoc{Cmd: req.Cmd, Set: adminClusterSetDocOf(set), Reset: req.ClusterReset}, nil
}

// checkAlterClusterReply checks an alter_cluster reply; zeroRest says no other member is set.
func checkAlterClusterReply(reply RingAdminReply, zeroRest bool) error {
	settings := reply.Settings
	if settings == nil || !zeroRest {
		return Refusal("an alter_cluster reply is node_id, state_seq and settings, and nothing else")
	}
	if err := checkClusterSettingsHeader(settings, "alter_cluster"); err != nil {
		return err
	}
	if len(settings.Rows) != len(clusterSettingOrder) {
		return Refusal("an alter_cluster reply holds %d settings rows, one per cluster setting, and this one holds %d", len(clusterSettingOrder), len(settings.Rows))
	}
	for i, row := range settings.Rows {
		if row.Key != clusterSettingOrder[i] {
			return Refusal("an alter_cluster reply has settings row %d for %q, and that row is %q", i, row.Key, clusterSettingOrder[i])
		}
		if err := checkClusterSettingType(row.Key, row.Value); err != nil {
			return Refusal("an alter_cluster reply row for %q carries value of type %T, and it carries the setting's own BSON type", row.Key, row.Value)
		}
		if err := checkClusterSettingType(row.Key, row.Default); err != nil {
			return Refusal("an alter_cluster reply row for %q carries default of type %T, and it carries the setting's own BSON type", row.Key, row.Default)
		}
		if err := checkClusterSettingType(row.Key, row.Was); err != nil {
			return Refusal("an alter_cluster reply row for %q carries was of type %T, and it carries the setting's own BSON type", row.Key, row.Was)
		}
		if row.Value != row.Default {
			if row.Source != settingSourceSet {
				return Refusal("an alter_cluster reply row for %q has source %q, and it is %q when the value differs from the default", row.Key, row.Source, settingSourceSet)
			}
		} else if row.Source != settingSourceDefault {
			return Refusal("an alter_cluster reply row for %q has source %q, and it is %q when the value equals the default", row.Key, row.Source, settingSourceDefault)
		}
	}
	return nil
}

// checkShowClusterSettingsReply checks a show_cluster_settings reply, whose rows have no was.
func checkShowClusterSettingsReply(reply RingAdminReply, zeroRest bool) error {
	settings := reply.Settings
	if settings == nil || !zeroRest {
		return Refusal("a show_cluster_settings reply is node_id, state_seq and settings, and nothing else")
	}
	if err := checkClusterSettingsHeader(settings, "show_cluster_settings"); err != nil {
		return err
	}
	if len(settings.Rows) != len(clusterSettingOrder) {
		return Refusal("a show_cluster_settings reply holds %d settings rows, one per cluster setting, and this one holds %d", len(clusterSettingOrder), len(settings.Rows))
	}
	for i, row := range settings.Rows {
		if row.Key != clusterSettingOrder[i] {
			return Refusal("a show_cluster_settings reply has settings row %d for %q, and that row is %q", i, row.Key, clusterSettingOrder[i])
		}
		if row.Was != nil {
			return Refusal("a show_cluster_settings reply row for %q carries was, which only alter_cluster answers with", row.Key)
		}
		if err := checkClusterSettingType(row.Key, row.Value); err != nil {
			return Refusal("a show_cluster_settings reply row for %q carries value of type %T, and it carries the setting's own BSON type", row.Key, row.Value)
		}
		if err := checkClusterSettingType(row.Key, row.Default); err != nil {
			return Refusal("a show_cluster_settings reply row for %q carries default of type %T, and it carries the setting's own BSON type", row.Key, row.Default)
		}
		if row.Value != row.Default {
			if row.Source != settingSourceSet {
				return Refusal("a show_cluster_settings reply row for %q has source %q, and it is %q when the value differs from the default", row.Key, row.Source, settingSourceSet)
			}
		} else if row.Source != settingSourceDefault {
			return Refusal("a show_cluster_settings reply row for %q has source %q, and it is %q when the value equals the default", row.Key, row.Source, settingSourceDefault)
		}
	}
	return nil
}

func checkClusterSettingsHeader(settings *RingAdminSettings, cmd string) error {
	if len(settings.NodeID) == 0 || len(settings.NodeID) > MaxName || !utf8.ValidString(settings.NodeID) {
		return Refusal("a %s reply has a node_id of %d bytes (or not valid UTF-8) and it is 1 to %d bytes of UTF-8", cmd, len(settings.NodeID), MaxName)
	}
	if settings.StateSeq < 1 {
		return Refusal("a %s reply has state_seq %d and it is 1 or more", cmd, settings.StateSeq)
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

func showClusterSettingsReplyDocOf(settings *RingAdminSettings) adminClusterSettingsReplyDoc {
	rows := make([]adminSettingValueRowDoc, 0, len(settings.Rows))
	for _, row := range settings.Rows {
		rows = append(rows, adminSettingValueRowDoc{Key: row.Key, Value: row.Value, Default: row.Default, Source: row.Source})
	}
	return adminClusterSettingsReplyDoc{Cmd: AdminShowClusterSettings, NodeID: settings.NodeID, StateSeq: settings.StateSeq, Settings: rows}
}

func unpackAlterClusterReply(raw []byte) (RingAdminReply, error) {
	var doc adminClusterReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, Refusal("an alter_cluster reply is a document with cmd, node_id, state_seq and settings, in that order: %v", err)
	}
	rows := make([]RingAdminSetting, 0, len(doc.Settings))
	for _, row := range doc.Settings {
		rows = append(rows, RingAdminSetting{Key: row.Key, Value: row.Value, Was: row.Was, Default: row.Default, Source: row.Source})
	}
	return RingAdminReply{Cmd: AdminAlterCluster, Settings: &RingAdminSettings{NodeID: doc.NodeID, StateSeq: doc.StateSeq, Rows: rows}}, nil
}

func unpackShowClusterSettingsReply(raw []byte) (RingAdminReply, error) {
	var doc adminClusterSettingsReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, Refusal("a show_cluster_settings reply is a document with cmd, node_id, state_seq and settings, in that order: %v", err)
	}
	rows := make([]RingAdminSetting, 0, len(doc.Settings))
	for _, row := range doc.Settings {
		rows = append(rows, RingAdminSetting{Key: row.Key, Value: row.Value, Default: row.Default, Source: row.Source})
	}
	return RingAdminReply{Cmd: AdminShowClusterSettings, Settings: &RingAdminSettings{NodeID: doc.NodeID, StateSeq: doc.StateSeq, Rows: rows}}, nil
}
