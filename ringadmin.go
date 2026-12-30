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
	"bytes"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// This file is the codec of RING_ADMIN (entry-ring-admin-wire.md): BSON commands that
// create, describe and list databases and buckets, and their reply. Both directions are strict
// like ringlist.go: the size is checked before the document is read, and a body is accepted
// only if it re-encodes to the same bytes.

// The cmd values of a RING_ADMIN request.
const (
	// AdminCreateDatabase creates a database.
	AdminCreateDatabase = "create_database"
	// AdminCreateBucket creates a bucket in a database.
	AdminCreateBucket = "create_bucket"
	// AdminAlterBucket adds and drops fields of a bucket.
	AdminAlterBucket = "alter_bucket"
	// AdminDropBucket drops a bucket and its documents.
	AdminDropBucket = "drop_bucket"
	// AdminDescribeBucket returns a bucket's declaration in force.
	AdminDescribeBucket = "describe_bucket"
	// AdminShowBuckets returns one page of a database's buckets.
	AdminShowBuckets = "show_buckets"
	// AdminShowDatabases returns one page of the databases the session may see.
	AdminShowDatabases = "show_databases"
	// AdminAlterDatabase raises a database's replication factor, or makes a buffered database durable.
	AdminAlterDatabase = "alter_database"
	// AdminSyncDatabase makes every write acknowledged to a database durable on every node.
	AdminSyncDatabase = "sync_database"
	// AdminDropDatabase drops a database with every bucket, document and store in it. The request
	// repeats the name as confirm, and a driver sends it once: after an unknown outcome a repeat
	// could meet a new database of the same name.
	AdminDropDatabase = "drop_database"
	// AdminCreateGlobalIndex declares an index over 1 to 8 buckets and indexes the documents they hold.
	AdminCreateGlobalIndex = "create_global_index"
	// AdminDescribeDatabase returns a database's id and replication factor and one page of its buckets.
	AdminDescribeDatabase = "describe_database"
	// AdminDescribeNode returns the facts of the node that answers: id, build, uptime, cluster
	// size, epoch, leader, default replication factor, serving state and, when it can be read, the host.
	AdminDescribeNode = "describe_node"
)

const (
	// ringAdminSmallBody bounds every command but create_bucket: names, a limit and a cursor.
	ringAdminSmallBody = 8 << 10
	// ringAdminCreateBody bounds a create_bucket and an alter_bucket: 999 fields of two 255-byte strings fit in 1 MiB.
	ringAdminCreateBody = 1 << 20
	// ringAdminDepth is the document, the indexes array, one index, its components array and one component.
	ringAdminDepth = 5
	// ringAdminReplyDepth is one more: a show_users reply is the document, the users array, a user document, its
	// roles array and a grant document.
	ringAdminReplyDepth = 5
	// ringMaxFieldWord bounds a field name and a type word: the declaration stores each behind a one-byte length.
	ringMaxFieldWord = 255
	// ringMaxAdminListed bounds the buckets of one show_buckets page (the page limit ceiling).
	ringMaxAdminListed = MaxPageLimit
	// ringMaxAdminState bounds a declaration state word.
	ringMaxAdminState = 32
)

// adminScalarWords are the canonical scalar type words, and vector. The
// (n) form of vector is not listed: baseWord reads it.
var adminScalarWords = []string{"string", "int32", "int", "double", "decimal", "number", "bool", "datetime", "bsontimestamp",
	"binary", "vector", "uuid", "objectid", "object", "array", "regex", "null", "any"}

// adminStoreWords are the store words of conventions 17, spelled exactly.
var adminStoreWords = []string{"fifoStore", "lifoStore", "hashStore", "btreeStore", "heapStore", "blobStore"}

// adminSynonyms are the words the server accepts besides the canonical one. The
// catalog records one spelling, so the wire refuses them and names the canonical word.
var adminSynonyms = map[string]string{
	"integer": "int", "int64": "int", "float": "double", "boolean": "bool", "date": "datetime", "timestamp": "datetime",
}

// RingAdminField is one declared field of a create_bucket: a name and a canonical type word.
type RingAdminField struct {
	Name, Type string
	// Index is "indexed", "unique", or "" for a field with no index.
	Index string
	// Of is "<Bucket>" or "<Database>.<Bucket>" for a field declared of another bucket's
	// ids; empty for none.
	Of string
}

// RingAdminRequest is a RING_ADMIN body. Which members are set depends on Cmd: create_database
// takes Name and RF; create_bucket takes Database, Name and Fields; describe_bucket takes
// Database and Bucket; alter_bucket takes Database, Bucket, Add and Drop; show_buckets and describe_database take Database, Limit and Cursor;
// show_databases takes Limit and Cursor. A member the command does not take must be zero.
type RingAdminRequest struct {
	// Cmd is one of the Admin constants.
	Cmd string
	// Database names the database of every command but create_database.
	Database string
	// Name is the database to create (create_database) or the bucket to create (create_bucket).
	Name string
	// Bucket is the bucket to describe.
	Bucket string
	// RF is the replication factor of a new database; nil leaves it out and asks for 1.
	RF *int32
	// Storage is the storage word of a new database, "disk" or "memory"; "" means disk. Only
	// create_database takes it.
	Storage string
	// Durability is the durability word of a new database, "durable" or "buffered"; "" means
	// durable. Only create_database takes it.
	Durability string
	// Encryption asks for a new database whose stored values are sealed under a key of its own.
	// Only create_database takes it, and false leaves it out.
	Encryption bool
	// Fields are the declared fields of a new bucket, without the implicit _id_. Non-nil
	// (possibly empty) for create_bucket, nil for the other commands.
	Fields []RingAdminField
	// Aggregates are the maintained aggregates of the new bucket's store fields; only
	// create_bucket takes it and it is left off the wire when empty.
	Aggregates []AggregateDecl
	// Indexes are the ordered indexes a create_bucket declares or an alter_bucket adds. AddIndex names
	// declared fields an alter_bucket starts to index. DropIndexes names what an alter_bucket stops
	// indexing: an ordered index by its name, or a declared field, whose values stay. Each is left off
	// the wire when empty.
	Indexes     []RingAdminIndex
	AddIndex    []RingAdminFieldIndex
	DropIndexes []string
	// Add and Drop are the fields an alter_bucket adds, with their canonical type words, and
	// the names of the fields it drops. Both are non-nil (possibly empty) for alter_bucket,
	// and both are nil for every other command. An alter changes at least one thing.
	Add  []RingAdminField
	Drop []string
	// Kinds are the buckets a create_global_index spans, each with its fields; nil for every other command.
	Kinds []RingAdminIndexKind
	// ExpireField is the datetime field a create_bucket expires its documents at, or the one an
	// alter_bucket sets (`set expire at`); ExpirePaths names, per fifoStore or lifoStore field of a
	// create_bucket, the element path of its datetime; DropExpire is an alter_bucket's
	// `drop expire at`. All three are zero for every other command, and an alter sets at most one
	// of ExpireField and DropExpire (EXPIRE_TWICE).
	ExpireField string
	ExpirePaths map[string]string
	DropExpire  bool
	// Slot is the slot a seeding command names: required by seeding_retry and seeding_forget,
	// optional (with Database) for seeding_status, absent for every other command.
	Slot *int32
	// Anyway is the owner's override of seeding_forget: it forgets a retired record although no
	// other member attests a copy, so this node may hold the only one. Only seeding_forget takes
	// it, and it is left off the wire when false.
	Anyway bool
	// ExpectBucketID, when not zero, is the id of the bucket a drop_bucket means: a bucket under
	// that name with another id is refused and left alone.
	ExpectBucketID uint64
	// Confirm is the name a drop repeats: it must equal Bucket for a drop_bucket and Database for a
	// drop_database, byte for byte. Only the two take it; the codec writes it right after the name
	// it repeats and refuses a request whose Confirm is empty or another name.
	Confirm string
	// Limit is the page size of a listing; nil leaves it out and asks for the default.
	Limit *int32
	// Cursor is the opaque resume point of the previous page of the same listing.
	Cursor []byte
	// NodeID, DataAddr and Witness are the members of the membership commands: join takes all
	// three, replace_node takes NodeID and, in the form a join token replaced, DataAddr, join_token
	// takes Witness, the rest take NodeID only. They are zero for every other command.
	NodeID, DataAddr string
	Witness          bool
	// AcceptLoss is the accept_loss of replace_node and remove_node (the CLI's --accept-loss): act on
	// the node even though it held the only copy of some pairs, whose documents are then lost. Only
	// those two take it, and it is left off the wire when false.
	AcceptLoss bool
	// KeyID is the key_id of join and replace_node (the CLI's --key-id): the key id the node printed
	// on its start-up line. It is left off the wire when empty; the v1.2 server's leader refuses a
	// join or a replace without it and names the fix.
	KeyID string
	// User carries the members of the seven user commands (create_user, alter_user, drop_user,
	// grant_role, revoke_role, show_users, describe_user); show_users takes none, and every other
	// command sets none.
	User *RingUserRequest
	// To is the cluster version a finalize moves to (1 to 255); zero for every other command.
	To int32
	// Snapshot is the 16-byte session id of dump_keepalive and dump_close; nil for every other command.
	Snapshot []byte
	// Databases names the databases a dump_open covers, 1 to 256 and none twice; nil is every
	// database the session can read, and is what every other command sends.
	Databases []string
	// StaleReads is the value alter_cluster sets stale_reads to (its set document); nil for every other
	// command. It is also carried in ClusterSet when the request is decoded.
	StaleReads *bool
	// ClusterSet is the settings alter_cluster sets: bool for stale_reads, int32 for probe_failures
	// and int64 for the durations. Nil for every other command.
	ClusterSet map[string]any
	// ClusterReset names the settings alter_cluster returns to their defaults, in the canonical
	// order of the reply's rows. Nil for every other command.
	ClusterReset []string
	// Cancel asks leave to cancel a departure already started; it is left off the wire when
	// false and is false for every other command.
	Cancel bool
	// TTLSeconds, List and Revoke are join_token's: TTLSeconds is the lifetime of a new token (0 takes
	// the server's default), List reads the tokens instead of making one, and Revoke is the id of an
	// unused token to cancel. At most one of a new token, List and Revoke is asked for.
	TTLSeconds int64
	List       bool
	Revoke     string
}

// The wire documents. Member order is the spec's table and is the canonical layout.
type adminCreateDatabaseDoc struct {
	Cmd  string `bson:"cmd"`
	Name string `bson:"name"`
	RF   *int32 `bson:"rf,omitempty"`
	// Storage is left out for a disk database, so a client that names no storage sends the
	// document every earlier build sent.
	Storage string `bson:"storage,omitempty"`
	// Durability is left out for a durable database, for the same reason.
	Durability string `bson:"durability,omitempty"`
	// Encryption is left out for a database that is not encrypted, for the same reason.
	Encryption bool `bson:"encryption,omitempty"`
}

type adminFieldDoc struct {
	Name string `bson:"name"`
	Type string `bson:"type"`
	// Index and Of are left out for a field with no index and no reference, so a create without
	// them encodes as it always did.
	Index string `bson:"index,omitempty"`
	Of    string `bson:"of,omitempty"`
}

type adminAggregateDoc struct {
	Store string `bson:"store"`
	Kind  string `bson:"kind"`
	Field string `bson:"field,omitempty"`
	By    string `bson:"by,omitempty"`
}

type adminCreateBucketDoc struct {
	Cmd        string              `bson:"cmd"`
	Database   string              `bson:"database"`
	Name       string              `bson:"name"`
	Fields     []adminFieldDoc     `bson:"fields"`
	Indexes    []adminIndexDoc     `bson:"indexes,omitempty"`
	Aggregates []adminAggregateDoc `bson:"aggregates,omitempty"`
	// The expiry members are left out when the bucket declares none, so a create that names no
	// expiry is the document every earlier build sent. Paths are sorted by field name.
	ExpireField string               `bson:"expire_field,omitempty"`
	ExpirePaths []adminExpirePathDoc `bson:"expire_paths,omitempty"`
}

type adminExpirePathDoc struct {
	Field string `bson:"field"`
	Path  string `bson:"path"`
}

type adminAlterDoc struct {
	Cmd      string          `bson:"cmd"`
	Database string          `bson:"database"`
	Bucket   string          `bson:"bucket"`
	Add      []adminFieldDoc `bson:"add"`
	Drop     []string        `bson:"drop"`
	// Left out unless the alter adds an ordered index, or drops an index of either kind.
	Indexes     []adminIndexDoc `bson:"indexes,omitempty"`
	DropIndexes []string        `bson:"drop_indexes,omitempty"`
	// Left out unless the alter changes expiry.
	ExpireField string `bson:"expire_field,omitempty"`
	DropExpire  bool   `bson:"drop_expire,omitempty"`
	// Left out unless the alter indexes a declared field.
	AddIndex []adminFieldIndexDoc `bson:"add_index,omitempty"`
}

type adminAlterDatabaseDoc struct {
	Cmd      string `bson:"cmd"`
	Database string `bson:"database"`
	// RF and Durability are exclusive: one alter changes one of them, and the one it does not
	// change is left out.
	RF         *int32 `bson:"rf,omitempty"`
	Durability string `bson:"durability,omitempty"`
}

type adminSyncDatabaseDoc struct {
	Cmd      string `bson:"cmd"`
	Database string `bson:"database"`
}

type adminDescribeDoc struct {
	Cmd      string `bson:"cmd"`
	Database string `bson:"database"`
	Bucket   string `bson:"bucket"`
}

type adminDropDoc struct {
	Cmd            string `bson:"cmd"`
	Database       string `bson:"database"`
	Bucket         string `bson:"bucket"`
	Confirm        string `bson:"confirm"`
	ExpectBucketID string `bson:"expect_bucket_id,omitempty"`
}

type adminDropDatabaseDoc struct {
	Cmd      string `bson:"cmd"`
	Database string `bson:"database"`
	Confirm  string `bson:"confirm"`
}

type adminShowDoc struct {
	Cmd      string `bson:"cmd"`
	Database string `bson:"database"`
	Limit    *int32 `bson:"limit,omitempty"`
	Cursor   []byte `bson:"cursor,omitempty"`
}

type adminShowDatabasesDoc struct {
	Cmd    string `bson:"cmd"`
	Limit  *int32 `bson:"limit,omitempty"`
	Cursor []byte `bson:"cursor,omitempty"`
}

// adminCommandCheck is one cmd a RING_ADMIN request takes and the check of its members.
type adminCommandCheck struct {
	cmd   string
	check func(RingAdminRequest) error
}

// adminCommandChecks is every cmd a RING_ADMIN request takes, with the check of each, in the
// order the refusals name them. It is the one source of truth: checkRingAdmin accepts exactly
// these commands, and AdminCommands and adminCommands read it, so a table that must cover every
// command (a codec oracle's rows, a driver's dispatch) cannot be silently incomplete.
var adminCommandChecks = []adminCommandCheck{
	{AdminCreateDatabase, checkAdminCreateDatabase},
	{AdminCreateBucket, checkAdminCreateBucket},
	{AdminAlterBucket, checkAdminAlterBucket},
	{AdminDropBucket, checkAdminDropBucket},
	{AdminDescribeBucket, checkAdminDescribeBucket},
	{AdminShowBuckets, checkAdminShowBuckets},
	{AdminShowDatabases, checkAdminShowDatabases},
	{AdminDescribeDatabase, checkAdminDescribeDatabase},
	{AdminDescribeNode, checkAdminDescribeNode},
	{AdminAlterDatabase, checkAdminAlterDatabase},
	{AdminSeedingStatus, checkSeedingRequest},
	{AdminSeedingRetry, checkSeedingRequest},
	{AdminSeedingForget, checkSeedingRequest},
	{AdminUpgradeStatus, checkUpgradeRequest},
	{AdminFinalize, checkUpgradeRequest},
	{AdminAlterCluster, checkAlterClusterRequest},
	{AdminShowClusterSettings, checkAdminNoMembers},
	{AdminShowMembers, checkAdminNoMembers},
	{AdminJoin, checkMembershipRequest},
	{AdminPromote, checkMembershipRequest},
	{AdminLeave, checkMembershipRequest},
	{AdminRemoveNode, checkMembershipRequest},
	{AdminReplaceNode, checkMembershipRequest},
	{AdminJoinToken, checkMembershipRequest},
	{AdminCreateUser, checkUserRequest},
	{AdminAlterUser, checkUserRequest},
	{AdminDropUser, checkUserRequest},
	{AdminGrantRole, checkUserRequest},
	{AdminRevokeRole, checkUserRequest},
	{AdminShowUsers, checkUserRequest},
	{AdminDescribeUser, checkUserRequest},
	{AdminSyncDatabase, checkAdminSyncDatabase},
	{AdminDropDatabase, checkAdminDropDatabase},
	{AdminDumpOpen, checkDumpOpenRequest},
	{AdminDumpKeepalive, checkDumpSnapshotRequest},
	{AdminDumpClose, checkDumpSnapshotRequest},
	{AdminCreateGlobalIndex, checkAdminCreateGlobalIndex},
}

// adminCommands lists the cmd values, for the refusal that names them.
var adminCommands = func() string {
	commands := AdminCommands()
	return strings.Join(commands[:len(commands)-1], ", ") + " or " + commands[len(commands)-1]
}()

// AdminCommands returns the cmd values a RING_ADMIN request takes, in the order the refusals
// name them. A table that must cover every command (a codec oracle's rows, a driver's dispatch)
// reads this instead of copying the list, so a command added to the wire cannot leave such a
// table silently incomplete. It is a copy: a caller cannot change the wire's list.
func AdminCommands() []string {
	commands := make([]string, 0, len(adminCommandChecks))
	for _, command := range adminCommandChecks {
		commands = append(commands, command.cmd)
	}
	return commands
}

// checkAdminName refuses a name that is empty, over 1021 bytes, not UTF-8 or holding a
// control character. member is the request member that carried it.
func checkAdminName(cmd, member, name string) error {
	if len(name) == 0 || len(name) > MaxName {
		return Refusal("%s: %s is %d bytes and a name is 1 to %d. Send the name 'show databases' or 'show buckets' lists, or the one to create", cmd, member, len(name), MaxName)
	}
	if !utf8.ValidString(name) {
		return Refusal("%s: %s is not valid UTF-8. Send the name as UTF-8 text", cmd, member)
	}
	if at := strings.IndexFunc(name, unicode.IsControl); at >= 0 {
		return Refusal("%s: %s has a control character at byte %d, which no name may hold. Send a name of printable characters", cmd, member, at)
	}
	return nil
}

// checkAdminTypeWord refuses a type word the declaration does not record, naming the
// canonical word to send instead.
func checkAdminTypeWord(cmd string, index int, field RingAdminField) error {
	for _, word := range adminScalarWords {
		if field.Type == word {
			return nil
		}
	}
	for _, word := range adminStoreWords {
		if field.Type == word {
			return nil
		}
	}
	if base, _, ok := baseWord(field.Type); base == vectorWord {
		if ok {
			return nil
		}
		return vectorWordRefusal(cmd, index, field)
	}
	if canonical, ok := adminSynonyms[field.Type]; ok {
		return Refusal("%s: field %d (%s) has type %q, a synonym; the catalog records one spelling. Send the canonical word %q", cmd, index, field.Name, field.Type, canonical)
	}
	for _, word := range append(append([]string(nil), adminScalarWords...), adminStoreWords...) {
		if strings.EqualFold(field.Type, word) {
			return Refusal("%s: field %d (%s) has type %q, spelled wrongly. Send %q exactly", cmd, index, field.Name, field.Type, word)
		}
	}
	for _, plain := range []string{"array", "object"} {
		if strings.HasPrefix(field.Type, plain) {
			return Refusal("%s: field %d (%s) has type %q, a parameterized form this build does not take. Send the plain word %q", cmd, index, field.Name, field.Type, plain)
		}
	}
	return Refusal("%s: field %d (%s) has type %q, which is not a type word. Send one of %s or one of %s",
		cmd, index, field.Name, field.Type, strings.Join(adminScalarWords, ", "), strings.Join(adminStoreWords, ", "))
}

func checkAdminFields(fields []RingAdminField) error {
	if fields == nil {
		return Refusal("create_bucket: fields is missing. Send fields as an array of {name, type}, empty for a bucket with no fields")
	}
	if len(fields) > MaxUserFields {
		return Refusal("create_bucket: fields holds %d entries and a bucket declares at most %d. Send fewer fields, or split the entity into two buckets", len(fields), MaxUserFields)
	}
	return checkAdminFieldList(AdminCreateBucket, fields)
}

// checkAdminFieldList bounds the name and the type word of each field of a command.
func checkAdminFieldList(cmd string, fields []RingAdminField) error {
	for i, field := range fields {
		if len(field.Name) == 0 || len(field.Name) > ringMaxFieldWord {
			return Refusal("%s: field %d has a name of %d bytes and a field name is 1 to %d. Send a name in that range", cmd, i, len(field.Name), ringMaxFieldWord)
		}
		if !utf8.ValidString(field.Name) || strings.IndexFunc(field.Name, unicode.IsControl) >= 0 {
			return Refusal("%s: field %d has a name that is not printable UTF-8. Send a name of printable characters", cmd, i)
		}
		if err := checkAdminTypeWord(cmd, i, field); err != nil {
			return err
		}
		if err := checkAdminIndexWord(cmd, field); err != nil {
			return err
		}
		if err := checkAdminOf(cmd, i, field); err != nil {
			return err
		}
	}
	return nil
}

// checkAdminOf bounds the target a field is declared of: one bucket name, or a database
// name, a dot and a bucket name.
func checkAdminOf(cmd string, index int, field RingAdminField) error {
	if field.Of == "" {
		return nil
	}
	database, bucket, qualified := strings.Cut(field.Of, ".")
	if !qualified {
		bucket = database
	}
	if bucket == "" || (qualified && database == "") || strings.Contains(bucket, ".") || len(field.Of) > 2*MaxName+1 {
		return Refusal("%s: field %d (%s) is declared of %q, which is not a bucket. Send of as \"<Bucket>\" or \"<Database>.<Bucket>\"", cmd, index, field.Name, field.Of)
	}
	return nil
}

// checkAdminAlter bounds an alter_bucket's two lists: both present, neither longer than a
// table, at least one entry between them, and every dropped name a field name.
func checkAdminAlter(req RingAdminRequest) error {
	if req.Add == nil || req.Drop == nil {
		return Refusal("alter_bucket: add and drop are both required. Send add as an array of {name, type} and drop as an array of field names, either empty")
	}
	if req.ExpireField != "" && req.DropExpire {
		return Refusal("EXPIRE_TWICE: alter_bucket sets expire_field and drop_expire together, and one alter changes the expiry once. Send 'alter bucket <name> in <db> { set expire at <Field> }' or 'alter bucket <name> in <db> { drop expire at }', not both")
	}
	if len(req.Add) == 0 && len(req.Drop) == 0 && req.ExpireField == "" && !req.DropExpire && len(req.Indexes) == 0 && len(req.AddIndex) == 0 && len(req.DropIndexes) == 0 {
		return Refusal("alter_bucket: add and drop are both empty, so there is nothing to change. Send a field to add as {name, type}, or the name of a field to drop, or expire_field or drop_expire to change the expiry, or add_index or drop_indexes to change which fields are indexed, or indexes to declare an ordered index")
	}
	if len(req.Add) > MaxUserFields || len(req.Drop) > MaxUserFields {
		return Refusal("alter_bucket: add holds %d entries and drop %d, and a bucket declares at most %d fields. Send fewer, or split the change into two alters", len(req.Add), len(req.Drop), MaxUserFields)
	}
	if err := checkAdminFieldList(AdminAlterBucket, req.Add); err != nil {
		return err
	}
	if err := checkAdminIndexes(AdminAlterBucket, req.Indexes, req.DropIndexes); err != nil {
		return err
	}
	if err := checkAdminFieldNames("drop", req.Drop); err != nil {
		return err
	}
	return checkAdminAddIndex(req.AddIndex)
}

// checkAdminFieldNames bounds the declared fields one member of an alter_bucket names.
func checkAdminFieldNames(member string, names []string) error {
	for i, name := range names {
		if len(name) == 0 || len(name) > ringMaxFieldWord {
			return Refusal("alter_bucket: %s %d is a name of %d bytes and a field name is 1 to %d. Send a name that describe bucket lists", member, i, len(name), ringMaxFieldWord)
		}
		if !utf8.ValidString(name) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return Refusal("alter_bucket: %s %d is not printable UTF-8. Send a name that describe bucket lists", member, i)
		}
	}
	return nil
}

// adminStray lists the members a command does not take that the request set.
func adminStray(req RingAdminRequest, takes string) error {
	if req.User != nil && !isUserCmd(req.Cmd) {
		return Refusal("%s takes no user member (name, expect_seq, expect_drop_seq, credential, enabled, roles, role, db), which only the user commands take. Remove them", req.Cmd)
	}
	if !isMembershipCmd(req.Cmd) {
		for member, set := range map[string]bool{"node_id": req.NodeID != "", "data_addr": req.DataAddr != "", "witness": req.Witness, "accept_loss": req.AcceptLoss, "key_id": req.KeyID != "", "cancel": req.Cancel,
			"ttl_seconds": req.TTLSeconds != 0, "list": req.List, "revoke": req.Revoke != ""} {
			if set {
				return Refusal("%s takes no %s, which only the membership commands take. Remove %s", req.Cmd, member, member)
			}
		}
	}
	set := map[string]bool{
		"database": req.Database != "", "name": req.Name != "", "bucket": req.Bucket != "", "rf": req.RF != nil, "storage": req.Storage != "", "durability": req.Durability != "", "encryption": req.Encryption,
		"fields": req.Fields != nil, "indexes": len(req.Indexes) > 0, "drop_indexes": len(req.DropIndexes) > 0, "add_index": len(req.AddIndex) > 0, "aggregates": len(req.Aggregates) > 0, "limit": req.Limit != nil, "cursor": len(req.Cursor) != 0,
		"expire_field": req.ExpireField != "", "expire_paths": req.ExpirePaths != nil, "drop_expire": req.DropExpire,
		"add": req.Add != nil, "drop": req.Drop != nil, "expect_bucket_id": req.ExpectBucketID != 0, "confirm": req.Confirm != "", "slot": req.Slot != nil, "anyway": req.Anyway, "to": req.To != 0,
		"snapshot": req.Snapshot != nil, "databases": req.Databases != nil, "set": req.StaleReads != nil || len(req.ClusterSet) > 0, "reset": len(req.ClusterReset) > 0, "kinds": req.Kinds != nil,
	}
	for _, member := range []string{"database", "name", "bucket", "rf", "storage", "durability", "encryption", "fields", "indexes", "drop_indexes", "aggregates", "add", "drop", "add_index", "expire_field", "expire_paths", "drop_expire", "slot", "anyway", "to", "limit", "cursor", "expect_bucket_id", "confirm", "snapshot", "databases", "set", "reset", "kinds"} {
		if set[member] && adminExpireMemberOf(req.Cmd, member) {
			continue // create_bucket and alter_bucket take these; their own checks name which
		}
		if set[member] && takes == "" {
			return Refusal("%s takes no member besides cmd, and this request also sets %s. Remove %s", req.Cmd, member, member)
		}
		if set[member] && !strings.Contains(" "+takes+" ", " "+member+" ") {
			return Refusal("%s takes only %s and cmd, and this request also sets %s. Remove %s", req.Cmd, takes, member, member)
		}
	}
	return nil
}

func checkRingAdmin(req RingAdminRequest) error {
	for _, command := range adminCommandChecks {
		if req.Cmd == command.cmd {
			return command.check(req)
		}
	}
	return Refusal("cmd %q is not an admin command. Send one of %s", req.Cmd, adminCommands)
}

func checkAdminCreateDatabase(req RingAdminRequest) error {
	if err := adminStray(req, "name rf storage durability encryption"); err != nil {
		return err
	}
	if req.Durability != "" && req.Durability != AdminDurabilityDurable && req.Durability != AdminDurabilityBuffered {
		return Refusal("create_database: durability is %q and a durability is durable or buffered. Leave durability out for durable.", req.Durability)
	}
	if req.Storage != "" && req.Storage != AdminStorageDisk && req.Storage != AdminStorageMemory {
		return Refusal("create_database: storage is %q and a storage value is disk or memory. Leave storage out for disk", req.Storage)
	}
	if err := checkAdminName(req.Cmd, "name", req.Name); err != nil {
		return err
	}
	if req.RF != nil && *req.RF < 1 {
		return Refusal("create_database: rf is %d and a replication factor is 1 or more. Leave rf out for 1", *req.RF)
	}
	return nil
}

func checkAdminCreateBucket(req RingAdminRequest) error {
	if err := adminStray(req, "database name fields indexes aggregates"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "name", req.Name); err != nil {
		return err
	}
	if err := checkAdminIndexes(req.Cmd, req.Indexes, nil); err != nil {
		return err
	}
	return checkAdminFields(req.Fields)
}

func checkAdminAlterBucket(req RingAdminRequest) error {
	if err := adminStray(req, "database bucket add drop indexes drop_indexes add_index"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "bucket", req.Bucket); err != nil {
		return err
	}
	return checkAdminAlter(req)
}

func checkAdminDescribeBucket(req RingAdminRequest) error {
	return checkAdminBucketMembers(req, "database bucket")
}

func checkAdminDropBucket(req RingAdminRequest) error {
	if err := checkAdminBucketMembers(req, "database bucket confirm expect_bucket_id"); err != nil {
		return err
	}
	return checkDropConfirm(req.Cmd, "bucket", req.Bucket, req.Confirm)
}

// checkAdminDropDatabase holds the shape of drop_database: the database, its name again as
// confirm, and nothing else.
func checkAdminDropDatabase(req RingAdminRequest) error {
	if err := adminStray(req, "database confirm"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	return checkDropConfirm(req.Cmd, "database", req.Database, req.Confirm)
}

// dropConfirmEcho is how a refusal prints the confirm it received: ASCII-escaped so two
// names that look alike on a screen print differently, and cut to 64 bytes on a rune
// boundary with its full length after it, because a confirm is bounded by the request body
// and not by the name limit.
func dropConfirmEcho(confirm string) string {
	const echoed = 64
	if len(confirm) <= echoed {
		return strconv.QuoteToASCII(confirm)
	}
	cut := echoed
	for cut > 0 && !utf8.RuneStart(confirm[cut]) {
		cut--
	}
	return strconv.QuoteToASCII(confirm[:cut]) + "... (" + strconv.Itoa(len(confirm)) + " bytes)"
}

// checkDropConfirm refuses a drop whose confirm is empty or is not the name it drops, byte for
// byte; what is the member that name is in, "bucket" or "database". It runs in the codec so no
// serve path can skip it, and before any grant is asked about, so the refusal reveals nothing
// about the database.
func checkDropConfirm(cmd, what, name, confirm string) error {
	quoted := strconv.QuoteToASCII(name)
	if confirm == "" {
		return Refusal("%s: confirm is missing. A drop repeats the name it drops: send confirm %s along with %s %s. Nothing was dropped", cmd, quoted, what, quoted)
	}
	if confirm != name {
		return Refusal("%s: confirm is %s and the %s is %s; send confirm %s to drop it, or check that %s is the %s you mean. Nothing was dropped",
			cmd, dropConfirmEcho(confirm), what, quoted, quoted, quoted, what)
	}
	return nil
}

func checkAdminBucketMembers(req RingAdminRequest, takes string) error {
	if err := adminStray(req, takes); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	return checkAdminName(req.Cmd, "bucket", req.Bucket)
}

func checkAdminShowBuckets(req RingAdminRequest) error {
	if err := adminStray(req, "database limit cursor"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	if req.Limit != nil && *req.Limit < 0 {
		return Refusal("show_buckets: limit is %d and a page holds 1 or more. Leave limit out for the default of %d", *req.Limit, DefaultPageLimit)
	}
	if len(req.Cursor) > MaxAfter {
		return Refusal("show_buckets: cursor is %d bytes and at most %d are taken. Send the cursor of the previous reply unchanged", len(req.Cursor), MaxAfter)
	}
	return nil
}

func checkAdminShowDatabases(req RingAdminRequest) error {
	if err := adminStray(req, "limit cursor"); err != nil {
		return err
	}
	if req.Limit != nil && *req.Limit < 0 {
		return Refusal("show_databases: limit is %d and a page holds 1 or more. Leave limit out for the default of %d", *req.Limit, DefaultPageLimit)
	}
	if len(req.Cursor) > MaxName {
		return Refusal("show_databases: cursor is %d bytes and a database name is at most %d. Send the cursor of the previous reply unchanged", len(req.Cursor), MaxName)
	}
	return nil
}

func checkAdminDescribeDatabase(req RingAdminRequest) error {
	if err := adminStray(req, "database limit cursor"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	if req.Limit != nil && *req.Limit < 0 {
		return Refusal("describe_database: limit is %d and a page of buckets holds 1 or more. Leave limit out for the default of %d", *req.Limit, DefaultPageLimit)
	}
	if len(req.Cursor) > MaxAfter {
		return Refusal("describe_database: cursor is %d bytes and at most %d are taken. Send the cursor of the previous reply unchanged", len(req.Cursor), MaxAfter)
	}
	return nil
}

func checkAdminDescribeNode(req RingAdminRequest) error {
	return adminStray(req, "")
}

// checkAdminNoMembers holds the commands that take no member besides cmd: show_members and show_cluster_settings.
func checkAdminNoMembers(req RingAdminRequest) error {
	return adminStray(req, "")
}

// checkAdminAlterDatabase holds only the shape of the request. The replication factor rules (a factor is only
// raised, it needs enough members) are the server's, which names them in its refusal.
func checkAdminAlterDatabase(req RingAdminRequest) error {
	if err := adminStray(req, "database rf durability"); err != nil {
		return err
	}
	if err := checkAdminName(req.Cmd, "database", req.Database); err != nil {
		return err
	}
	switch {
	case req.RF != nil && req.Durability != "":
		return Refusal("Database %q: this alter sets both replication_factor and durability, and one alter changes one of them. Nothing was changed. "+
			"Run 'alter database %s { durability: durable }' first, then 'alter database %s { replication_factor: <n> }'.", req.Database, req.Database, req.Database)
	case req.RF == nil && req.Durability == "":
		return Refusal("alter_database: send rf, the replication factor to raise the database to (2 or more copies needs 3 voters), or durability: durable to make a buffered database durable.")
	case req.Durability != "":
		if req.Durability != AdminDurabilityDurable && req.Durability != AdminDurabilityBuffered {
			return Refusal("alter_database: durability is %q and an alter takes durability: durable. Send durable to make a buffered database durable", req.Durability)
		}
	case *req.RF < 1:
		return Refusal("alter_database: rf is %d and a replication factor is 1 or more. Send the factor to raise the database to", *req.RF)
	}
	return nil
}

// checkAdminSyncDatabase holds the shape of sync_database: the database and nothing else.
func checkAdminSyncDatabase(req RingAdminRequest) error {
	if err := adminStray(req, "database"); err != nil {
		return err
	}
	return checkAdminName(req.Cmd, "database", req.Database)
}

func adminDocOf(req RingAdminRequest) any {
	switch req.Cmd {
	case AdminCreateDatabase:
		return adminCreateDatabaseDoc{Cmd: req.Cmd, Name: req.Name, RF: req.RF, Storage: req.Storage, Durability: req.Durability, Encryption: req.Encryption}
	case AdminCreateBucket:
		fields := make([]adminFieldDoc, 0, len(req.Fields))
		for _, field := range req.Fields {
			fields = append(fields, adminFieldDoc(field))
		}
		var aggregates []adminAggregateDoc
		for _, aggregate := range req.Aggregates {
			aggregates = append(aggregates, adminAggregateDoc(aggregate))
		}
		return adminCreateBucketDoc{Cmd: req.Cmd, Database: req.Database, Name: req.Name, Fields: fields, Indexes: adminIndexDocs(req.Indexes), Aggregates: aggregates,
			ExpireField: req.ExpireField, ExpirePaths: adminExpirePathDocs(req.ExpirePaths)}
	case AdminAlterBucket:
		added := make([]adminFieldDoc, 0, len(req.Add))
		for _, field := range req.Add {
			added = append(added, adminFieldDoc(field))
		}
		dropped := req.Drop
		if dropped == nil {
			dropped = []string{}
		}
		return adminAlterDoc{Cmd: req.Cmd, Database: req.Database, Bucket: req.Bucket, Add: added, Drop: dropped,
			Indexes: adminIndexDocs(req.Indexes), DropIndexes: req.DropIndexes,
			ExpireField: req.ExpireField, DropExpire: req.DropExpire, AddIndex: adminFieldIndexDocs(req.AddIndex)}
	case AdminDropBucket:
		doc := adminDropDoc{Cmd: req.Cmd, Database: req.Database, Bucket: req.Bucket, Confirm: req.Confirm}
		if req.ExpectBucketID != 0 {
			doc.ExpectBucketID = adminBucketIDText(req.ExpectBucketID)
		}
		return doc
	case AdminDescribeBucket:
		return adminDescribeDoc{Cmd: req.Cmd, Database: req.Database, Bucket: req.Bucket}
	case AdminShowDatabases:
		return adminShowDatabasesDoc{Cmd: req.Cmd, Limit: req.Limit, Cursor: req.Cursor}
	case AdminDescribeNode, AdminShowClusterSettings, AdminShowMembers:
		return adminNodeRequestDoc{Cmd: req.Cmd}
	case AdminAlterCluster:
		// handled by adminRequestBytes, which marshals the set and reset members
		return adminNodeRequestDoc{Cmd: req.Cmd}
	case AdminAlterDatabase:
		return adminAlterDatabaseDoc{Cmd: req.Cmd, Database: req.Database, RF: req.RF, Durability: req.Durability}
	case AdminSyncDatabase:
		return adminSyncDatabaseDoc{Cmd: req.Cmd, Database: req.Database}
	case AdminCreateGlobalIndex:
		return adminCreateGlobalIndexDoc{Cmd: req.Cmd, Database: req.Database, Name: req.Name, Kinds: adminIndexKindDocs(req.Kinds)}
	case AdminDropDatabase:
		return adminDropDatabaseDoc{Cmd: req.Cmd, Database: req.Database, Confirm: req.Confirm}
	case AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode, AdminJoinToken:
		return membershipDocOf(req)
	case AdminSeedingStatus, AdminSeedingRetry, AdminSeedingForget:
		return seedingDocOf(req)
	case AdminUpgradeStatus:
		return adminNodeRequestDoc{Cmd: req.Cmd}
	case AdminFinalize:
		return adminFinalizeDoc{Cmd: req.Cmd, To: req.To}
	case AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose:
		return dumpRequestDocOf(req)
	}
	return adminShowDoc{Cmd: req.Cmd, Database: req.Database, Limit: req.Limit, Cursor: req.Cursor}
}

// EncodeRingAdmin returns the RING_ADMIN body for req. It refuses a request DecodeRingAdmin
// would not accept, with INVALID_ARGUMENT.
func EncodeRingAdmin(req RingAdminRequest) ([]byte, error) {
	if err := checkRingAdmin(req); err != nil {
		return nil, err
	}
	raw, err := adminRequestBytes(req)
	if err != nil {
		return nil, fmt.Errorf("encoding an admin request: %w", err)
	}
	if isUserCmd(req.Cmd) && len(raw) > ringAdminSmallBody {
		return nil, Refusal("a %s request is %d bytes and at most %d are taken. Send fewer or shorter role and database names", req.Cmd, len(raw), ringAdminSmallBody)
	}
	return raw, nil
}

// adminRequestBytes is the canonical layout of a checked request: the user commands are written member by
// member (ringusers.go), every other command from its struct.
func adminRequestBytes(req RingAdminRequest) ([]byte, error) {
	if isUserCmd(req.Cmd) {
		return userRequestBytes(req), nil
	}
	if req.Cmd == AdminAlterCluster {
		doc, err := alterClusterRequestDocOf(req)
		if err != nil {
			return nil, err
		}
		return bson.Marshal(doc)
	}
	return bson.Marshal(adminDocOf(req))
}

// DecodeRingAdmin reads a RING_ADMIN body written by EncodeRingAdmin. It never panics: the
// size is checked, then the document is validated (size, depth) before it is unpacked, and
// it is accepted only if it re-encodes to the same bytes, so a reordered, duplicated or extra
// member, a widened number and a written default are all refused.
func DecodeRingAdmin(raw []byte) (RingAdminRequest, error) {
	if len(raw) > ringAdminCreateBody {
		return RingAdminRequest{}, Refusal("an admin request is %d bytes and at most %d are taken. Send fewer fields", len(raw), ringAdminCreateBody)
	}
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringAdminDepth, Size: ringAdminCreateBody}); err != nil {
		return RingAdminRequest{}, Refusal("an admin request is not a valid BSON document: %v", err)
	}
	cmdValue, err := bson.Raw(raw).LookupErr("cmd")
	cmd, isString := cmdValue.StringValueOK()
	if err != nil || !isString {
		return RingAdminRequest{}, Refusal("an admin request starts with cmd, a string. Send one of %s", adminCommands)
	}
	if cmd != AdminCreateBucket && cmd != AdminAlterBucket && cmd != AdminCreateGlobalIndex && len(raw) > ringAdminSmallBody {
		return RingAdminRequest{}, Refusal("a %s request is %d bytes and at most %d are taken. Send a name, a limit and a cursor only", cmd, len(raw), ringAdminSmallBody)
	}
	req, err := unpackAdmin(cmd, raw)
	if err != nil {
		return RingAdminRequest{}, err
	}
	if err := checkRingAdmin(req); err != nil {
		return RingAdminRequest{}, err
	}
	again, err := adminRequestBytes(req)
	if err != nil {
		return RingAdminRequest{}, Refusal("an admin request holds a value that cannot be read back: %v", err)
	}
	if !bytes.Equal(again, raw) {
		if isUserCmd(cmd) {
			return RingAdminRequest{}, errUserLayout(cmd)
		}
		if flag := writtenAsDefault(cmd, raw); flag != "" {
			return RingAdminRequest{}, Refusal("a %s request writes %s as false. %s is absent unless it is true. Remove %s", cmd, flag, flag, flag)
		}
		return RingAdminRequest{}, Refusal("a %s request does not have the canonical layout (members in order, none duplicated or extra, the stated types, absent rather than written as a default)", cmd)
	}
	return req, nil
}

func unpackAdmin(cmd string, raw []byte) (RingAdminRequest, error) {
	bad := func(err error) (RingAdminRequest, error) {
		return RingAdminRequest{}, Refusal("a %s request is not the document of that command (its members, each of its stated type): %v", cmd, err)
	}
	switch cmd {
	case AdminCreateGlobalIndex:
		return unpackCreateGlobalIndex(raw)
	case AdminCreateDatabase:
		var doc adminCreateDatabaseDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Name: doc.Name, RF: doc.RF, Storage: doc.Storage, Durability: doc.Durability, Encryption: doc.Encryption}, nil
	case AdminCreateBucket:
		var doc adminCreateBucketDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		fields := make([]RingAdminField, 0, len(doc.Fields))
		for _, field := range doc.Fields {
			fields = append(fields, RingAdminField(field))
		}
		var aggregates []AggregateDecl
		for _, aggregate := range doc.Aggregates {
			aggregates = append(aggregates, AggregateDecl(aggregate))
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database, Name: doc.Name, Fields: fields, Indexes: adminIndexesOf(doc.Indexes), Aggregates: aggregates,
			ExpireField: doc.ExpireField, ExpirePaths: adminExpirePathMap(doc.ExpirePaths)}, nil
	case AdminAlterBucket:
		var doc adminAlterDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		added := make([]RingAdminField, 0, len(doc.Add))
		for _, field := range doc.Add {
			added = append(added, RingAdminField(field))
		}
		dropped := doc.Drop
		if dropped == nil {
			dropped = []string{}
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database, Bucket: doc.Bucket, Add: added, Drop: dropped,
			Indexes: adminIndexesOf(doc.Indexes), DropIndexes: doc.DropIndexes,
			ExpireField: doc.ExpireField, DropExpire: doc.DropExpire, AddIndex: adminFieldIndexesOf(doc.AddIndex)}, nil
	case AdminDropBucket:
		var doc adminDropDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		req := RingAdminRequest{Cmd: cmd, Database: doc.Database, Bucket: doc.Bucket, Confirm: doc.Confirm}
		if doc.ExpectBucketID != "" {
			id, err := parseAdminBucketID(doc.ExpectBucketID)
			if err != nil {
				return RingAdminRequest{}, err
			}
			req.ExpectBucketID = id
		}
		return req, nil
	case AdminDescribeBucket:
		var doc adminDescribeDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database, Bucket: doc.Bucket}, nil
	case AdminShowBuckets, AdminDescribeDatabase:
		var doc adminShowDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database, Limit: doc.Limit, Cursor: doc.Cursor}, nil
	case AdminShowDatabases:
		var doc adminShowDatabasesDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Limit: doc.Limit, Cursor: doc.Cursor}, nil
	case AdminAlterDatabase:
		var doc adminAlterDatabaseDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database, RF: doc.RF, Durability: doc.Durability}, nil
	case AdminSyncDatabase:
		var doc adminSyncDatabaseDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database}, nil
	case AdminDropDatabase:
		var doc adminDropDatabaseDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminRequest{Cmd: cmd, Database: doc.Database, Confirm: doc.Confirm}, nil
	case AdminDescribeNode, AdminShowClusterSettings, AdminShowMembers:
		members, err := bson.Raw(raw).Elements()
		if err != nil {
			return bad(err)
		}
		for _, member := range members {
			if key := member.Key(); key != "cmd" {
				return RingAdminRequest{}, Refusal("%s takes no member besides cmd, and this request also sets %s. Remove %s", cmd, key, key)
			}
		}
		return RingAdminRequest{Cmd: cmd}, nil
	case AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode, AdminJoinToken:
		return unpackMembershipRequest(cmd, raw)
	case AdminSeedingStatus, AdminSeedingRetry, AdminSeedingForget:
		return unpackSeedingRequest(cmd, raw)
	case AdminUpgradeStatus, AdminFinalize:
		return unpackUpgradeRequest(cmd, raw)
	case AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose:
		return unpackDumpRequest(cmd, raw)
	case AdminAlterCluster:
		return unpackAlterClusterRequest(raw)
	case AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminShowUsers, AdminDescribeUser:
		return unpackUserRequest(cmd, raw)
	}
	return RingAdminRequest{}, Refusal("cmd %q is not an admin command. Send one of %s", cmd, adminCommands)
}

// RingAdminReplyField is one row of a bucket's field table.
type RingAdminReplyField struct {
	// ID is the field id a RING_KEYED request names the field by.
	ID uint16
	// Name and Type are the declared name and canonical type word.
	Name, Type string
	// Index is "indexed" or "unique" for a field that carries an index; empty for none.
	Index string
	// IndexState is "building" while the index is being built and "conflicted" once a unique build
	// failed; empty for an index that lists use and for a field with none.
	IndexState string
	// IndexBuilt is how many of the Slots slots are built; set only while IndexState is "building".
	IndexBuilt int
	// IndexFailure names the documents that ended the build of this field's index; empty otherwise.
	IndexFailure string
	// Of is the bucket the field is declared of, "<Bucket>", "<Database>.<Bucket>" when it
	// lives in another database, or "#<id>" when the bucket is gone; empty for none.
	Of string
}

// RingAdminReplyExpire is one expiring queue field of a bucket's declaration: the field's name
// and the element path of its datetime.
type RingAdminReplyExpire struct {
	Field, Path string
}

// RingAdminReplyAggregate is one maintained aggregate of a bucket's store field, as describe
// bucket prints it: Store is the field's name, Kind one of sum, sum by and count by, and State
// ready or building.
type RingAdminReplyAggregate struct {
	Store                  string
	ID                     uint8
	Kind, Field, By, State string
}

// RingAdminListed is one bucket of a show_buckets page.
type RingAdminListed struct {
	// Name is the bucket's name.
	Name string
	// BucketID is the id a RING_KEYED header carries.
	BucketID uint64
	// State is the declaration state: active or dropping.
	State string
}

// RingAdminReply is the RING_REPLY body of a RING_ADMIN request. Which members are set
// depends on Cmd; a member the command does not answer with must be zero.
type RingAdminReply struct {
	// Cmd echoes the request.
	Cmd string
	// DatabaseID and RF answer create_database.
	DatabaseID int64
	RF         int32
	// WasRF answers alter_database: the factor in force before it. CopiesReady and CopiesTotal answer
	// alter_database and describe_database: the slot copies of the committed factor that hold their
	// committed SEEDED bit, out of every slot copy. CopiesTotal 0 on a describe_database means the
	// reply carries no progress.
	WasRF, CopiesReady, CopiesTotal int32
	// SyncedNodes answers sync_database, and alter_database when it made a database durable: the
	// members that confirmed their log is on disk.
	SyncedNodes int32
	// GrantsKept and LoginsKept answer drop_database: the role grants that still name the dropped
	// database, and the users that hold at least one of them. A drop removes no grant, so a new
	// database of that name takes them on. Both are always written, a 0 included.
	GrantsKept, LoginsKept int32
	// Storage answers create_database and describe_database: "disk" or "memory".
	Storage string
	// Durability answers create_database and describe_database of a buffered database: "buffered".
	// It is empty for a durable one, which the wire leaves out. An alter_database that made a
	// database durable answers "durable" here, beside SyncedNodes.
	Durability string
	// Encryption answers create_database and describe_database of an encrypted database: true. The
	// wire leaves false out, so a cluster below the level that carries a key per database never
	// sends the member.
	Encryption bool
	// MemoryBytes and MemoryCapBytes answer describe_database of a memory database and are
	// zero otherwise.
	MemoryBytes, MemoryCapBytes int64
	// BucketID, State, DeclVersion, SchemaVersionSeen and Fields answer create_bucket,
	// alter_bucket and describe_bucket: the values a RING_KEYED header and its field ids need.
	BucketID          uint64
	State             string
	DeclVersion       int64
	SchemaVersionSeen int64
	Fields            []RingAdminReplyField
	// ExpireField and ExpireStores answer the same three commands with the bucket's expiry as it
	// reads now: the datetime field of the bucket form (empty when none) and each expiring queue field.
	ExpireField  string
	ExpireStores []RingAdminReplyExpire
	// ExpirePending answers describe_bucket: the documents and queue elements of the bucket
	// that are past their time and not yet removed, counted up to a bound; ExpirePendingMore
	// says the true count is at least that. Zero for every other command.
	ExpirePending     int64
	ExpirePendingMore bool
	// Aggregates answers the same three commands with the bucket's maintained aggregates;
	// nil when it declares none.
	Aggregates []RingAdminReplyAggregate
	// Indexes answers the same three commands with the bucket's ordered indexes; nil when it
	// declares none.
	Indexes []RingAdminReplyIndex
	// GlobalIndexes answers describe_bucket with the names of the global indexes the bucket is in;
	// nil when it is in none.
	GlobalIndexes []string
	// GlobalIndex answers create_global_index and is nil for every other command.
	GlobalIndex *RingAdminGlobalIndex
	// OrderedBuilt answers describe_bucket with how many of the 8192 slots the build of the bucket's
	// ordered indexes has finished; 0 when none is building.
	OrderedBuilt int
	// Buckets, More and Cursor answer show_buckets. Buckets is non-nil, possibly empty.
	Buckets []RingAdminListed
	More    bool
	Cursor  []byte
	// Name, DatabaseID, RF, Buckets, More and Cursor answer describe_database (Name is the
	// database). Databases, More and Cursor answer show_databases; Databases is non-nil.
	Name      string
	Databases []RingAdminDatabase
	// Membership answers the membership commands and is nil for every other command.
	Membership *RingAdminMembership
	// Node answers describe_node and is nil for every other command.
	Node *RingAdminNode
	// Seeding answers the three seeding commands and is nil for every other command.
	Seeding *RingAdminSeeding
	// Upgrade answers upgrade_status and is nil for every other command.
	Upgrade *RingAdminUpgrade
	// Users answers the seven user commands and is nil for every other command.
	Users *RingAdminUsers
	// Settings answers alter_cluster and show_cluster_settings and is nil for every other command.
	Settings *RingAdminSettings
	// Members answers show_members and is nil for every other command.
	Members *RingAdminMembers
	// Dump answers the three dump session commands and is nil for every other command.
	Dump *RingAdminDump
}

// RingAdminDatabase is one database of a show_databases page.
type RingAdminDatabase struct {
	// Name is the database's name.
	Name string
	// DatabaseID is the id the cluster state gives the database.
	DatabaseID int64
	// RF is the replication factor in force.
	RF int32
	// Encryption is true for an encrypted database; the wire leaves false out.
	Encryption bool
}

type adminDropReplyDoc struct {
	Cmd      string `bson:"cmd"`
	BucketID string `bson:"bucket_id"`
	State    string `bson:"state"`
}

type adminDatabaseReplyDoc struct {
	Cmd        string `bson:"cmd"`
	DatabaseID int64  `bson:"database_id"`
	RF         int32  `bson:"rf"`
	Storage    string `bson:"storage"`
	// Durability follows storage and is present for a buffered database only.
	Durability string `bson:"durability,omitempty"`
	// Encryption follows durability and is present for an encrypted database only.
	Encryption bool `bson:"encryption,omitempty"`
}

type adminAlterDatabaseReplyDoc struct {
	Cmd         string `bson:"cmd"`
	DatabaseID  int64  `bson:"database_id"`
	RF          int32  `bson:"rf"`
	WasRF       int32  `bson:"was_rf"`
	CopiesReady int32  `bson:"copies_ready"`
	// CopiesTotal is at least 1: a database with no ranked member cannot be raised.
	CopiesTotal int32 `bson:"copies_total"`
	// Durability and SyncedNodes are present together, for an alter that made a database durable.
	Durability  string `bson:"durability,omitempty"`
	SyncedNodes int32  `bson:"synced_nodes,omitempty"`
}

// adminDropDatabaseReplyDoc writes both counts even when they are zero: a caller reads "no grant
// names it" from a 0 and not from a member that is missing.
type adminDropDatabaseReplyDoc struct {
	Cmd        string `bson:"cmd"`
	DatabaseID int64  `bson:"database_id"`
	State      string `bson:"state"`
	GrantsKept int32  `bson:"grants_kept"`
	LoginsKept int32  `bson:"logins_kept"`
}

type adminSyncDatabaseReplyDoc struct {
	Cmd         string `bson:"cmd"`
	DatabaseID  int64  `bson:"database_id"`
	SyncedNodes int32  `bson:"synced_nodes"`
}

type adminReplyFieldDoc struct {
	ID    int32  `bson:"id"`
	Name  string `bson:"name"`
	Type  string `bson:"type"`
	Index string `bson:"index,omitempty"`
	// The three members below are written only for a field whose index is not ready.
	IndexState   string `bson:"index_state,omitempty"`
	IndexBuilt   int32  `bson:"index_built,omitempty"`
	IndexFailure string `bson:"index_failure,omitempty"`
	Of           string `bson:"of,omitempty"`
}

type adminBucketReplyDoc struct {
	Cmd               string                   `bson:"cmd"`
	BucketID          string                   `bson:"bucket_id"`
	State             string                   `bson:"state"`
	DeclVersion       int64                    `bson:"decl_version"`
	SchemaVersionSeen int64                    `bson:"schema_version_seen"`
	Fields            []adminReplyFieldDoc     `bson:"fields"`
	Indexes           []adminReplyIndexDoc     `bson:"indexes,omitempty"`
	Aggregates        []adminReplyAggregateDoc `bson:"aggregates,omitempty"`
	// The bucket's expiry as it reads now, left out when it declares none.
	ExpireField  string               `bson:"expire_field,omitempty"`
	ExpireStores []adminExpirePathDoc `bson:"expire_stores,omitempty"`
	// The entries past their time and not yet removed, left out when zero.
	ExpirePending     int64 `bson:"expire_pending,omitempty"`
	ExpirePendingMore bool  `bson:"expire_pending_more,omitempty"`
	// The global indexes the bucket is in, by name, left out when it is in none.
	GlobalIndexes []string `bson:"global_indexes,omitempty"`
	// The slots the build of the ordered indexes has finished, left out when none is building.
	OrderedBuilt int32 `bson:"ordered_built,omitempty"`
}

type adminReplyAggregateDoc struct {
	Store string `bson:"store"`
	ID    int32  `bson:"id"`
	Kind  string `bson:"kind"`
	Field string `bson:"field,omitempty"`
	By    string `bson:"by,omitempty"`
	State string `bson:"state"`
}

type adminListedDoc struct {
	Name     string `bson:"name"`
	BucketID string `bson:"bucket_id"`
	State    string `bson:"state"`
}

type adminListReplyDoc struct {
	Cmd     string           `bson:"cmd"`
	Buckets []adminListedDoc `bson:"buckets"`
	More    bool             `bson:"more,omitempty"`
	Cursor  []byte           `bson:"cursor,omitempty"`
}

type adminListedDatabaseDoc struct {
	Name       string `bson:"name"`
	DatabaseID int64  `bson:"database_id"`
	RF         int32  `bson:"rf"`
	Encryption bool   `bson:"encryption,omitempty"`
}

type adminDatabasesReplyDoc struct {
	Cmd       string                   `bson:"cmd"`
	Databases []adminListedDatabaseDoc `bson:"databases"`
	More      bool                     `bson:"more,omitempty"`
	Cursor    []byte                   `bson:"cursor,omitempty"`
}

type adminDescribeDatabaseReplyDoc struct {
	Cmd        string           `bson:"cmd"`
	Name       string           `bson:"name"`
	DatabaseID int64            `bson:"database_id"`
	RF         int32            `bson:"rf"`
	Storage    string           `bson:"storage"`
	Durability string           `bson:"durability,omitempty"`
	Encryption bool             `bson:"encryption,omitempty"`
	Buckets    []adminListedDoc `bson:"buckets"`
	More       bool             `bson:"more,omitempty"`
	Cursor     []byte           `bson:"cursor,omitempty"`
	// MemoryBytes and MemoryCapBytes are present for a memory database only.
	MemoryBytes    int64 `bson:"memory_bytes,omitempty"`
	MemoryCapBytes int64 `bson:"memory_cap_bytes,omitempty"`
	// CopiesReady and CopiesTotal are the progress of the database's copies; both are left out
	// when the node has no committed seed bits to count (copies_total 0), so a database still
	// copying with none ready carries copies_total alone.
	CopiesReady int32 `bson:"copies_ready,omitempty"`
	CopiesTotal int32 `bson:"copies_total,omitempty"`
}

// adminBucketIDText is a bucket id as the 16 lowercase hex digits describe bucket prints.
func adminBucketIDText(id uint64) string { return fmt.Sprintf("%016x", id) }

func checkAdminState(state string) error {
	if len(state) == 0 || len(state) > ringMaxAdminState {
		return Refusal("a bucket state is %d bytes and must be 1 to %d", len(state), ringMaxAdminState)
	}
	return nil
}

func checkRingAdminReply(reply RingAdminReply) error {
	zeroBucket := reply.BucketID == 0 && reply.State == "" && reply.DeclVersion == 0 && reply.SchemaVersionSeen == 0 && reply.Fields == nil && reply.Indexes == nil && reply.Aggregates == nil
	zeroList := reply.Buckets == nil && !reply.More && len(reply.Cursor) == 0
	zeroDatabase := reply.DatabaseID == 0 && reply.RF == 0 && reply.Storage == "" && reply.Durability == "" && !reply.Encryption && reply.MemoryBytes == 0 && reply.MemoryCapBytes == 0
	zeroDatabaseList := reply.Name == "" && reply.Databases == nil
	if (reply.WasRF != 0 || reply.CopiesReady != 0 || reply.CopiesTotal != 0) && reply.Cmd != AdminAlterDatabase && reply.Cmd != AdminDescribeDatabase {
		return Refusal("a %s reply holds no was_rf, copies_ready or copies_total, which only alter_database and describe_database answer with", reply.Cmd)
	}
	if reply.SyncedNodes != 0 && reply.Cmd != AdminAlterDatabase && reply.Cmd != AdminSyncDatabase {
		return Refusal("a %s reply holds no synced_nodes, which only alter_database and sync_database answer with", reply.Cmd)
	}
	if (reply.GrantsKept != 0 || reply.LoginsKept != 0) && reply.Cmd != AdminDropDatabase {
		return Refusal("a %s reply holds no grants_kept or logins_kept, which only drop_database answers with", reply.Cmd)
	}
	if reply.GlobalIndexes != nil && reply.Cmd != AdminDescribeBucket {
		return Refusal("a %s reply holds no global_indexes, which only a describe_bucket reply answers with", reply.Cmd)
	}
	if reply.GlobalIndex != nil && reply.Cmd != AdminCreateGlobalIndex {
		return Refusal("a %s reply holds no global index, which only a create_global_index reply answers with", reply.Cmd)
	}
	if err := checkOrderedBuilt(reply); err != nil {
		return err
	}
	if reply.Node != nil && reply.Cmd != AdminDescribeNode {
		return Refusal("a %s reply holds no node, which only a describe_node reply answers with", reply.Cmd)
	}
	if reply.Membership != nil && !isMembershipCmd(reply.Cmd) && reply.Cmd != AdminFinalize {
		return Refusal("a %s reply holds no membership member, which only the membership commands and finalize answer with", reply.Cmd)
	}
	if reply.Upgrade != nil && reply.Cmd != AdminUpgradeStatus {
		return Refusal("a %s reply holds no upgrade member, which only an upgrade_status reply answers with", reply.Cmd)
	}
	if reply.Seeding != nil && !isSeedingCmd(reply.Cmd) {
		return Refusal("a %s reply holds no seeding member, which only the seeding commands answer with", reply.Cmd)
	}
	if reply.Users != nil && !isUserCmd(reply.Cmd) {
		return Refusal("a %s reply holds no user member, which only the user commands answer with", reply.Cmd)
	}
	if reply.Dump != nil && !isDumpCmd(reply.Cmd) {
		return Refusal("a %s reply holds no dump session member, which only the dump session commands answer with", reply.Cmd)
	}
	if reply.Settings != nil && reply.Cmd != AdminAlterCluster && reply.Cmd != AdminShowClusterSettings {
		return Refusal("a %s reply holds no settings member, which only an alter_cluster or show_cluster_settings reply answers with", reply.Cmd)
	}
	if reply.Members != nil && reply.Cmd != AdminShowMembers {
		return Refusal("a %s reply holds no members member, which only a show_members reply answers with", reply.Cmd)
	}
	switch reply.Cmd {
	case AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminShowUsers, AdminDescribeUser:
		return checkUserReply(reply, reply.Node == nil && reply.Membership == nil && reply.Seeding == nil && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminUpgradeStatus:
		return checkUpgradeReply(reply, reply.Node == nil && reply.Membership == nil && reply.Seeding == nil && reply.Users == nil && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose:
		return checkDumpReply(reply, reply.Node == nil && reply.Membership == nil && reply.Seeding == nil && reply.Users == nil && reply.Upgrade == nil &&
			reply.WasRF == 0 && reply.CopiesReady == 0 && reply.CopiesTotal == 0 && reply.SyncedNodes == 0 && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminAlterCluster:
		return checkAlterClusterReply(reply, reply.Node == nil && reply.Membership == nil && reply.Members == nil && reply.Seeding == nil && reply.Users == nil && reply.Upgrade == nil && reply.Dump == nil &&
			reply.WasRF == 0 && reply.CopiesReady == 0 && reply.CopiesTotal == 0 && reply.SyncedNodes == 0 && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminShowClusterSettings:
		return checkShowClusterSettingsReply(reply, reply.Node == nil && reply.Membership == nil && reply.Members == nil && reply.Seeding == nil && reply.Users == nil && reply.Upgrade == nil && reply.Dump == nil &&
			reply.WasRF == 0 && reply.CopiesReady == 0 && reply.CopiesTotal == 0 && reply.SyncedNodes == 0 && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminShowMembers:
		return checkShowMembersReply(reply, reply.Node == nil && reply.Membership == nil && reply.Settings == nil && reply.Seeding == nil && reply.Users == nil && reply.Upgrade == nil && reply.Dump == nil &&
			reply.WasRF == 0 && reply.CopiesReady == 0 && reply.CopiesTotal == 0 && reply.SyncedNodes == 0 && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode, AdminJoinToken, AdminFinalize:
		return checkMembershipReply(reply, reply.Node == nil && reply.Seeding == nil && zeroBucket && zeroList && zeroDatabase && zeroDatabaseList)
	case AdminSeedingStatus, AdminSeedingRetry, AdminSeedingForget:
		if reply.Seeding == nil {
			if reply.Cmd == AdminSeedingStatus {
				return Refusal("a seeding_status reply is rows, more and cursor, and nothing else, and this one has no rows")
			}
			return Refusal("a %s reply is database and slot, and nothing else, and this one has neither", reply.Cmd)
		}
		if reply.Node != nil || reply.Membership != nil || !zeroBucket || !zeroList || !zeroDatabase || !zeroDatabaseList {
			if reply.Cmd == AdminSeedingStatus {
				return Refusal("a seeding_status reply is rows, more and cursor, and nothing else")
			}
			return Refusal("a %s reply is database and slot, and nothing else", reply.Cmd)
		}
		return checkSeedingReply(reply.Cmd, reply.Seeding)
	case AdminDescribeNode:
		if reply.Node == nil || !zeroBucket || !zeroList || !zeroDatabase || !zeroDatabaseList {
			return Refusal("a describe_node reply is node_id, version, uptime_ms, member_state, members, voters, epoch, leader, default_rf, serving and optionally host, and nothing else")
		}
		return CheckAdminNode(reply.Node)
	case AdminCreateGlobalIndex:
		return checkGlobalIndexReply(reply)
	case AdminDropDatabase:
		dropped := RingAdminReply{Cmd: reply.Cmd, DatabaseID: reply.DatabaseID, State: "dropping", GrantsKept: reply.GrantsKept, LoginsKept: reply.LoginsKept}
		if !reflect.DeepEqual(reply, dropped) {
			return Refusal("a drop_database reply is database_id, state \"dropping\", grants_kept and logins_kept, and nothing else: the documents are deleted in the background")
		}
		if reply.DatabaseID < 1 || reply.GrantsKept < 0 || reply.LoginsKept < 0 {
			return Refusal("a drop_database reply has database_id %d, grants_kept %d and logins_kept %d: the id is 1 or more and neither count is negative", reply.DatabaseID, reply.GrantsKept, reply.LoginsKept)
		}
	case AdminSyncDatabase:
		if reply.Node != nil || reply.Membership != nil || reply.Seeding != nil || !zeroBucket || !zeroList || !zeroDatabaseList || reply.RF != 0 || reply.Storage != "" || reply.Durability != "" || reply.Encryption || reply.MemoryBytes != 0 || reply.MemoryCapBytes != 0 || reply.WasRF != 0 || reply.CopiesReady != 0 || reply.CopiesTotal != 0 {
			return Refusal("a sync_database reply is database_id and synced_nodes, and nothing else")
		}
		if reply.DatabaseID < 1 || reply.SyncedNodes < 1 {
			return Refusal("a sync_database reply has database_id %d and synced_nodes %d, and both are 1 or more", reply.DatabaseID, reply.SyncedNodes)
		}
	case AdminAlterDatabase:
		if reply.Node != nil || reply.Membership != nil || reply.Seeding != nil || !zeroBucket || !zeroList || !zeroDatabaseList || reply.Storage != "" || reply.Encryption || reply.MemoryBytes != 0 || reply.MemoryCapBytes != 0 {
			return Refusal("an alter_database reply is database_id, rf, was_rf, copies_ready and copies_total, and for an alter that made a database durable durability and synced_nodes, and nothing else")
		}
		if (reply.Durability == "") != (reply.SyncedNodes == 0) || (reply.Durability != "" && reply.Durability != AdminDurabilityDurable) || reply.SyncedNodes < 0 {
			return Refusal("an alter_database reply that made a database durable carries durability \"durable\" and synced_nodes of 1 or more together, and no other alter carries either: this reply has durability %q and synced_nodes %d", reply.Durability, reply.SyncedNodes)
		}
		if reply.DatabaseID < 1 || reply.RF < 1 || reply.WasRF < 1 || reply.WasRF > reply.RF {
			return Refusal("an alter_database reply has database_id %d, rf %d and was_rf %d: the ids are 1 or more and the factor is only ever raised, so was_rf is at most rf", reply.DatabaseID, reply.RF, reply.WasRF)
		}
		if reply.CopiesTotal < 1 || reply.CopiesReady < 0 || reply.CopiesReady > reply.CopiesTotal {
			return Refusal("an alter_database reply has copies_ready %d of copies_total %d: ready is 0 to the total, and the total is 1 or more", reply.CopiesReady, reply.CopiesTotal)
		}
	case AdminDropBucket:
		if reply.BucketID == 0 || reply.State != "dropping" || reply.DeclVersion != 0 || reply.SchemaVersionSeen != 0 || reply.Fields != nil || !zeroList || !zeroDatabase || !zeroDatabaseList {
			return Refusal("a drop_bucket reply is bucket_id and state \"dropping\", and nothing else: the documents are deleted in the background")
		}
	case AdminCreateDatabase:
		if reply.DatabaseID < 1 || reply.RF < 1 || !zeroBucket || !zeroList || !zeroDatabaseList || reply.MemoryBytes != 0 || reply.MemoryCapBytes != 0 {
			return Refusal("a create_database reply is database_id, rf, storage and optionally durability and encryption, the first two 1 or more, and nothing else")
		}
		if err := checkAdminStorage(reply.Storage); err != nil {
			return err
		}
		if err := checkAdminDurability(reply.Durability); err != nil {
			return err
		}
	case AdminCreateBucket, AdminAlterBucket, AdminDescribeBucket:
		if err := checkAdminState(reply.State); err != nil {
			return err
		}
		if reply.DeclVersion < 0 || reply.SchemaVersionSeen < 0 || reply.Fields == nil || !zeroList || !zeroDatabase || !zeroDatabaseList {
			return Refusal("a %s reply is bucket_id, state, decl_version, schema_version_seen and fields, and nothing else", reply.Cmd)
		}
		if len(reply.Fields) > maxAdminFieldTable {
			return Refusal("a field table holds %d entries and at most %d", len(reply.Fields), maxAdminFieldTable)
		}
		for _, field := range reply.Fields {
			if len(field.Name) == 0 || len(field.Name) > ringMaxFieldWord || len(field.Type) == 0 || len(field.Type) > ringMaxFieldWord {
				return Refusal("field %d has a name of %d bytes and a type of %d, each 1 to %d", field.ID, len(field.Name), len(field.Type), ringMaxFieldWord)
			}
			if err := checkReplyFieldIndex(reply.Cmd, field); err != nil {
				return err
			}
		}
		return checkReplyIndexes(reply)
	case AdminShowBuckets:
		if reply.Buckets == nil || !zeroBucket || !zeroDatabase || !zeroDatabaseList {
			return Refusal("a show_buckets reply is buckets, more and cursor, and nothing else")
		}
		if len(reply.Buckets) > ringMaxAdminListed {
			return Refusal("a show_buckets page holds %d buckets and at most %d", len(reply.Buckets), ringMaxAdminListed)
		}
		if len(reply.Cursor) > MaxAfter {
			return Refusal("cursor is %d bytes and a resume point is at most %d", len(reply.Cursor), MaxAfter)
		}
		return checkAdminListed(reply.Buckets)
	case AdminShowDatabases:
		if reply.Databases == nil || reply.Name != "" || reply.Buckets != nil || !zeroBucket || !zeroDatabase {
			return Refusal("a show_databases reply is databases, more and cursor, and nothing else")
		}
		if len(reply.Databases) > ringMaxAdminListed {
			return Refusal("a show_databases page holds %d databases and at most %d", len(reply.Databases), ringMaxAdminListed)
		}
		if len(reply.Cursor) > MaxName {
			return Refusal("cursor is %d bytes and a resume point is at most %d", len(reply.Cursor), MaxName)
		}
		for _, listed := range reply.Databases {
			if err := checkAdminDatabase(listed.Name, listed.DatabaseID, listed.RF); err != nil {
				return err
			}
		}
	case AdminDescribeDatabase:
		if reply.Databases != nil || reply.Buckets == nil || !zeroBucket {
			return Refusal("a describe_database reply is name, database_id, rf, storage, optionally durability of a buffered database and encryption of an encrypted one, buckets, more and cursor, and optionally memory_bytes and memory_cap_bytes of a memory database, and nothing else")
		}
		if err := checkAdminStorage(reply.Storage); err != nil {
			return err
		}
		if err := checkAdminDurability(reply.Durability); err != nil {
			return err
		}
		if reply.WasRF != 0 || reply.CopiesTotal < 0 || reply.CopiesReady < 0 || reply.CopiesReady > reply.CopiesTotal {
			return Refusal("a describe_database reply carries copies_ready and copies_total as a pair, ready 0 to the total, or neither, and this one has %d of %d", reply.CopiesReady, reply.CopiesTotal)
		}
		if reply.MemoryBytes < 0 || reply.MemoryCapBytes < 0 || (reply.Storage == AdminStorageDisk && (reply.MemoryBytes != 0 || reply.MemoryCapBytes != 0)) {
			return Refusal("a describe_database reply carries memory_bytes and memory_cap_bytes only for a memory database, never a negative figure, and this one is %s with %d and %d: send both as 0 for a disk database", reply.Storage, reply.MemoryBytes, reply.MemoryCapBytes)
		}
		if err := checkAdminDatabase(reply.Name, reply.DatabaseID, reply.RF); err != nil {
			return err
		}
		if len(reply.Buckets) > ringMaxAdminListed {
			return Refusal("a describe_database page holds %d buckets and at most %d", len(reply.Buckets), ringMaxAdminListed)
		}
		if len(reply.Cursor) > MaxAfter {
			return Refusal("cursor is %d bytes and a resume point is at most %d", len(reply.Cursor), MaxAfter)
		}
		return checkAdminListed(reply.Buckets)
	default:
		return Refusal("reply cmd %q is not an admin command (%s)", reply.Cmd, adminCommands)
	}
	return nil
}

// Storage words of the admin wire: the values a create_database request may carry and a
// create_database or describe_database reply always carries.
const (
	AdminStorageDisk   = "disk"
	AdminStorageMemory = "memory"
)

// Durability words of the admin wire: the values a create_database request may carry. A reply
// names durability for a buffered database only.
const (
	AdminDurabilityDurable  = "durable"
	AdminDurabilityBuffered = "buffered"
)

// checkAdminDurability refuses a reply that names a durability other than the one word a create or
// describe reply carries: a durable database leaves the member out, so only "buffered" is ever sent.
func checkAdminDurability(word string) error {
	if word != "" && word != AdminDurabilityBuffered {
		return Refusal("a reply names durability %q, and only a buffered database names it (a durable one leaves it out): this server and client are different builds, so run the same build on both (upgrade the older one)", word)
	}
	return nil
}

// checkAdminStorage refuses a reply that names no storage or one the wire does not define, so
// an old server answering a new client fails loudly.
func checkAdminStorage(word string) error {
	if word != AdminStorageDisk && word != AdminStorageMemory {
		return Refusal("a reply names storage %q, and a database is on \"disk\" or in \"memory\" only: this server and client are different builds, so run the same build on both (upgrade the older one)", word)
	}
	return nil
}

// checkAdminDatabase bounds one database row of a reply.
func checkAdminDatabase(name string, id int64, rf int32) error {
	if len(name) == 0 || len(name) > MaxName {
		return Refusal("a database name is %d bytes and must be 1 to %d", len(name), MaxName)
	}
	if id < 1 || rf < 1 {
		return Refusal("database %q has id %d and rf %d, each 1 or more", name, id, rf)
	}
	return nil
}

// checkAdminListed bounds the bucket rows of a reply.
func checkAdminListed(buckets []RingAdminListed) error {
	for _, listed := range buckets {
		if len(listed.Name) == 0 || len(listed.Name) > MaxName {
			return Refusal("a listed bucket name is %d bytes and must be 1 to %d", len(listed.Name), MaxName)
		}
		if err := checkAdminState(listed.State); err != nil {
			return err
		}
	}
	return nil
}

// maxAdminFieldTable is the entry cap of a field table including _id_ (conventions 19).
const maxAdminFieldTable = MaxUserFields + 1

func adminReplyDocOf(reply RingAdminReply) any {
	switch reply.Cmd {
	case AdminCreateGlobalIndex:
		return adminGlobalIndexReplyDoc{Cmd: reply.Cmd, Name: reply.GlobalIndex.Name, State: reply.GlobalIndex.State, Kinds: adminIndexKindDocs(reply.GlobalIndex.Kinds)}
	case AdminDropBucket:
		return adminDropReplyDoc{Cmd: reply.Cmd, BucketID: adminBucketIDText(reply.BucketID), State: reply.State}
	case AdminDescribeNode:
		return adminNodeReplyDocOf(reply)
	case AdminAlterDatabase:
		return adminAlterDatabaseReplyDoc{Cmd: reply.Cmd, DatabaseID: reply.DatabaseID, RF: reply.RF, WasRF: reply.WasRF, CopiesReady: reply.CopiesReady, CopiesTotal: reply.CopiesTotal,
			Durability: reply.Durability, SyncedNodes: reply.SyncedNodes}
	case AdminSyncDatabase:
		return adminSyncDatabaseReplyDoc{Cmd: reply.Cmd, DatabaseID: reply.DatabaseID, SyncedNodes: reply.SyncedNodes}
	case AdminDropDatabase:
		return adminDropDatabaseReplyDoc{Cmd: reply.Cmd, DatabaseID: reply.DatabaseID, State: reply.State, GrantsKept: reply.GrantsKept, LoginsKept: reply.LoginsKept}
	case AdminUpgradeStatus:
		return upgradeReplyDocOf(reply.Upgrade)
	case AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose:
		return dumpReplyDocOf(reply.Cmd, *reply.Dump)
	case AdminAlterCluster:
		return alterClusterReplyDocOf(reply.Settings)
	case AdminShowClusterSettings:
		return showClusterSettingsReplyDocOf(reply.Settings)
	case AdminShowMembers:
		return adminMembersReplyDocOf(reply.Members)
	case AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode, AdminJoinToken, AdminFinalize:
		return adminMemberReplyDoc{Cmd: reply.Cmd, Epoch: reply.Membership.Epoch, StateSeq: reply.Membership.StateSeq, Result: reply.Membership.Result}
	case AdminSeedingStatus, AdminSeedingRetry, AdminSeedingForget:
		return seedingReplyDocOf(reply.Cmd, reply.Seeding)
	case AdminCreateDatabase:
		return adminDatabaseReplyDoc{Cmd: reply.Cmd, DatabaseID: reply.DatabaseID, RF: reply.RF, Storage: reply.Storage, Durability: reply.Durability, Encryption: reply.Encryption}
	case AdminCreateBucket, AdminAlterBucket, AdminDescribeBucket:
		fields := make([]adminReplyFieldDoc, 0, len(reply.Fields))
		for _, field := range reply.Fields {
			fields = append(fields, adminReplyFieldDoc{ID: int32(field.ID), Name: field.Name, Type: field.Type, Index: field.Index,
				IndexState: field.IndexState, IndexBuilt: int32(field.IndexBuilt), IndexFailure: field.IndexFailure, Of: field.Of})
		}
		var aggregates []adminReplyAggregateDoc
		for _, aggregate := range reply.Aggregates {
			aggregates = append(aggregates, adminReplyAggregateDoc{Store: aggregate.Store, ID: int32(aggregate.ID), Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By, State: aggregate.State})
		}
		return adminBucketReplyDoc{Cmd: reply.Cmd, BucketID: adminBucketIDText(reply.BucketID), State: reply.State,
			DeclVersion: reply.DeclVersion, SchemaVersionSeen: reply.SchemaVersionSeen, Fields: fields, Indexes: adminReplyIndexDocs(reply.Indexes), Aggregates: aggregates,
			ExpireField: reply.ExpireField, ExpireStores: adminExpireStoreDocs(reply.ExpireStores),
			ExpirePending: reply.ExpirePending, ExpirePendingMore: reply.ExpirePendingMore, GlobalIndexes: reply.GlobalIndexes, OrderedBuilt: int32(reply.OrderedBuilt)}
	}
	if reply.Cmd == AdminShowDatabases {
		databases := make([]adminListedDatabaseDoc, 0, len(reply.Databases))
		for _, database := range reply.Databases {
			databases = append(databases, adminListedDatabaseDoc(database))
		}
		return adminDatabasesReplyDoc{Cmd: reply.Cmd, Databases: databases, More: reply.More, Cursor: reply.Cursor}
	}
	listed := make([]adminListedDoc, 0, len(reply.Buckets))
	for _, bucket := range reply.Buckets {
		listed = append(listed, adminListedDoc{Name: bucket.Name, BucketID: adminBucketIDText(bucket.BucketID), State: bucket.State})
	}
	if reply.Cmd == AdminDescribeDatabase {
		return adminDescribeDatabaseReplyDoc{Cmd: reply.Cmd, Name: reply.Name, DatabaseID: reply.DatabaseID, RF: reply.RF, Storage: reply.Storage, Durability: reply.Durability, Encryption: reply.Encryption, Buckets: listed, More: reply.More, Cursor: reply.Cursor,
			MemoryBytes: reply.MemoryBytes, MemoryCapBytes: reply.MemoryCapBytes, CopiesReady: reply.CopiesReady, CopiesTotal: reply.CopiesTotal}
	}
	return adminListReplyDoc{Cmd: reply.Cmd, Buckets: listed, More: reply.More, Cursor: reply.Cursor}
}

// EncodeRingAdminReply returns the RING_REPLY body for reply. It refuses a reply
// DecodeRingAdminReply would not accept, with INVALID_ARGUMENT.
func EncodeRingAdminReply(reply RingAdminReply) ([]byte, error) {
	if err := checkRingAdminReply(reply); err != nil {
		return nil, err
	}
	raw, err := adminReplyBytes(reply)
	if err != nil {
		return nil, fmt.Errorf("encoding an admin reply: %w", err)
	}
	// A frame's length counts its opcode and request id as well as the payload.
	if room := MaxSubScanBody - 1 - RequestIDLen; len(raw) > room {
		if isUserCmd(reply.Cmd) {
			return nil, Refusal("a %s reply would be %d bytes and a frame holds at most %d: the users do not fit one reply. Describe them one at a time with describe_user", reply.Cmd, len(raw), room)
		}
		return nil, Refusal("an admin reply would be %d bytes and a frame holds at most %d. Ask for a smaller limit", len(raw), room)
	}
	return raw, nil
}

// adminReplyBytes is the canonical layout of a checked reply, as adminRequestBytes is of a request.
func adminReplyBytes(reply RingAdminReply) ([]byte, error) {
	if isUserCmd(reply.Cmd) {
		return userReplyBytes(reply), nil
	}
	return bson.Marshal(adminReplyDocOf(reply))
}

// DecodeRingAdminReply reads a RING_REPLY body written by EncodeRingAdminReply, with the
// rules of DecodeRingAdmin: validated before it is unpacked, and accepted only if it
// re-encodes to the same bytes.
//
// A top-level member that no admin reply of this driver has is ignored when every member it does know is in
// its canonical layout (A10); members it knows, and members of nested documents, are checked strictly.
func DecodeRingAdminReply(raw []byte) (RingAdminReply, error) {
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringAdminReplyDepth, Size: MaxSubScanBody}); err != nil {
		return RingAdminReply{}, Refusal("an admin reply is not a valid BSON document: %v", err)
	}
	return lenientDecode(raw, adminReplyMembers, "an admin reply", decodeRingAdminReplyStrict)
}

// adminReplyMembers is every member name of any admin reply document: an unknown name is one in none of them.
var adminReplyMembers = addMemberNames(memberNamesOf(adminDropReplyDoc{}, adminDatabaseReplyDoc{}, adminBucketReplyDoc{}, adminListReplyDoc{},
	adminDatabasesReplyDoc{}, adminDescribeDatabaseReplyDoc{}, adminNodeReplyDoc{}, adminMemberReplyDoc{},
	adminSeedingStatusReplyDoc{}, adminSeedingActionReplyDoc{}, adminAlterDatabaseReplyDoc{}, adminClusterReplyDoc{},
	adminClusterSettingsReplyDoc{}, adminMembersReplyDoc{}, adminDumpOpenReplyDoc{}), userReplyMembers...)

// decodeRingAdminReplyStrict is DecodeRingAdminReply's strict path.
func decodeRingAdminReplyStrict(raw []byte) (RingAdminReply, error) {
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringAdminReplyDepth, Size: MaxSubScanBody}); err != nil {
		return RingAdminReply{}, Refusal("an admin reply is not a valid BSON document: %v", err)
	}
	cmdValue, err := bson.Raw(raw).LookupErr("cmd")
	cmd, isString := cmdValue.StringValueOK()
	if err != nil || !isString {
		return RingAdminReply{}, Refusal("an admin reply starts with cmd, a string")
	}
	reply, err := unpackAdminReply(cmd, raw)
	if err != nil {
		return RingAdminReply{}, err
	}
	if err := checkRingAdminReply(reply); err != nil {
		return RingAdminReply{}, err
	}
	again, err := adminReplyBytes(reply)
	if err != nil {
		return RingAdminReply{}, Refusal("an admin reply holds a value that cannot be read back: %v", err)
	}
	if !bytes.Equal(again, raw) {
		return RingAdminReply{}, Refusal("a %s reply does not have the canonical layout (members in order, none duplicated or extra, the stated types, absent rather than written as a default)", cmd)
	}
	return reply, nil
}

func parseAdminBucketID(text string) (uint64, error) {
	id, err := strconv.ParseUint(text, 16, 64)
	if err != nil || adminBucketIDText(id) != text {
		return 0, Refusal("bucket_id %q is not 16 lowercase hex digits, for example 1f4a2c9b7de30015", text)
	}
	return id, nil
}

func unpackAdminListed(docs []adminListedDoc) ([]RingAdminListed, error) {
	listed := make([]RingAdminListed, 0, len(docs))
	for _, bucket := range docs {
		id, err := parseAdminBucketID(bucket.BucketID)
		if err != nil {
			return nil, err
		}
		listed = append(listed, RingAdminListed{Name: bucket.Name, BucketID: id, State: bucket.State})
	}
	return listed, nil
}

func unpackAdminReply(cmd string, raw []byte) (RingAdminReply, error) {
	bad := func(err error) (RingAdminReply, error) {
		return RingAdminReply{}, Refusal("a %s reply is not the document of that command (its members, each of its stated type): %v", cmd, err)
	}
	switch cmd {
	case AdminCreateGlobalIndex:
		return unpackGlobalIndexReply(cmd, raw)
	case AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminShowUsers, AdminDescribeUser:
		return unpackUserReply(cmd, raw)
	case AdminUpgradeStatus:
		return unpackUpgradeReply(raw)
	case AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose:
		return unpackDumpReply(cmd, raw)
	case AdminAlterCluster:
		return unpackAlterClusterReply(raw)
	case AdminShowClusterSettings:
		return unpackShowClusterSettingsReply(raw)
	case AdminShowMembers:
		return unpackShowMembersReply(raw)
	case AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode, AdminJoinToken, AdminFinalize:
		return unpackMembershipReply(cmd, raw)
	case AdminSeedingStatus, AdminSeedingRetry, AdminSeedingForget:
		return unpackSeedingReply(cmd, raw)
	case AdminDescribeNode:
		var doc adminNodeReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		node, err := adminNodeOf(doc)
		if err != nil {
			return RingAdminReply{}, err
		}
		return RingAdminReply{Cmd: cmd, Node: node}, nil
	case AdminDropBucket:
		var doc adminDropReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		id, err := parseAdminBucketID(doc.BucketID)
		if err != nil {
			return RingAdminReply{}, err
		}
		return RingAdminReply{Cmd: cmd, BucketID: id, State: doc.State}, nil
	case AdminCreateDatabase:
		var doc adminDatabaseReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminReply{Cmd: cmd, DatabaseID: doc.DatabaseID, RF: doc.RF, Storage: doc.Storage, Durability: doc.Durability, Encryption: doc.Encryption}, nil
	case AdminCreateBucket, AdminAlterBucket, AdminDescribeBucket:
		var doc adminBucketReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		id, err := parseAdminBucketID(doc.BucketID)
		if err != nil {
			return RingAdminReply{}, err
		}
		fields := make([]RingAdminReplyField, 0, len(doc.Fields))
		for _, field := range doc.Fields {
			if field.ID < 1 || field.ID > 0xFFFF {
				return RingAdminReply{}, Refusal("field id %d is not 1 to 65535", field.ID)
			}
			fields = append(fields, RingAdminReplyField{ID: uint16(field.ID), Name: field.Name, Type: field.Type, Index: field.Index,
				IndexState: field.IndexState, IndexBuilt: int(field.IndexBuilt), IndexFailure: field.IndexFailure, Of: field.Of})
		}
		var aggregates []RingAdminReplyAggregate
		for _, aggregate := range doc.Aggregates {
			if aggregate.ID < 1 || aggregate.ID > 255 {
				return RingAdminReply{}, Refusal("aggregate id %d is not 1 to 255", aggregate.ID)
			}
			aggregates = append(aggregates, RingAdminReplyAggregate{Store: aggregate.Store, ID: uint8(aggregate.ID), Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By, State: aggregate.State})
		}
		reply := RingAdminReply{Cmd: cmd, BucketID: id, State: doc.State, DeclVersion: doc.DeclVersion, SchemaVersionSeen: doc.SchemaVersionSeen, Fields: fields, Aggregates: aggregates, ExpireField: doc.ExpireField,
			ExpirePending: doc.ExpirePending, ExpirePendingMore: doc.ExpirePendingMore, GlobalIndexes: doc.GlobalIndexes, OrderedBuilt: int(doc.OrderedBuilt)}
		if reply.Indexes, err = adminReplyIndexesOf(doc.Indexes); err != nil {
			return RingAdminReply{}, err
		}
		if doc.ExpirePending < 0 {
			return RingAdminReply{}, Refusal("expire_pending %d is negative", doc.ExpirePending)
		}
		for _, store := range doc.ExpireStores {
			reply.ExpireStores = append(reply.ExpireStores, RingAdminReplyExpire(store))
		}
		return reply, nil
	case AdminShowBuckets:
		var doc adminListReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		listed, err := unpackAdminListed(doc.Buckets)
		if err != nil {
			return RingAdminReply{}, err
		}
		return RingAdminReply{Cmd: cmd, Buckets: listed, More: doc.More, Cursor: doc.Cursor}, nil
	case AdminShowDatabases:
		var doc adminDatabasesReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		databases := make([]RingAdminDatabase, 0, len(doc.Databases))
		for _, database := range doc.Databases {
			databases = append(databases, RingAdminDatabase(database))
		}
		return RingAdminReply{Cmd: cmd, Databases: databases, More: doc.More, Cursor: doc.Cursor}, nil
	case AdminDescribeDatabase:
		var doc adminDescribeDatabaseReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		listed, err := unpackAdminListed(doc.Buckets)
		if err != nil {
			return RingAdminReply{}, err
		}
		return RingAdminReply{Cmd: cmd, Name: doc.Name, DatabaseID: doc.DatabaseID, RF: doc.RF, Storage: doc.Storage, Durability: doc.Durability, Encryption: doc.Encryption, Buckets: listed, More: doc.More, Cursor: doc.Cursor,
			MemoryBytes: doc.MemoryBytes, MemoryCapBytes: doc.MemoryCapBytes, CopiesReady: doc.CopiesReady, CopiesTotal: doc.CopiesTotal}, nil
	case AdminAlterDatabase:
		var doc adminAlterDatabaseReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminReply{Cmd: cmd, DatabaseID: doc.DatabaseID, RF: doc.RF, WasRF: doc.WasRF, CopiesReady: doc.CopiesReady, CopiesTotal: doc.CopiesTotal,
			Durability: doc.Durability, SyncedNodes: doc.SyncedNodes}, nil
	case AdminSyncDatabase:
		var doc adminSyncDatabaseReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminReply{Cmd: cmd, DatabaseID: doc.DatabaseID, SyncedNodes: doc.SyncedNodes}, nil
	case AdminDropDatabase:
		var doc adminDropDatabaseReplyDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return bad(err)
		}
		return RingAdminReply{Cmd: cmd, DatabaseID: doc.DatabaseID, State: doc.State, GrantsKept: doc.GrantsKept, LoginsKept: doc.LoginsKept}, nil
	}
	return RingAdminReply{}, Refusal("reply cmd %q is not an admin command (%s)", cmd, adminCommands)
}

// adminExpirePathDocs lists a create's store expiry paths sorted by field name, so one request has one encoding.
func adminExpirePathDocs(paths map[string]string) []adminExpirePathDoc {
	if len(paths) == 0 {
		return nil
	}
	docs := make([]adminExpirePathDoc, 0, len(paths))
	for field, path := range paths {
		docs = append(docs, adminExpirePathDoc{Field: field, Path: path})
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i].Field < docs[j].Field })
	return docs
}

func adminExpirePathMap(docs []adminExpirePathDoc) map[string]string {
	if len(docs) == 0 {
		return nil
	}
	paths := make(map[string]string, len(docs))
	for _, doc := range docs {
		paths[doc.Field] = doc.Path
	}
	return paths
}

func adminExpireStoreDocs(stores []RingAdminReplyExpire) []adminExpirePathDoc {
	docs := make([]adminExpirePathDoc, 0, len(stores))
	for _, store := range stores {
		docs = append(docs, adminExpirePathDoc(store))
	}
	if len(docs) == 0 {
		return nil
	}
	return docs
}

// adminExpireMemberOf reports whether member is an expiry member the command takes: expire_field and
// expire_paths on create_bucket, expire_field and drop_expire on alter_bucket. adminStray, which this
// function exempts them from, is not asked about them; the other pairings (drop_expire on a create,
// expire_paths on an alter, any of the three on another command) fall through to adminStray's refusal.
func adminExpireMemberOf(cmd, member string) bool {
	switch member {
	case "expire_field":
		return cmd == AdminCreateBucket || cmd == AdminAlterBucket
	case "expire_paths":
		return cmd == AdminCreateBucket
	case "drop_expire":
		return cmd == AdminAlterBucket
	}
	return false
}

// writtenAsDefault names the membership flag a request wrote as false, which the wire leaves
// absent: "" when it wrote none, so the generic layout refusal speaks.
func writtenAsDefault(cmd string, raw []byte) string {
	if !isMembershipCmd(cmd) {
		return ""
	}
	for _, flag := range []string{"witness", "accept_loss", "cancel", "list"} {
		if value, err := bson.Raw(raw).LookupErr(flag); err == nil {
			if set, isBool := value.BooleanOK(); isBool && !set {
				return flag
			}
		}
	}
	return ""
}
