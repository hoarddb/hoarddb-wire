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
	"regexp"
	"sort"
)

// Condition names one text of one code. A code that serves two facts has two
// conditions; the values are unique across codes, so a condition passed to
// the wrong code is refused rather than read as another text.
type Condition uint8

// One constant per condition of every code. The names that carry a code
// already (CondOwnerDown) have one text; NOT_FOUND, INVALID_ARGUMENT and
// UNAVAILABLE have several.
const (
	CondBucketNotFound Condition = iota + 1
	CondDocumentNotFound
	CondBadCursor
	CondLimitAboveMax
	CondLimitBelowOne
	CondSortShape
	CondReadPreference
	CondPoisonedLog
	CondDeclarationWriteFailed
	CondResultTooLarge
	CondFieldNotDeclared
	CondFieldNotDeclaredUnnamed
	CondDocumentExists
	CondNotOwner
	CondStaleEpoch
	CondOwnerDown
	CondNoQuorum
	CondRFUnsupported
	CondLeaseLapsed
	CondEpochFenced
	CondSeqGap
	CondLogBelowHorizon
	CondStateMoved
	CondConflict
	CondClusterMismatch
	CondNotADataNode
	CondSchemaNotCurrent
	CondClientDeclarationStale
	CondSchemaNotCurrentUnnamed
	CondBucketDropping
	CondDeclUnavailable
	CondBucketExists
	CondReservedName
	CondBucketIDCollision
	CondSeedNotHeld
	CondSeedNotHeldForget
	CondReplaceTargetHasData
	CondMintFailed
	CondCorruptKey
	CondSeedHeld
	CondForwardWriteUnreachable
	CondForwardReadUnreachable
	CondForwardWriteTimedOut
	CondForwardReadTimedOut
	CondRFUnsupportedCreateVoters
	CondRFUnsupportedCreateData
	CondSeedHeldOnlyCopy
	CondExpandTooMany
	CondExpandDepth
	CondExpandStoreType
	CondExpandNoBucket
	CondOfBucketNotFound
	CondOfTypeWord
	CondRefIDType
	CondDocumentTooLarge
	CondWriteTooLarge
	CondMessageTooLarge
	CondExpandFieldProjected
	CondExpandWhereField
	CondExpandTooManyReads
	CondExpandFieldType
	CondPairReplaying
	CondUserExists
	CondRFUnsupportedAlterVoters
	CondRFUnsupportedAlterData
	CondAlterMemberNotActive
	CondAlterStillCopying
	// CondAlterLowerMemberNotActive and CondAlterLowerStillCopying are the refusals W1 and W2 of a
	// lowering.
	CondAlterLowerMemberNotActive
	CondAlterLowerStillCopying
	// CondAlterLowerDeadMemberHoldsCopies is W2 for a dead member's bits: nothing but remove-node
	// clears them, so waiting does not help and the text names the command that does.
	CondAlterLowerDeadMemberHoldsCopies
	CondCreateRF1JoinerHoldsPairs
	CondCreateMemoryJoinerHoldsPairs
	CondBucketIndexLost
	CondBucketIndexLostRead
	CondStaleSeedReport
	CondSchemaKeptMoving
	// CondLeaseLapsedRead is LEASE_LAPSED refused on a read: the node stopped serving, and
	// nothing was returned (BUG-0787).
	CondLeaseLapsedRead
	// CondNotOwnerRead is NOT_OWNER refused on a read: the read loses nothing, and the
	// developer is told where to send it, not what was written (BUG-0789).
	CondNotOwnerRead
	// CondSchemaNotCurrentRead is SCHEMA_NOT_CURRENT refused on a forwarded read whose field
	// the owner's declaration does not hold: the sender's declaration was old, and sending the
	// read again is the fix (BUG-0789).
	CondSchemaNotCurrentRead
	// CondDeclHolderSilent is DECL_UNAVAILABLE when the one member that holds the bucket document
	// did not answer the read: it names that member and the slot, so the developer knows which
	// node to look at (BUG-1042). CondDeclUnavailable stays for a path that knows no holder.
	CondDeclHolderSilent
	// CondNodeStopping is STOPPING: a node in a clean stop orders no new writes while its copies
	// catch up with what it already acknowledged.
	CondNodeStopping
	// CondLeaseNeverHeld is LEASE_LAPSED on a write to a node not yet granted a lease since it
	// started: it served nothing, so "stopped serving" and a lapse age would be false.
	CondLeaseNeverHeld
	// CondLeaseNeverHeldRead is CondLeaseNeverHeld on a read.
	CondLeaseNeverHeldRead
	// CondEntryBehindWrite is UNAVAILABLE on a write whose entry node has not applied the cluster's
	// committed schema and could not catch up inside its bound. <lag> says which step ran out.
	CondEntryBehindWrite
	// CondEntryBehindRead is CondEntryBehindWrite on a read.
	CondEntryBehindRead
	// CondClientDeclarationAhead is SCHEMA_NOT_CURRENT on a keyed request whose header carries a
	// declaration version above the node's after the node caught up with the cluster's committed
	// schema: no committed declaration has that version. CondClientDeclarationStale is the
	// other direction, a client below the node.
	CondClientDeclarationAhead
	// CondCommittedNotShown is UNAVAILABLE, tagged unknown, on the answer of a create or alter that
	// committed while the node that ran it had not published the committed schema version inside its
	// bound, so it cannot show the declaration yet.
	CondCommittedNotShown
	// CondFieldNotDeclaredUnnamedRead is CondFieldNotDeclaredUnnamed on a read: the request names
	// an undeclared field id, and sending the request again naming a declared field is the fix.
	CondFieldNotDeclaredUnnamedRead
	// CondDeclOwnerBehind is DECL_UNAVAILABLE when the member that stores a declaration has applied a
	// schema version below the one the asking member needs, so a table it read could miss a change made in
	// between: the asking member caches nothing and the request is sent again.
	CondDeclOwnerBehind
	// CondFieldIsStore is FIELD_TYPE when an operation that takes a scalar field (an update, a
	// scalar read) names a field the bucket declares as a store: the field exists, so "not declared"
	// and an alter that adds it would both mislead.
	CondFieldIsStore
	// CondSortType is FIELD_TYPE when a sort names a declared type with no order.
	CondSortType
	// CondSortValue is FIELD_TYPE when a document holds a value with no order.
	CondSortValue
	// CondSortLimitAboveMax is INVALID_ARGUMENT when a sorted limit is above 1,000.
	CondSortLimitAboveMax
	// CondSortCursor is INVALID_ARGUMENT when a cursor does not continue the sorted list.
	CondSortCursor
	// CondSortWithExpand is INVALID_ARGUMENT when sort and expand are combined.
	CondSortWithExpand
	// CondSnapshotEnded is SNAPSHOT_ENDED: a read, keepalive or close through a dump snapshot this
	// node no longer holds. <reason> says why; <fix> is empty or a clause that starts with "; ".
	CondSnapshotEnded
	// CondDuplicateKey is DUPLICATE_KEY: another document holds the value of a unique field.
	CondDuplicateKey
	// CondClaimPending is CLAIM_PENDING: a value of a unique field is claimed for a document that
	// does not hold it (yet, or any more), and the claim is too young to be taken over.
	CondClaimPending
	// CondClaimHolderExpired is CLAIM_PENDING for a value whose holder is stored but past its expire time:
	// it keeps the value until the sweep removes it, whatever the age of its claim.
	CondClaimHolderExpired
	// CondClaimExpired is CLAIM_EXPIRED: the document write came too long after its claim.
	CondClaimExpired
	// CondUniqueBuildDuplicate is DUPLICATE_KEY from an alter that asks for a unique index whose build found
	// two documents with one value.
	CondUniqueBuildDuplicate
	// CondEncryptionKeyLost is ENCRYPTION_KEY_LOST: every data member answered that it does not hold
	// the key of an encrypted database. <dump_file> and <new_name> are the words the restore command
	// is printed with.
	CondEncryptionKeyLost
	// CondValueUnreadable is VALUE_UNREADABLE for a stored value that failed authentication.
	CondValueUnreadable
	// CondValueNewerBuild is VALUE_UNREADABLE for a stored value a newer build wrote.
	CondValueNewerBuild
	// CondFilterOperator is INVALID_ARGUMENT when a filter holds an operator ($gt, $in, $or): a filter
	// is a set of equalities, so it would match nothing. <operator> names the operator and its field.
	CondFilterOperator
	// CondFilterType is FIELD_TYPE when a filter gives a value no document can hold in the field.
	CondFilterType
	// CondFieldIsID is FIELD_TYPE when a request names _id, which no bucket declares: the document
	// id is _id_, and an alter that adds _id would add a useless field.
	CondFieldIsID
)

// Kind says what a text's fix is, so the grammar check knows what to hold it
// to. Only KindCLI texts are checked against the CLI grammar.
type Kind uint8

// The kinds of fix a text can name.
const (
	// KindCLI quotes statements of the CLI grammar.
	KindCLI Kind = iota + 1
	// KindAPI quotes a driver call such as db.<bucket>.list().
	KindAPI
	// KindConfig quotes a configuration key such as cluster.stale_reads.
	KindConfig
	// KindInternal is node to node only and never shown to a client.
	KindInternal
	// KindNone names no command: the fix is to resend, wait or restart.
	KindNone
)

// String returns the kind's name in lower case, for example cli.
func (k Kind) String() string {
	switch k {
	case KindCLI:
		return "cli"
	case KindAPI:
		return "api"
	case KindConfig:
		return "config"
	case KindInternal:
		return "internal"
	case KindNone:
		return "none"
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

type conditionText struct {
	kind     Kind
	template string
}

// refusalTexts is the one table of exact texts. Placeholders are written
// <name> and are replaced from Text's args; the names are the conventions
// table's, with the few that were not identifiers (<e′>, <a, b, c>, a bare
// <n> used for two facts) given one.
var refusalTexts = map[Code]map[Condition]conditionText{
	CodeNotFound: {
		CondBucketNotFound:   {KindCLI, `no bucket named "<bucket>" in database "<db>". Run 'show buckets in <db>' to list what exists, or 'create bucket <bucket> { <Field> string }' to create it`},
		CondOfBucketNotFound: {KindCLI, `field "<field>" of bucket "<bucket>" is declared of "<target>", which does not exist in database "<tdb>". Nothing was created. Run 'show buckets in <tdb>' to list what exists, or 'create bucket <target> in <tdb> { <Field> string }' first, then run this create again`},
		// A read or write by bucket id that no declaration answers (BUG-0938): the bucket was dropped, or its
		// entry or declaration was lost with a member replaced with --accept-loss.
		CondBucketIndexLostRead: {KindCLI, `bucket id <id> of database "<db>" is not declared: no entry in <db>._buckets maps that id to a name, or the declaration it names is gone. Nothing was done. If the bucket was dropped, the id is stale and the request needs no action. If this follows a replace-node with --accept-loss, wait a minute and retry: each member that holds the bucket's declaration rebuilds a lost entry in the background. A bucket that 'show buckets in <db>' does not list lost its declaration with that member, and its slot stays held: dump the database, create it again at the replication factor you want, and restore the dump`},
		CondDocumentNotFound:    {KindAPI, `document "<id>" is not in <db>.<bucket>. Run 'db.<bucket>.list({limit: 10})' to see what exists, or 'db.<bucket>.insert({_id_: "<id>", <field>: <value>})' to create it`},
	},
	CodeInvalidArgument: {
		CondBadCursor:            {KindAPI, `cursor is not a valid list cursor for <db>.<bucket>: <reason>, so it cannot say where the last page ended. Start again with 'db.<bucket>.list()'`},
		CondLimitAboveMax:        {KindAPI, `limit <n> is above this release's maximum page of <max>. Run 'db.<bucket>.list({limit: <max>})' and continue with the cursor it prints`},
		CondLimitBelowOne:        {KindAPI, `limit <n> is not a page size: leave it out, or write 0, for the default <default>. Run 'db.<bucket>.list({limit: <default>})'`},
		CondSortShape:            {KindAPI, `sort is not a list of 1 to 4 fields, each written {<field>: 1} for ascending or {<field>: -1} for descending and none named twice: <reason>. Nothing was read. Run 'db.<bucket>.list({sort: [{<field>: -1}], limit: 100})'`},
		CondSortCursor:           {KindAPI, `cursor does not continue this sorted list of <db>.<bucket>: <reason>, so it cannot say where the last page ended. Start again without it: 'db.<bucket>.list({sort: <sort>, limit: 100})'`},
		CondSortLimitAboveMax:    {KindAPI, `limit <n> is above the <max> documents one page of a sorted list holds: each node keeps the page in memory while it reads the bucket. Run 'db.<bucket>.list({sort: <sort>, limit: <max>})' and continue with the cursor it prints`},
		CondSortWithExpand:       {KindAPI, `sort and expand are not taken in one list in this release. Nothing was read. Run 'db.<bucket>.list({sort: <sort>, limit: 100})', then read the documents it points at by id`},
		CondFilterOperator:       {KindAPI, `the filter uses <operator>, and a filter takes equality only: each field with the one value it must hold. Nothing was read. Run 'db.<bucket>.list({filter: {<field>: <value>}, limit: 100})' for one value, or 'db.<bucket>.list({limit: 100})' and compare the values in your program`},
		CondReadPreference:       {KindCLI, `read_preference is not an option: a read is answered by a node that can see a majority of voters, and the setting that would let any node answer is fixed off in this release. Read from a node that can see a majority of voters ('nodes' shows which are up)`},
		CondExpandTooMany:        {KindAPI, `expand names <n> fields and a call takes at most 8. Run the list with fewer fields in expand, or run it twice`},
		CondExpandDepth:          {KindAPI, `expand goes one level: "<bucket>" is itself expanded here. Nothing was read. Remove the inner expand, and read the next level with its own list`},
		CondExpandStoreType:      {KindAPI, `expand on a store list needs element keys, and a <type> has none. Nothing was read. Use a hashStore or a btreeStore, or read the ids with list and fetch them with get`},
		CondExpandNoBucket:       {KindAPI, `field "<field>" is not declared of any bucket. Run 'describe bucket <bucket> in <db>', or name the bucket: expand: {<field>: "<Bucket>"}`},
		CondOfTypeWord:           {KindCLI, `field "<field>" of bucket "<bucket>" is declared <type> of "<target>", and a reference holds the target's _id_, which is text in this build. Run 'create bucket <bucket> in <db> { <field> string of <target> }' and declare the reference as a string`},
		CondExpandFieldProjected: {KindAPI, `expand reads field "<field>" of <db>.<bucket>, and this call's fields leave it out, so every row would expand to nothing. Nothing was read. Add "<field>" to the fields of the call, or drop fields, and run it again`},
		CondExpandWhereField:     {KindAPI, `where on "<field>" cannot match: <why>. Nothing was read. Run 'describe bucket <bucket> in <db>' to list the declared fields, and name only those in where and in the fields of the expansion`},
		CondExpandTooManyReads:   {KindAPI, `this call would read <n> distinct documents to expand, and a call reads at most <max>. Nothing was read. Run the call with a smaller limit, or expand fewer fields`},
		CondExpandFieldType:      {KindAPI, `expand reads field "<field>" of <db>.<bucket> as the far id, and <why>. Nothing was read. Run 'describe bucket <bucket> in <db>' to list the fields and expand a string field; to expand the keys of a store, list the store with expand`},
		CondRefIDType:            {KindAPI, `field <field> of <db>.<bucket> refers to <target> and holds ids as text; this value is not text. Nothing was written. Send the target's _id_ as a string`},
		// A document is not split: it travels to its owner and to every copy in one message, and a
		// member sends at most peer.DefaultMaxMessageBytes. Refusing it here is the only answer that
		// keeps the document off one copy and the owner's peers out of the suspect list.
		CondDocumentTooLarge: {KindNone, `document "<id>" in bucket "<bucket>" in database "<db>" is <size>, and the largest document a cluster member can forward or replicate is <limit>. Nothing was written. Keep the file on your own storage and store a pointer document that says where it is (see Large file stores in the user guide)`},
		// The same bound seen from a write that is not an insert (an update, a verb) and from a forward that the
		// transport refused for its size; neither knows a document id to name.
		CondWriteTooLarge:   {KindNone, `this write carries <size>, and the largest write a cluster member can forward or replicate is <limit>. Nothing was written. Send smaller values, or keep the file on your own storage and store a pointer document that says where it is (see Large file stores in the user guide)`},
		CondMessageTooLarge: {KindNone, `this write is larger than a cluster member can send another member (the limit is <limit>). Nothing was written. Send smaller values, or keep the file on your own storage and store a pointer document that says where it is (see Large file stores in the user guide)`},
	},
	CodeUnavailable: {
		CondEntryBehindWrite:        {KindCLI, `<node> has not caught up with the cluster's committed schema yet (<lag>), so it cannot check the fields of this write to <db>.<bucket>. Nothing was written. Send the write again in a moment: a retry with the same request id is safe. Or send it through another node. If it keeps failing, run 'nodes' to see whether <node> is still starting or cut off from the others`},
		CondEntryBehindRead:         {KindCLI, `<node> has not caught up with the cluster's committed schema yet (<lag>), so it cannot say which fields <db>.<bucket> declares. Nothing was read. Run the command again in a moment, or send it through another node. If it keeps failing, run 'nodes' to see whether <node> is still starting or cut off from the others`},
		CondCommittedNotShown:       {KindCLI, `the <statement> of <db>.<bucket> was committed, but <node> is still publishing schema version <v>, so it cannot show the result yet. Do not run the statement again. Run 'describe bucket <bucket> in <db>' in a moment to see it`},
		CondPoisonedLog:             {KindCLI, `writes to "<db>.<bucket>" are paused on <node>: the write at position <epoch>:<seq> could not be appended to the retained log (<cause>). Nothing was acknowledged and no position was consumed; the slot resumes after the node restarts and replays. Run 'show replication for <db>.<bucket> slot <slot>' to list the paused slots, and 'nodes' to see the node`},
		CondDeclarationWriteFailed:  {KindCLI, `<op> <db>.<bucket>: the declaration write was confirmed by <c> of <rf> copies, and a declaration must be durable on every copy that is ready to serve it before a schema change is published, so the change was not committed and nothing was altered. Nothing was changed. Retry in a few seconds; 'show replication for <db>._buckets slot <slot>' lists the copies that are behind and 'nodes' shows whether they are down, and a database whose replication factor is above the copies that can be ready is set back with 'alter database <db> { replication_factor: <n> }'`},
		CondForwardWriteUnreachable: {KindCLI, `this node forwarded the write to <owner>, which owns its slot, and could not reach <owner> (the connection failed, or <owner> is in backoff after a recent failure). Whether the write was applied is UNKNOWN: <owner> may have applied it before the connection broke. Run 'nodes' to see <owner>, then retry with the same request id, which is safe`},
		CondForwardWriteTimedOut:    {KindCLI, `this node forwarded the write to <owner>, which owns its slot, and the forward timed out: the request's time ran out before <owner> answered. Whether the write was applied is UNKNOWN: <owner> may have applied it, or may still apply it. Run 'nodes' to see <owner>, then read the document back, or retry with the same request id, which is safe`},
		CondForwardReadTimedOut:     {KindCLI, `this node forwarded the read to <owner>, which owns its slot, and the forward timed out: the request's time ran out before <owner> answered. Nothing was changed. Run 'nodes' to see <owner>, then retry in a few seconds`},
		CondForwardReadUnreachable:  {KindCLI, `this node forwarded the read to <owner>, which owns its slot, and could not reach <owner> (the connection failed, or <owner> is in backoff after a recent failure). Nothing was changed. Run 'nodes' to see <owner>, then retry in a few seconds`},
		// Node to node, and shown to an operator in a handoff, catch-up or seeding status line: a
		// pair whose boot replay has not finished holds acknowledged writes above its applied
		// position, so the position is withheld instead of answered low.
		CondCreateRF1JoinerHoldsPairs:       {KindCLI, `database "<db>" was not created: <node> is joining and already holds pairs, and a database at replication factor 1 would hold its activation (this build cannot hand the only copy of a slot to a joining node). Nothing was created. Wait until the join finishes ('status seeding' on <node> follows it), or create the database at a factor of 2 or more with 'create database <db> { replication_factor: 2 }'`},
		CondCreateMemoryJoinerHoldsPairs:    {KindCLI, `memory database "<db>" was not created: <node> is joining and already holds pairs, and a memory database keeps one copy and would hold its activation (a memory database is refused any factor above 1). Nothing was created. Wait until the join finishes ('status seeding' on <node> follows it), then run 'create database <db>' again`},
		CondAlterMemberNotActive:            {KindCLI, `database "<db>" was not changed: member <node> is <state>, and a raise now would make copies whose owner may not hold the data. Nothing was changed. Run 'nodes' to see it; raise again once every member is active (a joining member that holds no pairs yet does not block a raise)`},
		CondAlterStillCopying:               {KindCLI, `database "<db>" is still copying to its replication factor <rf>: <missing> of <total> slot copies are not ready yet. Nothing was changed. Run 'describe database <db>' to follow it, and raise again when it shows every copy ready`},
		CondAlterLowerMemberNotActive:       {KindCLI, `database "<db>" was not changed: member <node> is <state>, and a lowering now could drop the copy that holds writes the others lack. Nothing was changed. Run 'nodes' to see it, then run 'alter database <db> { replication_factor: <n> }' again once every member is active (a joining member that holds no pairs yet does not block it)`},
		CondAlterLowerStillCopying:          {KindCLI, `database "<db>" is still copying or retiring copies (<ready> of <total> copies ready, <stray> waiting to be deleted), so its replication factor is not lowered yet: a copy that is dropped now could be the only one that holds recent writes. Nothing was changed. 'describe database <db>' shows the copies ready and 'status seeding <db>' on each member lists the copies it still has to delete; run 'alter database <db> { replication_factor: <n> }' again once both are done`},
		CondAlterLowerDeadMemberHoldsCopies: {KindCLI, `database "<db>" was not changed: member <node> is dead and still holds <stray> copies of it, which only removing the member clears, and a lowering cannot tell whether one of them is the only copy of recent writes. Nothing was changed. Run 'remove-node <node>' once the node will not come back, then run 'alter database <db> { replication_factor: <n> }' again`},
		CondPairReplaying:                   {KindCLI, `slot <slot> of database <db> on node <node> is replaying its log after a restart and gives no position until that has finished. Nothing was changed. Ask again in a few seconds; 'nodes' shows whether the node that holds the bucket's declaration is up`},
		// In a catch-up or handoff status line (BUG-0938; a read or write by bucket id uses CondBucketIndexLostRead): the
		// entry that maps the id to its name is missing (a member replaced with --accept-loss held it, or the bucket was dropped).
		CondBucketIndexLost: {KindCLI, `bucket id <id> of database "<db>" is not declared: no entry in <db>._buckets maps that id to a name, so the declaration it would be applied under cannot be found. Nothing was applied. If the bucket was dropped, the request is stale and needs no action. If a member was replaced with --accept-loss, the entry may be gone with it: each member that holds the bucket's declaration rebuilds the entry in the background, so run 'show buckets in <db>' and retry in a minute. A bucket that 'show buckets in <db>' does not list lost its declaration with that member, and its slot stays held: dump the database, create it again at the replication factor you want, and restore the dump`},
	},
	CodeResultTooLarge: {
		CondResultTooLarge: {KindAPI, `list <db>.<bucket>: the first document alone is <n> bytes and a document is never split, so the page cannot be built. Read it by key: 'db.<bucket>["<id>"].get()'`},
	},
	CodeFieldType: {
		CondFieldNotDeclared:            {KindCLI, `field "<field>" is not declared in <db>.<bucket>, and a bucket stores only declared fields (declared: <declared>). Run 'alter bucket <bucket> { add <field> <type> }' to declare it, or correct the field name`},
		CondFieldNotDeclaredUnnamed:     {KindNone, `field id <field> is not declared in <db>.<bucket>, which stores only declared fields (declared: <declared>). The field may have been retired, or the write may name an id no declaration ever had. Check the bucket's declared fields with describe bucket, and send the write again naming one of them`},
		CondFieldIsStore:                {KindCLI, `field "<field>" in <db>.<bucket> is a store, not a scalar field, so this operation cannot use it as one (scalar fields: <declared>). Nothing was changed. Run 'db.<bucket>["<id>"].<field>.<verb>()' <storetask>, or name one of the scalar fields`},
		CondFilterType:                  {KindAPI, `field "<field>" in <db>.<bucket> is declared <type> and the filter gives <kind>, so no document can match. Nothing was read. Send <field> as <type>: run 'db.<bucket>.list({filter: {<field>: <value>}, limit: 100})'`},
		CondFieldIsID:                   {KindAPI, `field "_id" is not declared in <db>.<bucket>: the document id is _id_, with an underscore on both sides. Nothing was done. Run 'db.<bucket>["<id>"].get()' to read one document by its id, or write _id_ where this request says _id`},
		CondSortType:                    {KindAPI, `field "<field>" in <db>.<bucket> is declared <type>, and a <type> has no order a sort can use (types with an order: null, bool, int32, int, double, number, datetime, string, binary, uuid, objectid, any). Nothing was read. Sort by another field, for example 'db.<bucket>.list({sort: [{_id_: 1}], limit: 100})', or run 'db.<bucket>.list({limit: 100})' and sort the pages in your program`},
		CondSortValue:                   {KindAPI, `document "<id>" in <db>.<bucket> holds <kind> in "<field>", which has no order a sort can use, so the list cannot be sorted by "<field>". Nothing was returned. Run 'db.<bucket>["<id>"].get()' to see the value, then sort by another field, or store "<field>" as a value with an order (a decimal as an int of cents or a double; never NaN or an infinity)`},
		CondFieldNotDeclaredUnnamedRead: {KindNone, `field id <field> is not declared in <db>.<bucket>, which stores only declared fields (declared: <declared>). The field may have been retired, or the request may name an id no declaration ever had. Check the bucket's declared fields with describe bucket, and send the request again naming one of them`},
	},
	CodeDocumentExists: {
		CondDocumentExists: {KindAPI, `document "<id>" is already in <db>.<bucket>, and insert never replaces. Run 'db.<bucket>.upsert({_id_: "<id>", …})' to replace it, or 'db.<bucket>["<id>"].get()' to read what is there`},
	},
	CodeNotOwner: {
		CondNotOwner: {KindNone, `node <node> is not the owner of "<id>" in <db>.<bucket> at epoch <e>: <owner> owns slot <slot>. Nothing was written. Send it to <owner>, or to any node and let it forward`},
		// The same refusal on a read, which wrote nothing either (BUG-0789).
		CondNotOwnerRead: {KindNone, `node <node> is not the owner of "<id>" in <db>.<bucket> at epoch <e>: <owner> owns slot <slot>. Nothing was returned. Send it to <owner>, or to any node and let it forward`},
	},
	CodeStaleEpoch: {
		CondStaleEpoch: {KindCLI, `slot <slot> of <db> is owned by <owner> at epoch <e> and this request carried epoch <e_seen>, so the two sides disagree and nothing was applied (a table older than the node, and a node that learned a higher epoch from a frame, both land here). Refresh with 'show placement for <id> in <db>.<bucket>' and retry`},
	},
	CodeOwnerDown: {
		CondOwnerDown: {KindCLI, `<op> <db>.<bucket>: <owner> owns <n> of the 8192 slots this call must read and did not answer, so a partial result would look complete. Nothing was returned. Run 'nodes' to see <owner>; retry in a few seconds, or replace it: run 'replace-node <owner>' on a member and start <owner> on an empty ring directory with the line it prints`},
	},
	CodeNoQuorum: {
		CondNoQuorum: {KindCLI, `this node cannot see a majority of the cluster's <v> voters (its last confirmed majority round was <age>), so it refuses reads and writes: what it holds may be missing acknowledged writes. Run 'nodes' to see which voters are down, and retry when a majority answers`},
	},
	CodeRFUnsupported: {
		CondRFUnsupported: {KindCLI, `replication factor <rf> needs at least 3 voters, at least <rf> of them holding data; this cluster has <v> voters and <d> data members. Run 'nodes' to see the members, add a data node (run 'join-token' on a member and start the new node with the line it prints), or set 'alter database <db> { replication_factor: <n> }'`},
		// A create that is refused did not make the database, so the alter form cannot be
		// its fix: the two create texts name only the command that works, and only the
		// condition that failed.
		CondRFUnsupportedCreateVoters: {KindCLI, `replication factor <rf> needs at least 3 voters, and this cluster has <v>. Nothing was created. Run 'nodes' to see the members, add a voter (run 'join-token' on a member and start the new node with the line it prints), then re-run 'create database <db>'`},
		CondRFUnsupportedCreateData:   {KindCLI, `replication factor <rf> needs at least <rf> data members, and this cluster has <d>. Nothing was created. Run 'nodes' to see the members, add a data node (run 'join-token' on a member and start the new node with the line it prints), then re-run 'create database <db>'`},
		// An alter that is refused changed nothing, so it names the alter that works once the
		// cluster has what the factor needs.
		CondRFUnsupportedAlterVoters: {KindCLI, `replication factor <rf> needs at least 3 voters, and this cluster has <v>. Nothing was changed. Run 'nodes' to see the members. A witness is the way to add a voter now: it holds no data and is not held back by a database at replication factor 1. Run 'join-token --witness' on a member, start a node with cluster.witness: true (HOARDDB_CLUSTER_WITNESS=true) and the line the statement prints, then run 'alter database <db> { replication_factor: <n> }' again`},
		CondRFUnsupportedAlterData:   {KindCLI, `replication factor <rf> needs at least <rf> active data members, and this cluster has <d>. Nothing was changed. Run 'nodes' to see the members. A data node must exist for each copy, and a data node can join only while no database is at replication factor 1, so a cluster whose database keeps one copy cannot add a data node in place. Today the way to a second copy is to dump the database with hoarddb dump, create it again at the factor you want with 'create database <db> { replication_factor: <n> }' on a cluster that has <rf> data nodes, and restore it with hoarddb restore`},
	},
	CodeLeaseLapsed: {
		CondLeaseLapsed: {KindCLI, `node <node> stopped serving reads and writes <lapsed_ms> ms ago because it could not renew its lease (step_down_ms <step_down_ms>). Nothing was written. Run 'nodes': the cluster elects an owner for the slot, then retry; 'show placement for <id> in <db>.<bucket>' names it`},
		// The same refusal on a read: the figures are the same, and a read wrote nothing
		// (BUG-0787).
		CondLeaseLapsedRead: {KindCLI, `node <node> stopped serving reads and writes <lapsed_ms> ms ago because it could not renew its lease (step_down_ms <step_down_ms>). Nothing was returned. Run 'nodes': the cluster elects an owner for the slot, then retry; 'show placement for <id> in <db>.<bucket>' names it`},
		// A node not yet granted a lease since it started has served nothing: it says so, and that
		// the first grant usually follows within a heartbeat or two.
		CondLeaseNeverHeld:     {KindCLI, `node <node> has not yet been granted a lease since it started. Nothing was written. Retry in a moment; if this persists, run 'nodes' to see whether the cluster has a leader and this node is active`},
		CondLeaseNeverHeldRead: {KindCLI, `node <node> has not yet been granted a lease since it started. Nothing was returned. Retry in a moment; if this persists, run 'nodes' to see whether the cluster has a leader and this node is active`},
	},
	CodeEpochFenced: {
		CondEpochFenced: {KindInternal, `refused <kind> from <node> at epoch <e>: this node is at epoch <e_seen>`},
	},
	CodeSeqGap: {
		CondSeqGap: {KindInternal, `refused position <e>:<n> for slot <slot> of <db> from <node>: this copy is at <e>:<m>, and <e>:<next>…<e>:<last> are missing. Catching up; no client action`},
	},
	CodeLogBelowHorizon: {
		// The text names the command that shows the copy, so its kind is cli. It promises neither that the copy
		// starts by itself nor that the slot is served meanwhile: a reseed can be refused, and a slot whose
		// owner is the node behind, or that keeps one copy, is not served until the copy is done.
		CondLogBelowHorizon: {KindCLI, `cannot catch <node> up for slot <slot> of <db> from the log of <source>: it needs the records from <need_pos> and the log's oldest record for the slot is <oldest_pos>. This log cannot bring <node> level: the slot has to be copied whole to <node> from a member that holds it. Until that is done, a slot <node> holds a copy of is served by its owner, and a slot <node> owns is not served. Run 'status seeding' on <node> to see the copy`},
	},
	CodeStateMoved: {
		CondStateMoved: {KindCLI, `refused: the cluster state moved to state_seq <n> while this command was built on <m>. Nothing was changed. Re-run it ('nodes' prints the current state_seq)`},
	},
	CodeConflict: {
		// A SEEDED or RETIRE built for an earlier life of a member (BUG-0970): a replace or a return cleared that
		// life's bits, and the report would set them again. The reporter reads its records again by itself.
		CondStaleSeedReport: {KindCLI, `seed report of <node> was built for incarnation <got> and <node> is at incarnation <committed> now, so it describes a life this cluster no longer counts and changed no bits. Nothing was changed. The node reports again from the pairs it holds now, so no action is needed; run 'nodes' to see its incarnation, and 'status seeding' on the node to follow the report`},
		CondConflict:        {KindCLI, `node "<node>" is still <state> at epoch <e>, so a replacement cannot take its identity: two nodes writing as <node> would both own its slots. Stop it and wait for it to be declared down ('nodes' shows the state), then run 'replace-node <node>' on a member and start <node> on an empty ring directory with the line it prints`},
	},
	CodeClusterMismatch: {
		CondClusterMismatch: {KindCLI, `node "<node>" belongs to cluster <node_cluster>… but this node belongs to cluster <this_cluster>…. To move it here, run 'join-token' on a member of this cluster and start <node> on an empty ring directory with the line it prints; it keeps none of its own state and its documents are re-seeded`},
	},
	CodeNotADataNode: {
		CondNotADataNode: {KindCLI, `node "<node>" is a witness: it holds the cluster state and a vote, and no documents. Send this to a data node ('nodes' marks each node data or witness)`},
	},
	CodeSchemaNotCurrent: {
		// The re-run is quoted as a complete alter statement; a bare
		// 'alter bucket <bucket> in <db>' is not one the grammar accepts.
		CondSchemaNotCurrent: {KindCLI, `<db>.<bucket> is not writable: its declaration is at schema version <d> and the database's schema_version is <s>, so a field may have been added, retired or removed since it was read and this operation would use the wrong ones. Nothing was written. The owner already re-read the declaration once and the bucket's own table moved, so retrying will not help: run 'describe bucket <bucket> in <db>' to see the declaration in force, and if an alter of the bucket was interrupted, run the same 'alter bucket <bucket> { add <field> <type> }' again to finish it`},
		// The same refusal when the node can no longer name the bucket or its database (the cache
		// dropped the entry, or the bucket was dropped meanwhile): it still carries both versions
		// and says what to do, and names no id because an id is not something a developer typed.
		CondSchemaNotCurrentUnnamed: {KindNone, `a bucket this operation addressed is not writable: its declaration is at schema version <d> and the database's schema_version is <s>, so a field may have been added, retired or removed since it was read and this operation would use the wrong ones. Nothing was written. This node cannot name the bucket now, which usually means it was dropped; list your database's buckets with show buckets, check the one you wrote to with describe bucket, and send the operation again`},
		// A forwarded read whose field the owner's declaration does not hold: the sender's copy of
		// the declaration is older than the owner's, so the read was not answered and sending it
		// again once the owner's copy is fetched answers it (BUG-0789).
		CondSchemaNotCurrentRead: {KindCLI, `<db>.<bucket> changed while this read was on its way: the copy of the declaration this node holds does not declare the field the read names, because the copy the sender has is older. Nothing was returned. Send the read again: this node refreshes its copy of the declaration by itself, and the retry is answered; 'describe bucket <bucket> in <db>' shows the fields in force`},
		// The owner re-admitted the request MaxReAdmissions times and each time another alter or
		// drop in the database had moved schema_version again, while the request's own bucket
		// never changed. A retry is the fix, so the text says so and blames no table.
		CondSchemaKeptMoving: {KindCLI, `<db>.<bucket> was not served: other buckets of database "<db>" were altered or dropped while this request waited, <n> times in a row, and this node re-read the declaration of <bucket> each time (the database's schema_version is now <s>). Nothing was changed, and <bucket> itself did not change, so it is safe to send the same request again. Run 'describe bucket <bucket> in <db>' to see its fields`},
		// The ring handler's own refusal of a write built on a declaration the bucket has since left
		// behind: the client learns the bucket again and sends the write once more.
		CondClientDeclarationStale: {KindCLI, `<db>.<bucket> changed after this client read it: the client holds declaration version <d> and the table in force is version <s>, so a field may have been added or retired and this write might use the wrong ones. Nothing was written. Read the bucket again and send the write once more, which the hoardDB drivers do by themselves: 'describe bucket <bucket> in <db>' shows the fields in force`},
		CondClientDeclarationAhead: {KindCLI, `the client holds declaration version <d> of <db>.<bucket>, which is newer than any the cluster has committed (version <s> is in force). Nothing was done. Run 'describe bucket <bucket> in <db>' and send the request again; a hoardDB driver does that by itself`},
	},
	CodeBucketDropping: {
		CondBucketDropping: {KindCLI, `bucket "<bucket>" in database "<db>" is being dropped: its slots are being swept, and a dropping bucket accepts no reads or writes. Run 'show buckets in <db>' to watch it leave the list; the name is free when the sweep finishes and the declaration is deleted`},
	},
	CodeDeclUnavailable: {
		CondDeclUnavailable: {KindCLI, `cannot read the declaration of bucket "<bucket>" in database "<db>": the node that stores it did not answer in time (it may be busy, or down), and this node holds no cached declaration for that name. Nothing was written. Run 'nodes': if every member is active, run 'status' on each node: Serving: ok means the read was only slow, so send the write again; a member that is not active is the one to bring back`},
		// It blames nobody: the holder may be busy, or its answers lost on the way (BUG-0770), and a
		// copy of the slot is not read instead because it cannot be proved current (BUG-1042).
		CondDeclHolderSilent: {KindCLI, `cannot read <what> in database "<db>": it is stored on <holder>, in _buckets slot <slot>, and <holder> did not answer the read this node sent it in time (<cause>): it may be busy, or its answers may not be reaching this node. This node holds no cached copy. Nothing was written. Run 'nodes': if <holder> is active, run 'status' on <holder>: Serving: ok means the read was only slow or lost on the way, so send the request again; if <holder> is not active, it is the one to bring back`},
		// Written by the asker, as the holder-silent text is: the owner answered, but from a version below the asker's.
		CondDeclOwnerBehind: {KindCLI, `<owner> stores the declaration of bucket "<bucket>" in database "<db>" and has applied schema version <v>; this node is at <a>, so the declaration it would cache could miss a change made in between. Nothing was read or changed. Send the request again: the Go driver retries DECL_UNAVAILABLE by itself. If it keeps failing, run 'nodes' to see whether <owner> is active, then 'status' on <owner>: a node cut off from the cluster's leader stays behind until it can reach it again`},
	},
	CodeBucketExists: {
		CondBucketExists: {KindCLI, `bucket "<bucket>" already exists in database "<db>". Run 'show buckets in <db>' to see it, or 'describe bucket <bucket> in <db>' to see its fields and the version it was created with`},
	},
	CodeReservedName: {
		CondReservedName: {KindCLI, `"<name>" cannot be a bucket name: names beginning with "_" are reserved for system buckets, and every database has the system bucket _buckets, which holds the declaration of each bucket. Run 'show buckets in <db>' to list the buckets you can create, or choose a name without a leading underscore`},
	},
	CodeBucketIDCollision: {
		CondBucketIDCollision: {KindCLI, `could not claim a free bucket id for "<bucket>" in database "<db>" after 3 draws; nothing was created. Retry 'create bucket <bucket> in <db> { … }': every attempt draws fresh ids`},
	},
	CodeSeedNotHeld: {
		CondSeedNotHeld:       {KindCLI, `slot <slot> of database "<db>" is <state> on this node, and only a seeding or stalled slot can be restarted, so nothing was changed. Run 'status seeding <db> <slot>' to see it, or 'nodes' to see which node owns the slot`},
		CondSeedNotHeldForget: {KindCLI, `slot <slot> of database "<db>" has no record on this node, so there is nothing to forget and nothing was changed. Run 'status seeding' to list the slots this node keeps a record of, or 'nodes' to see which node owns the slot`},
	},
	CodeReplaceTargetHasData: {
		CondReplaceTargetHasData: {KindCLI, `node "<node>" cannot be replaced: the node at <addr> holds cluster state, so it did not lose its data. Nothing was changed. Restart it as it is and it rejoins by itself ('nodes' shows it active again); replace-node is for a node started again on an empty ring directory`},
	},
	CodeMintFailed: {
		CondMintFailed: {KindAPI, `insert could not mint an _id_: <reason>. Nothing was written. Retry, or supply one: 'db.<bucket>.insert({_id_: "<id>", <field>: <value>})'`},
	},
	CodeSeedHeld: {
		CondSeedHeldOnlyCopy: {KindCLI, `slot <slot> of database "<db>" is retired on this node and no other member has confirmed a copy covering the fence (yet), so this node may hold the only copy of its data, and forgetting it lets the next seed of this slot delete the range. Nothing was changed. Run 'status seeding <db> <slot>' to see what the deletion gate waits for, or 'seeding forget <db> <slot> anyway' to forget it regardless`},
		CondSeedHeld:         {KindCLI, `slot <slot> of database "<db>" is <state> on this node, and a forget removes only a retired record, so nothing was changed. Run 'status seeding <db> <slot>' to see it, or 'seeding retry <db> <slot>' to start the slot again from a fresh cut`},
	},
	CodeUserExists: {
		CondUserExists: {KindCLI, `create user "<user>" was not applied: a user named "<user>" already exists, so nothing was changed. Run 'user describe <user>' to see it, or choose another name`},
	},
	CodeStopping: {
		CondNodeStopping: {KindCLI, `node <node> is stopping and orders no new writes while its copies catch up with what it has already acknowledged (stop_drain_ms <ms>). This attempt was not written. Send the write again with the same request id, which is safe: <node> answers again after it restarts, and the cluster moves its slots to another copy once it is committed down. Run 'nodes' to see where <node> stands`},
	},
	CodeDuplicateKey: {
		CondDuplicateKey:         {KindAPI, `<op> <db>.<bucket> "<id>": <field> = <value> is already held by document "<holder>", and <field> is unique. Nothing was written. Change the value, run 'db.<bucket>.update({_id_: "<holder>", $set: {…}})' to change that document instead, or 'db.<bucket>.delete({_id_: "<holder>"})' to remove it`},
		CondUniqueBuildDuplicate: {KindAPI, `the index on <field> of <db>.<bucket> cannot be unique: documents "<id>" and "<holder>" both hold <field> = <value>. Nothing was indexed and the index was removed. Change or delete one of them ('db.<bucket>.update({_id_: "<holder>", $set: {…}})' or 'db.<bucket>.delete({_id_: "<holder>"})'), then ask again with add_index of an alter_bucket that names <field> unique`},
	},
	CodeClaimPending: {
		CondClaimPending:       {KindAPI, `<op> <db>.<bucket> "<id>": <field> = <value> was claimed <age> ms ago for document "<holder>" by a write that has not completed, or whose release of this value has not arrived, and a claim younger than 90 s is never taken over. Nothing was written. Retry in a moment; 'db.<bucket>["<holder>"].get()' shows whether it holds the value`},
		CondClaimHolderExpired: {KindAPI, `<op> <db>.<bucket> "<id>": <field> = <value> belongs to document "<holder>", which is past its 'expire at' time but not removed yet, and an expired document keeps its values until it is removed: a change of the bucket's expiry would bring it back. Nothing was written. Retry in a moment; 'db.<bucket>["<holder>"].get()' says that the document expired for as long as it is still stored`},
	},
	CodeClaimExpired: {
		CondClaimExpired: {KindNone, `<op> <db>.<bucket> "<id>": the claim of <field> = <value> is <age> s old (or was stamped in this node's future), and a document write must land within 30 s of its claim, or another document may have taken the value. Nothing was written. Send the write again with a new request id`},
	},
	CodeSnapshotEnded: {
		CondSnapshotEnded: {KindNone, `dump snapshot <id> is no longer held by node <node>: <reason>. Nothing was read. Run the dump again<fix>.`},
	},
	CodeEncryptionKeyLost: {
		CondEncryptionKeyLost: {KindCLI, `Database "<db>" cannot be read: every data node of this cluster answered that it does not hold the encryption key (key id <key_id>), so no node can decrypt it, and this release cannot recover a key from a backup of a data directory. If you have a dump, run hoarddb restore <dump_file> --db <db> --as <new_name> to load it into a new database: the name "<db>" and its disk space stay taken. 'describe database <db>' lists what each node answered.`},
	},
	CodeValueUnreadable: {
		CondValueUnreadable: {KindNone, `Database "<db>", bucket "<bucket>": a stored value of document "<doc>" failed authentication on node <node> and was not returned. Read it through another node, or re-seed <node> as "Add a node to a cluster" in the user docs describes.`},
		CondValueNewerBuild: {KindNone, `Database "<db>", bucket "<bucket>": a value on node <node> was written by a newer hoardDB build than <node> runs. Nothing is corrupt. Upgrade <node> to the build the rest of the cluster runs.`},
	},
	CodeCorruptKey: {
		CondCorruptKey: {KindNone, `the store holds a key in bucket id <bucket_id> whose id component does not decode: unknown tag 0x<tag> at offset <offset>, so this node's store is damaged; nothing was changed`},
	},
}

var placeholder = regexp.MustCompile(`<[A-Za-z][A-Za-z0-9_]*>`)

// Template returns the text of a condition with its placeholders still in
// place. ok is false when the code has no such condition.
func Template(c Code, cond Condition) (string, bool) {
	entry, ok := refusalTexts[c][cond]
	return entry.template, ok
}

// KindOf returns what the condition's fix is. ok is false when the code has
// no such condition.
func KindOf(c Code, cond Condition) (Kind, bool) {
	entry, ok := refusalTexts[c][cond]
	return entry.kind, ok
}

// Conditions returns the conditions of a code in ascending order.
func Conditions(c Code) []Condition {
	conds := make([]Condition, 0, len(refusalTexts[c]))
	for cond := range refusalTexts[c] {
		conds = append(conds, cond)
	}
	sort.Slice(conds, func(i, j int) bool { return conds[i] < conds[j] })
	return conds
}

// Text returns the exact text of one condition of the code, with every
// <name> replaced from args. A placeholder with no argument is left as
// written, so a missing argument shows in the output instead of hiding. A
// condition the code does not have returns one fixed text naming the code.
func (c Code) Text(cond Condition, args map[string]string) string {
	entry, ok := refusalTexts[c][cond]
	if !ok {
		return fmt.Sprintf("%s has no such condition: this is a hoardDB bug, please report it with the command you ran", c)
	}
	return placeholder.ReplaceAllStringFunc(entry.template, func(token string) string {
		if argument, given := args[token[1:len(token)-1]]; given {
			return argument
		}
		return token
	})
}
