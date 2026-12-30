# Changelog

## Unreleased

## v0.10.0 (2026-12-30)

### Added

- **`join_token`, and a `replace_node` that names no address.** `AdminJoinToken`, `RingAdminRequest.TTLSeconds`, `List`
  and `Revoke` make, list and cancel join tokens, and `replace_node` with only a node id makes a token bound to that
  member. The result of both is one or more lines of at most `MaxTokenResult` (4,096) bytes; a new token's result holds its
  secret, so never log it. `ring-constants.json` and `ring-inputs.json` are regenerated, and `ringvec` takes
  `ttl_seconds`, `list` and `revoke`. The server takes them at cluster version 11.
- **`create_global_index`:** `AdminCreateGlobalIndex`, `RingAdminRequest.Kinds`, `RingAdminReply.GlobalIndex` and the
  state word `AdminIndexDropping`. `ring-constants.json` and `ring-inputs.json` are regenerated, and `ringvec` takes
  `kinds`. The other global-index commands are not encoded yet.
- **The members of a list and a count by an index.** `RingListRequest` gains `By`, `Range` and `Reverse`,
  `RingCountRequest` gains `By` and `Range`, and `RangeBound` is the bound, with the server's checks and words. `RingReply`
  gains `FilteredAfterIndex` and `Kinds`, `RingAdminReply` gains `OrderedBuilt`, and a page of a list by an ordered index
  carries a cursor of up to 5,147 bytes. `ring-constants.json` and `ring-inputs.json` are regenerated, and `ringvec`
  takes `by`, `range` and `reverse`. No byte of the wire changes: the server has sent and taken them since cluster version 9.

## v0.9.0 (2026-12-28)

### Changed

- **The refusal texts that said how to add or replace a node name `join-token` and `replace-node <node>`.** They are
  the texts of `OWNER_DOWN`, `RF_UNSUPPORTED`, `CONFLICT` and `CLUSTER_MISMATCH`, in the words of a server at cluster
  version 11, which refuses `join` and `--key-id`. The codes are unchanged. `v1.json` gains nine rows for the
  join-token statements; this module does not encode `join_token` yet.

### Added

- **The index members of `RING_ADMIN`.** A reply that describes a bucket with an index was refused as not
  canonical, so no driver could use the bucket. `RingAdminReplyField` gains `Index`, `IndexState`, `IndexBuilt`
  and `IndexFailure`, and `RingAdminReply` gains `Indexes` and `GlobalIndexes`. `RingAdminField.Index`,
  `RingAdminRequest.Indexes`, `AddIndex` and `DropIndexes` declare and drop indexes, with the server's checks and
  words. The five `AdminIndex...` constants are the index and state words. `v1.json` gains four rows,
  `ring-constants.json` and `ring-inputs.json` are regenerated, and `ringvec` takes `index`, `indexes`,
  `add_index` and `drop_indexes`. The server takes them at cluster version 9.

## v0.8.0 (2026-12-26)

This module is in beta: a release may change or remove API. What is new here needs a server at cluster version 9,
which no released server has yet.

**With hoardDB server v1.4.0:** every request in "Added" is refused and changes nothing, and the one-row
`alter_cluster` reply of that server no longer decodes, although the server has changed `stale_reads`.

### Added

- **The bucket-wide nearest: `RingNearest.Filter`, `IsBucketNearest` and `IsVectorWord`.** A nearest (read
  class `0x8A`) with no document id searches a vector field across the documents of a bucket.
  `RingRead.EncID` is nil and the codec writes the one byte `0x00` where the document id goes, a name length of
  0, and `[filterLen:4][filter]` after the vector. `Filter` is one BSON document of equality matches of at most
  `MaxAggregateFilterBytes` (1 MiB), or nil. The codec refuses a name behind the marker and a filter or an empty
  name with a document id, and a store nearest is written byte for byte as before. The reply is a nearest
  reply: `Elements` are whole documents with one score each, and `Keys` is absent. `IsVectorWord` reports a
  field type a bucket-wide nearest takes. `v1.json` gains the server's four rows `ring bucket: nearest ...`,
  `ring-inputs.json` is regenerated and `ringvec` takes `nearest.filter`. The server takes the form at cluster
  version 9.
- **The `vector` type word, `MaxVectorDimensions` and `CheckVectorValue`.** A `create_bucket` or `alter_bucket`
  field may be `vector` or `vector(n)`, `n` from 1 to `MaxVectorDimensions` (4096) in decimal with no sign and no
  leading zero. A form that differs only in case or spacing is refused naming the canonical word, and any other
  form with the range sentence, on encode and on decode, in the server's words. `CheckVectorValue` holds a
  binary value to the rule of the server's write door: subtype `0x00`, a whole number of little-endian float32
  values, the declared count, every value finite. `ring-constants.json` gains `vector` in the scalar words and
  the limit; `vector-type.json` is new and carries every spelling and value with this module's verdict, for the
  drivers that cannot import it. The server takes the word at cluster version 9.
- **Sorted lists, cluster settings, `show_members` and cancelled leaves.** `RingListRequest.Sort` writes and
  reads the sort member (`sort` after `fields`, 1 to 4 single-field documents with int32 1 or -1), and the
  request decoder refuses an empty, repeated, five-key or out-of-shape sort and a sorted cursor on a plain list.
  `AdminAlterCluster` takes any of the eight settings in canonical order plus `reset`, and
  `AdminShowClusterSettings` and `AdminShowMembers` decode and encode their replies; `RingAdminRequest.Cancel`
  is leave's optional cancel. `ring-constants.json` and `ring-inputs.json` are regenerated.
- **The bucket-wide aggregate read: `AggregateReadBucketSum`, `AggregateReadBucketSumBy`,
  `AggregateReadBucketCountBy` (kinds 4 to 6 of read class `0x8B`) and `RingAggregateRead.Filter`.** A bucket kind
  sums or counts a store field over every document of a bucket. It names no document: `RingRead.EncID` is nil and
  the codec writes the one byte `0x00` where the document id goes, then `[filterLen:4][filter]` after the cursor.
  `Filter` is one BSON document of equality matches of at most `MaxAggregateFilterBytes` (1 MiB), or nil. A page
  of kinds 5 and 6 holds at most `BucketAggregateMaxLimit` (1,000) values; kind 4 takes no limit and no cursor.
  The codec refuses the marker or a filter on kinds 0 to 3 and a document id on kinds 4 to 6, and kinds 0 to 3
  are written byte for byte as before. The reply carries `Scanned` alone, the elements the server read, and
  `Skipped` with an aggregate is refused. `ring-constants.json` and `ring-inputs.json` are regenerated and
  `ringvec` takes `aggregate.filter`. The server takes these kinds at cluster version 9; an older server refuses
  kind 4 by name and nothing is read.
- **`AdminDropDatabase` (`drop_database`), `RingAdminReply.GrantsKept` and `LoginsKept`.** The request is
  `{cmd, database, confirm}`: `RingAdminRequest.Confirm` repeats `Database` byte for byte, and the codec refuses
  a drop whose confirm is missing or another name, with a text that says what to send and that nothing was
  dropped. The reply is `{database_id, state: "dropping", grants_kept, logins_kept}` and both counts are always
  written: a drop removes no grant, so a database created later under the name takes them on. A driver sends the
  command once and never repeats it by itself, because a repeat could drop a new database of that name. A
  server without the command answers "is not an admin command" and drops nothing.
- **`RingAdminRequest.Encryption`, `RingAdminReply.Encryption` and `RingAdminDatabase.Encryption`.** A
  `create_database` may ask for a database whose stored values are sealed under a key of its own: the request
  writes `encryption: true` after `durability`, and a create that asks for none is the document every earlier
  module sent. The replies of `create_database` and `describe_database` name `encryption` after `durability`,
  and a `show_databases` row names it after `rf`, each only for an encrypted database, so an absent member reads
  as not encrypted. The codec refuses the member on any other command or reply. The server takes it at cluster
  version 9 and refuses the statement until the feature is turned on.
- **`CodeEncryptionKeyLost` (`0x30`, `ENCRYPTION_KEY_LOST`, exit 2) and `CodeValueUnreadable` (`0x31`,
  `VALUE_UNREADABLE`, exit 2)**, with their texts `CondEncryptionKeyLost`, `CondValueUnreadable` and
  `CondValueNewerBuild`. No node of the cluster holds the database's key, or a stored value did not open on the
  node that answered. Neither clears by itself, so a driver never sends the request again. An older module shows
  them as `UNKNOWN(0x30)` and `UNKNOWN(0x31)`. `ring-constants.json` and `ring-inputs.json` are regenerated and
  `ringvec` takes `admin.encryption`.

- **`CodeDuplicateKey` (`0x0F`, `DUPLICATE_KEY`), `CodeClaimExpired` (`0x2E`, `CLAIM_EXPIRED`) and
  `CodeClaimPending` (`0x2F`, `CLAIM_PENDING`)**, the refusals of a write to a unique field, with their texts. An
  older module shows them by number.

### Changed

- **`RingAdminSetting.Value`, `Was` and `Default` are `any`, no longer `bool`.** They hold a `bool` for
  `stale_reads`, an `int32` for `probe_failures` and an `int64` for the other settings; `Was` is nil in a
  `show_cluster_settings` reply. Code that read them as `bool` needs a type assertion.
- **An `alter_cluster` reply must hold all eight settings rows.** A reply with fewer is a decode error.
- **`CondSortNotSupported` and `CondAlterLowering` are gone.** The sort conditions (`CondSortShape` and the
  others that start with `CondSort`) and the lowering conditions (`CondAlterLowerMemberNotActive`,
  `CondAlterLowerStillCopying`, `CondAlterLowerDeadMemberHoldsCopies`) replace them.
- **`checkDropConfirm`'s texts name what is dropped.** `drop_bucket`'s two refusals keep their bytes.
- **The vector row `ring admin refused: an unknown command` sends `no_such_command`**, because `drop_database`,
  the word it sent before, is now a command.

## v0.7.0 (2026-12-22)

### Added

- **`RingAdminNode.Waiting`, `WaitingFor`, `WaitingLeftMS` and `WaitingMembers`.** `describe_node` of a member
  whose pairs wait for a down member answers the top-level `waiting`, `waiting_for` and `waiting_left_ms` after
  `catch_up`, and `waiting_members` when it waits for more than one. The codec reads and writes them, and refuses
  them without `catch_up` or with `waiting` 0. `catch_up.held` includes the waiting pairs. A release older than
  this drops the members and reads the rest of the reply unchanged.
- **`AdminAlterCluster` (`alter_cluster`), `RingAdminRequest.StaleReads`, `RingAdminReply.Settings` and
  `RingAdminNode.StaleReads`.** `alter_cluster` sets the cluster setting `stale_reads`: the request is
  `{cmd, set: {stale_reads: bool}}` and the reply `{cmd, node_id, state_seq, settings[{key, value, was, default,
  source}]}`. The codec refuses another setting, a value that is not a boolean, `reset` and an empty `set`, each
  naming `alter cluster { stale_reads: on }` and `... off }`. `describe_node` carries `stale_reads: true` while it
  is on and leaves it out while off. `ring-constants.json` and `ring-inputs.json` are regenerated, and `ringvec`
  takes `set` in an admin intent.
- **The dump session: `AdminDumpOpen`, `AdminDumpKeepalive`, `AdminDumpClose` and `RingReadOptions.Snapshot`.**
  `dump_open` pins one snapshot on every ranked data member not down, optionally of the databases it names (1 to
  `MaxDumpDatabases`, 256), and answers `RingAdminReply.Dump` with the 16-byte session id. A list, get,
  get_fields, store list or store count carries that id in `Snapshot` and is answered from the snapshot. It goes
  with neither `Local` nor `Expand`, and every other read refuses it by name. The server takes these at cluster
  version 8.
- **`CodeSnapshotEnded` (`0x2D`, `SNAPSHOT_ENDED`, exit 2)** and its text, `CondSnapshotEnded`: the snapshot a read
  named has ended and nothing was read. An older module shows it as `UNKNOWN(0x2D)`.

## v0.6.0 (2026-12-10)

### Added

- **`CodeStopping` (`0x2C`, `STOPPING`, exit 8) and `ServingStopping`.** The refusal of a node in a clean stop: it is
  sent before the write is ordered, so nothing was written and a resend under the same request ID is safe. The code
  table carries its text (`CondNodeStopping`), and the `describe_node` codec accepts the serving word `stopping`,
  which an older module refuses. `ring-constants.json` is regenerated.
- **`RingError.WriteOutcome` and the type `WriteOutcome`** (`WriteNotApplied`, `WriteApplied`, `WriteUnknown`). A
  node writes `write_outcome` as the last member of the ring error frame, after `detail`, on an `UNAVAILABLE` that
  answers a keyed write or an operation of a batch. The codec encodes and decodes it, on any registered code, and
  refuses a word outside the three, an empty string, a value that is not a string and a member that is not last,
  each with a refusal that names `write_outcome`. A frame without the member decodes as before, with an empty word,
  which a caller reads as unknown. A wire release older than this drops the member on its lenient path and reads
  the rest of the frame unchanged.

## v0.5.0 (2026-12-09)

### Added

- **`RingAdminRequest.Durability` on `create_database` and `alter_database`.** `create_database` takes
  `"durable"` or `"buffered"` (`AdminDurabilityDurable`, `AdminDurabilityBuffered`), written only when it is named,
  after `storage`; a buffered database keeps one copy and answers a write before its log entry is fsynced. The
  `create_database` and `describe_database` replies carry `Durability` after `storage` for a buffered database only,
  so an empty one is durable. `alter_database` takes exactly one of `RF` and `Durability`, and `Durability` accepts
  only `"durable"`; a request that names both or neither is refused before a frame is sent.
- **`sync_database`: `AdminSyncDatabase`.** The request is `Database` and nothing else; the reply is `DatabaseID` and
  `SyncedNodes`, the members that made their log durable. An `alter_database` that made a database durable answers
  `Durability` `"durable"` and `SyncedNodes` after `copies_total`, and no other alter carries either. The codec
  refuses a reply that names one without the other.
- `RingAdminReply.SyncedNodes`, and `ringvec` takes `durability` in its admin form.

### Changed

- The codec now accepts the `durability` member the server writes for a buffered database; a build without it
  refused a buffered create or describe reply as a layout it did not know.

## v0.4.0 (released 2026-12-09)

### Added

- **`upgrade_status` and `finalize`: `AdminUpgradeStatus`, `AdminFinalize` and `RingAdminReply.Upgrade`.**
  `upgrade_status` asks every member what it can run and answers a `RingAdminUpgrade`: the cluster version, the
  next and the common version (left off the wire when zero), the rows left out, and up to 64 rows with a member's
  build, its lowest and highest version, whether it is ready and why not. `Ready` and `Total` count every member
  the report is about, the omitted rows included: `Total` is the rows plus `Omitted`, and the codec refuses a
  `ready` above `total` or a `total` that is not the two added. `finalize` takes the version to move to.
- **`RingAdminRequest.Confirm`.** The name a `drop_bucket` repeats: it must equal `Bucket` byte for byte, it is
  written right after `bucket`, and only `drop_bucket` takes it. `RingAdminRequest.To` is the cluster version a
  `finalize` moves to (1 to 255); both are refused on any other command.
- **`remove_node` takes `accept_loss`, like `replace_node`.** It acts on a member that held the only copy of some
  pairs, whose documents are then lost; without it the leader refuses the removal and names the pairs. It is
  written only when true.

### Changed

- **A `drop_bucket` request without `Confirm` is refused by the codec, and so is one whose `Confirm` is another
  name.** `EncodeRingAdmin` refuses an empty `Confirm` and a name that is not `Bucket` byte for byte instead of
  choosing the name itself, so a caller cannot drop a bucket by accident; nothing is sent and nothing is dropped.
  This is a break: a caller that sends `Bucket` alone now gets an error before a frame leaves. A server older than
  the member refuses the new request as a layout it does not know.
- **A membership request that writes `accept_loss` as false is refused for `remove_node` and `replace_node`.**
  The wire leaves `accept_loss` absent unless it is true, as it leaves `witness` absent, and a request that writes
  the default is refused by name rather than accepted as the same thing.

### Tests

- **The shared vector corpus (`testdata/driver-vectors/v1.json`, 310 rows) gained 17 rows and was regenerated by
  the server's generator, not edited.** The 17 are 14 for `upgrade_status` and `finalize`, 2 for `drop_bucket`'s
  `confirm` and 1 for `remove_node`'s `accept_loss`. All 91 existing rows that changed did so in
  `request.allowed_fields`, which gains `confirm`, `expect_bucket_id` and `to` (the members the codec accepts);
  86 of them changed in nothing else, the two `drop_bucket` rows also gained `confirm` in `payload_hex` and
  `payload_json`, the catch-up row took a new request id (the generator now builds it after the `remove_node`,
  upgrade and drop rows, so no earlier id moves), and the notes of `remove_node` and "a join that accepts a loss" name the widened `accept_loss`
  rule. The golden sha256 moved with exactly those rows.
