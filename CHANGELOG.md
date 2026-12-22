# Changelog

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
