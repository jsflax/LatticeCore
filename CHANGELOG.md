# Changelog

## [4.0.8] - 2026-12-12

### Fixed

- Fixed a Sync v2 batch-rollback crash in `sync_v2_applier::apply_instruction()`
  when applying server-ID instructions (`ids_are_server_ids == true`) against a
  partial local schema (such as a web observer registering only `ToolEvent` while
  the server streams full room models, link tables like
  `_ChatMessage_ToolEvent_tools` / `_AgentAction_Agent_agent`, `@Union` tables
  like `_RoutingSignal`, geo-list tables, or forward-compatible extra columns).
  Previously, `resolve_table()` and `resolve_col()` threw
  `wire_error("unknown table_id in sync_v2_applier")` /
  `wire_error("unknown col_id in sync_v2_applier")`, rolling back the entire
  SQLite transaction on `BOOTSTRAP_END` and `STREAM_TX`. When
  `ids_are_server_ids == true`, unknown server `table_id`s (including unknown
  `rhs_type_id` on virtual link tables) now return `false` cleanly and unknown
  server `col_id`s are skipped (`continue`), while `scope_enter` still traverses
  `sub_instructions` and `ids_are_server_ids == false` preserves strict
  `wire_error` enforcement for local IDs. Regression test
  `SyncV2Integration.PartialSchemaSkipsUnknownServerTablesLinksUnionsAndColumns`.

## [4.0.6] - 2026-12-07

### Fixed

- Fixed an AB-BA deadlock in `database::execute(sql)` (empty-params multi-statement
  batch path) when racing a concurrent exclusive writer transaction (such as
  `synchronizer_v2::handle_bootstrap_end()` applying a bootstrap snapshot while
  another thread calls `sync_v2_list_scopes()` / `ensure_sync_v2_tables()`).
  Previously, `database::execute()` acquired `statement_scope` (`sqlite3_db_mutex`)
  before calling `execute_statement()` -> `wait_for_foreign_exclusive_writer()`,
  inverting the lock order against `begin_exclusive_writer_transaction()` ->
  `execute_statement()` -> `statement_scope`. Both `database::execute()` and
  `database::execute_statement()` now enforce the single lock order
  (`wait_for_foreign_exclusive_writer()` before `statement_scope`, retrying if a
  foreign exclusive writer acquires ownership during the narrow handoff window)
  and never block on `exclusive_cv_` while holding `sqlite3_db_mutex`. Regression
  test `SyncV2Integration.MultiStatementExecuteDoesNotDeadlockWithExclusiveWriter`.

## [4.0.5] - 2026-12-05

### Fixed

- Fixed `ScopedStorage.Epoch9ToEpoch10MigrationBackfillsOrdScopeKeyAndUpgradesUnique`
  on Linux (Ubuntu Noble SQLite 3.45.1), where `~database()`'s one-time
  `PRAGMA optimize` created `sqlite_stat1` during close after the test captured
  `PRAGMA schema_version`, and post-ctor dynamic-table migration DDL had not yet
  settled the schema fingerprint marker. The test now settles the post-migration
  fingerprint before asserting the write-free reopen fast path.

## [4.0.4] - 2026-12-05

### Fixed

- Added RAII constructor rollback cleanup (`ctor_rollback_guard` /
  `rollback_partial_construction()`) to all three `lattice_db` constructors.
  Previously, if a constructor threw after `instance_registry::register_instance()`
  (most notably when a `read_only` open raced a concurrent writer creating a new
  SQLite file and `setup_cross_process_notifier()` threw `no such table: AuditLog`),
  C++ skipped `~lattice_db()`, leaving the freed `lattice_db*` permanently in
  `instance_registry` with `guard_->alive == true` (and leaking the cross-process
  notifier thread and `alive_count()`). The next writer commit on that path then
  called `fire_invalidation_hooks_local()` (`pthread_mutex_lock`) on freed/reused
  heap memory, causing glibc `malloc(): unsorted double linked list corrupted`
  and writer deadlocks. Regression tests
  `BridgeCacheConfiguration.FailedReadOnlyOpenOnUninitializedFileDoesNotLeakInstanceRegistry`
  and `BridgeCacheConfiguration.ConcurrentReadOnlyProbeDuringInitialWriteOpenDoesNotLeakOrCorrupt`.

## [4.0.3] - 2026-12-05

### Fixed

- Fixed re-entrant `key_cache_` iterator invalidation in `LatticeCache::evict()`
  by retaining locked `shared_ptr`s and retired keys until after `mutex_` unlocks,
  and made `LatticeBridge.hpp` `last_error_` `static thread_local`. Regression test
  `BridgeCacheConfiguration.EvictConcurrentWithDestructionDoesNotCorruptKeyCache`.

## [4.0.2] - 2026-12-05

### Fixed

- `swift_lattice_ref::hash_value()` (Swift `LatticeBackend.identityHash`) now
  returns a process-unique, never-reused `swift_lattice::instance_id()` instead
  of the instance address. 4.0.1 started freeing destroyed `swift_lattice`
  storage, so a new handle could be allocated at a destroyed handle's address
  and inherit its identity, letting identity-keyed Swift caches (notably
  `Lattice.withCurrentReadScope`'s per-scope query-shape cache) serve stale
  results to the new handle. Regression test
  `BridgeCacheConfiguration.InstanceIdentityIsNeverReusedAfterAddressReuse`.

## [3.1.3] - 2026-11-22

### Added

- Additive `LatticeCAPI` `1.2.0` (`LATTICE_CAPI_VERSION = 1002000`, feature
  `"background_sync"`) managed background sync and finite `sync_once` surface for
  Kotlin/Native, Android JNI, and C consumers:
  - Tail fields `background_sync_managed` and `sync_autostart` on size-prefixed
    `lattice_sync_options_t` (preserving binary compatibility with older callers),
    plus `lattice_db_is_background_sync_managed` and
    `lattice_db_current_background_sync_generation`.
  - Bounded finite sync `lattice_db_sync_once` and `lattice_sync_once` returning
    `lattice_sync_once_result_t` (`COMPLETED`, `BUDGET_EXHAUSTED`,
    `ALREADY_RUNNING`, `UNAVAILABLE`) with deterministic private-transport and
    SQLite settlement before returning.
  - Thread-safe cancellation tokens (`lattice_sync_cancellation_create`,
    `lattice_sync_cancellation_cancel`, `lattice_sync_cancellation_is_cancelled`,
    `lattice_sync_cancellation_release`) and `lattice_db_cancel_background_sync`
    for immediate background worker / coroutine cancellation.
  - Foreground/background lifecycle controls `lattice_db_suspend_background_sync`
    and `lattice_db_resume_background_sync` so applications retain open primary
    database handles across background suspension without stranding WebSocket
    sessions or `.sync.lock` descriptors.

## [3.1.2] - 2026-11-21

### Added

- Additive `LatticeCAPI` `1.1.0` (`LATTICE_CAPI_VERSION = 10100`) surface for
  Kotlin/Native and Android JNI bindings while keeping `sizeof(lattice_property_t)`
  and `sizeof(lattice_schema_t)` frozen:
  - Sum-type unions (`LATTICE_KIND_UNION = 5`, `lattice_union_descriptor_t`,
    `lattice_union_value_create` / `release` / `get_case` / typed field getters
    and setters, `lattice_object_get_union` / `set_union`).
  - Parallel schema extensions (`lattice_property_ext_t` with `no_history`,
    `column_name`, and `union_type`; `lattice_schema_ext_t` with compound unique
    `lattice_unique_constraint_t`; `lattice_db_open_v2`; and
    `lattice_object_create_with_schema_v2`).
  - Additive tail fields on `lattice_sync_options_t` (`replication_slot`,
    `audit_log_retention_entries`, `wss_pinned_cert_sha256`, `read_only`,
    `target_schema_version`, `migration_callback`, `migration_user_data`, and
    `allow_blessed_file_reads`).
  - Pluggable WebSocket leaf-certificate SHA-256 pinning and deterministic
    lifecycle teardown callbacks (`lattice_websocket_client_set_configure_pin`,
    `lattice_websocket_client_set_on_destroy`).

### Fixed

- Guard zero-argument format strings in `lattice::log_impl` with `"%s"` so
  Android NDK Clang 18 (`-Werror=format-security`) compiles `LatticeCore` cleanly.

## [3.1.1] - 2026-11-13

### Fixed

- Linux and Android file paths share one process-wide inotify instance and
  polling thread instead of allocating an instance per path. Each path retains
  its own callback worker, so a blocked callback does not block the poller or
  callbacks for other paths. Subscriptions sharing a signal-file watch retire
  independently; the watch ends when its last subscriber stops.
- On Linux and Android, a later open of the same path retries an inactive
  listener, including failed setup or an explicitly stopped listener. A direct
  registry lookup for an owned path can also retry it. A registry lookup with
  no open store now returns null rather than creating an orphan listener.
  Invalidated watches and failed poll/read generations stop reporting that
  they are listening. Apple keeps the 3.1.0 behavior: existing registrations
  are not restarted by lookup or another open, and an unowned file-path lookup
  may create a listener.
- Linux callback capture cleanup runs outside notifier lifecycle and worker
  state locks. Final-owner retirement does not join a callback while holding
  the registry or slot lock.

### Compatibility and limits

- Linux and Android still require one watch and callback worker per active
  path. Watch quotas, file-descriptor limits, memory and event queues remain
  relevant. The shared descriptor and poll thread last for the process lifetime.
- Recovery requires a later same-path open or explicit registry lookup; it is
  not automatic for a lone long-lived store. Successful retry does not queue
  catch-up or promise replay of notifications missed while unavailable. Store
  open does not raise a new error for failed listener setup; native
  `is_listening()` remains the availability check.
- Fork without exec is unsupported after the process has initialized the Linux
  or Android notification service. The child inherits service state without
  its poll thread and must exec before opening or using stores. Closing all
  parent stores before the fork does not reset the process-lifetime service.

## [3.1.0] - 2026-11-12

### Added

- SQL union-view queries can include a source opened read-only with an older
  column subset. Every missing column must be nullable or have a declared
  default, and no primary, identity or UNIQUE-index key may be missing.
  Validation reads the source schema through its own connection before any
  ATTACH operation.
- Each union arm projects columns by name, so different physical column orders
  retain their values. A permitted absent column uses its declared SQL default
  or NULL; an existing NULL remains NULL. Admission and projection do not ALTER
  or migrate the source table.
- File-backed sources configured read-only retain that policy on the receiver's
  attachment aliases and after connection reopening. SQLite rejects writes
  through those aliases. Explicit receiver checkpoints target `main` and
  writable aliases by name, leaving read-only source WAL files untouched even
  when already fully backfilled. Receiver cleanup retains the read-only policy.
  The explicit `checkpoint()` result reports frame counts summed over `main`
  and writable aliases. On a store opened read-only, `checkpoint()` does no work
  and reports not busy and not complete.

### Compatibility and limits

- Writable column-set mismatches, missing keys, extra or renamed columns, and
  required columns without defaults remain refused. A missing-column subset
  is also refused when an expression key's dependencies cannot be established
  from column metadata. For admitted sources, equal-column and attached-only
  SQL projection is unchanged. The read-only source-form restrictions below
  also apply when the schemas have equal columns.
- Explicit attachment of writable sources retains the 3.0.0 tolerance for
  an SQLite alias that is already in use; connection reopening remains strict.
  A read-only source does not adopt an SQLite alias already in use; the attach
  fails with SQLite's alias error.
  If attachment fails on a later connection, cleanup
  detaches only aliases created by that attempt and preserves existing ones.
- There is no new storage-format epoch or public API change relative to 3.0.0.
  The one-way storage changes and ordinary-open behavior documented for 3.0.0
  still apply.
- Compatibility is provided by the SQL union views. Uncached typed-object
  getters still query the physical source table. Reading a column absent from
  that table fails with a missing-column SQL error in C++. Sealed bridge
  getters record the error and return a type fallback, such as zero, false or
  an empty string; a failed optional-presence check can appear as nil in Swift.
  Geographic-bounds and union-property bridge getters are not sealed: their
  missing-column SQL error propagates instead of returning a fallback. A C++
  exception crossing into Swift can terminate the process. These getters must
  not be used for columns absent from the attached physical table. None of
  these typed reads supplies the union projection's declared default.
  Typed missing-column reads remain separate follow-up work.
- Filtered vector searches and filtered full-text searches made through the
  bridge's combined query apply filters to each source's physical table.
  If a participating legacy source has the corresponding search index but lacks
  a referenced filter column, the whole search returns
  no rows and its count is zero, including otherwise matching receiver rows.
  The bridge records the missing-column query error. Per-arm search projection
  remains separate follow-up work.
- Read-only attachment adds four source-form refusals relative to 3.0.0.
  Each is refused before any ATTACH, with an error identifying the unsupported form:
  - A source with no backing file: private memory, fileless temporary, or named
    shared-memory databases.
  - A source path with a repeated URI parameter or any parameter other than
    `mode`, `cache` or `vfs`.
  - A source handle that is already closed.
  - The same path already attached in the other access mode.
  Writable sources, including named memory databases, retain their existing
  attachment access policy and the explicit-attachment alias tolerance above.

## [3.0.0] - 2026-11-12

This release changes stored data one way. The first writable open of a store
by 3.0.0 moves it to storage epoch 9 and installs writer guards, even when
that open then fails in a later step. After that a build with an older core
cannot write to the store, and neither can a raw SQLite connection. There is
no downgrade path. Read the Compatibility section before the first open of an
existing store.

The release also bounds sync uploads by bytes, stops and redials a download
that could not be applied in full, reads legacy wire integers as 64 bits, and
adds download-only sync, a stable sync identity, certificate pinning, strict
and no-create opens, local metadata and pending-write rescue.

### Compatibility
- iOS 15 and 16 remain declared but have not been tested for 3.0.0.
- **Storage is one-way.** The storage epoch moves from 7 to 9. The first
  ordinary writable open of a store creates or rebuilds `_lattice_sync_outbox`
  in a 12-column shape, creates `_lattice_local_metadata_v1` and
  `_lattice_applied_receipts` when absent, and installs `BEFORE INSERT`,
  `BEFORE UPDATE` and `BEFORE DELETE` guard triggers named
  `_lattice_writer_v9_<table>_<operation>` on every ordinary table in the
  main database. Tables that Lattice does not manage are included. Virtual
  tables, shadow tables and `sqlite_*` tables are not.
- The guards call a SQL function, `lattice_storage_writer_epoch()`, that only
  a 3.0.0 connection registers. After the cutover a build with an older core
  cannot insert, update or delete rows in the store, and a raw SQLite
  connection cannot either. The statement fails with an error that names the
  missing function, not a version. Expect the ordinary writable open of an
  older build to fail on a cut-over store too, because that open writes
  bookkeeping rows. This was read from the source and not run against every
  older release. There is no downgrade path. The only way back is a copy of
  the store made before the first open.
- The cutover commits before the Swift bridge runs its own schema pass and
  migration callbacks. A writable open that fails after that point has still
  cut the store over. A failure inside the core pass rolls back, and the
  store is not cut over.
- Read-only opens, dynamic (schema-from-file) opens, strict existing-schema
  opens and attached databases do not cut a store over. The guards are row
  triggers and do not block DDL. A file copy or SQLite backup of a cut-over
  store carries them.
- Upgrade and restart every process that shares a store together. A process
  still running an older build cannot write after the cutover, and its sync
  owner expects outbox columns that no longer exist.
- The first ordinary writable open refuses when a 2.5.x filtered outbox
  cannot be carried over: a channel holds more than 4096 receipts or more
  than 8 MiB, or a receipt is malformed or larger than 8 MiB. The error text
  names the cause.
  It contains `Sync outbox predecessor` in every case but one: a late budget
  check reads `Migrated outbox metadata exceeds retained channel budget`.
  A channel over the predecessor budget reports
  `Sync outbox predecessor exceeds retained channel budget`.
  Size and budget refusals name the audit id, wire id and table.
  A failed migration rolls back its schema and receipt changes, so the
  store stays in its previous format. The open may still change the journal
  mode or checkpoint the file, so the bytes on disk can differ. A store that
  2.5.1 could open before this refusal can still be opened with 2.5.1.
  For still-configured channels whose valid pending receipts exceed these
  limits, open the store with 2.5.1, let those receipts be delivered and
  acknowledged, and then retry the upgrade. Receipts of a channel that is
  no longer configured cannot be delivered that way and stay in the outbox;
  they are subject to the same migration checks and budget errors. 3.0.0
  provides no recovery call for them. A single 2.5.x receipt over 4 MiB can
  migrate if its encoded frame fits within 8 MiB and its channel passes the
  8 MiB retained-byte checks, which count all retained entries and their
  metadata.
- **Rebuild everything together.** Rebuild Core, the Swift bridge, the C API
  and every bridge consumer against 3.0.0. `configuration`, `sync_config`,
  `server_sent_event`, `sync_transport`, `generic_sync_transport`,
  `std_thread_scheduler` and the synchronizer changed layout. No C ABI symbol
  was added or removed. `lattice_schema_format_epoch()` now returns 9.
- Source changes for C++ consumers: `sync_config` has a new first member, so
  positional aggregate initialization breaks. `sync_transport` has a new
  virtual `configure_certificate_pin` with a default. The enum
  `server_sent_event::type` has a new `floor_reset` case, and
  `database::open_mode` has a new `read_write_existing` case.
  `instance_guard::tls_depths()` is replaced by `tls_frames()`. The protected
  `synchronizer_base` helpers `classify_delete`, `classify_insert_or_update`,
  `ensure_sync_outbox`, `stage_sync_delivery`, `query_sync_outbox`,
  `sync_outbox_sources` and `acknowledge_sync_outbox` are removed. `count`,
  `query_rows`, `query_union_rows`, `query_audit_log_for_sync` and the
  `database` constructors gained trailing defaulted parameters.
- **Wire format.** The frames this version sends use the same kinds and keys
  as 2.5.1, and there is no version negotiation. A 3.0.0 peer and a 2.5.x
  peer or relay can still exchange rows, within the integer, row size and
  schema notes in this section.
- **Row size limit.** Sync uploads are now bounded by bytes. 2.5.1 had no
  byte limit. An ordinary frame holds at most 4 MiB of encoded audit JSON,
  and at most 8 MiB may be unacknowledged at a time. On an unfiltered
  channel, a row larger than an ordinary batch is sent alone when the
  encoded entry plus its singleton frame envelope fits within 8 MiB.
  An entry that exceeds that combined limit is refused. The row is not
  sent, it stays pending, and the rows behind it on that channel wait.
  Rows ahead of it are still sent.
- The sync error handler receives one of two texts for a refused row. When
  the stored audit record is over 8 MiB the text is `Sync audit row
  <globalId> (id <id>) in table <table> exceeds materialized byte limit`.
  This check runs first. When only the encoded row with its envelope is over
  8 MiB the text is `Sync audit row <globalId> (id <id>) in table <table>
  exceeds encoded byte limit (8 MiB)`. Filtered channels have further texts.
  Every text names the table. Match on the table and the row id, not on the
  whole sentence.
- BLOB columns travel as hex, so 8 MiB encoded is about 4 MiB of raw BLOB
  data. Filtered channels must also fit the durable receipt within 8 MiB: its
  encoded entry, source and wire identifiers, table and row identifiers,
  routing key, and fixed metadata charge all count. Their largest admitted
  entry therefore depends on those values and can be smaller than the
  unfiltered singleton limit. These bounds apply to what the core sends
  over WebSocket and IPC and to the receipts it stores.
- The core does not check the size of the rows it receives. A row over 8 MiB
  that an older peer or a relay sends is applied. A store that forwards
  received rows to another channel then meets the send limit on that channel,
  and that channel waits behind the row.
- On a filtered channel a filtered model may have at most 128 relationship
  tables (link and list tables), and table names and row ids over 4096 bytes
  are refused. The sync error handler receives `Sync parent exceeds 128
  relationship-table limit` or a text that ends `exceeds byte limit`. 2.5.1
  had no such limits.
- **Receive recovery.** When a download frame cannot be applied in full, a
  continuous WebSocket channel now stops receiving on that connection,
  reports the error and redials from the committed checkpoint. The checkpoint
  is the last entry of the contiguous applied prefix. Frames already queued
  on the old connection are dropped. The sync error handler receives exactly
  `Download incomplete: applied N of M entries; reconnecting from the
  committed checkpoint.` with the two counts filled in. 2.5.1 logged a
  warning and kept receiving.
- A frame that cannot be parsed takes the same path, with the text `Download
  incomplete: failed to parse server message: <detail>; reconnecting from the
  committed checkpoint.` This includes a frame kind this version does not
  know. 2.5.1 reported `Failed to parse server message: <detail>` and kept
  the connection. Update code that matches sync error text.
- An exception while a download frame is handled or applied, for example a
  storage error, takes the same path. The text is `Download incomplete:
  <detail>` with the same ending. 2.5.1 reported `WebSocket message handling
  failed: <detail>` for errors on the transport thread. Errors raised while a
  frame was applied were only logged by the default scheduler.
- On a channel with no WebSocket URL (IPC, or a transport injected without a
  URL) the same failures end with `; waiting for sender retry.` and do not
  redial. In a finite sync cycle the cycle fails and the handler receives the
  cause with no suffix. One finite case keeps the 2.5.1 text: a frame that
  cannot be parsed after the cycle received its catch-up marker is reported
  as `Failed to parse server message: <detail>` and does not fail the cycle.
- Browser (Emscripten) builds do not redial on their own. After one of these
  download failures the channel stays stopped until the application
  reconnects it.
- A custom `sync_transport` must accept `connect()` while its previous
  connection is still open. The redial does not call `disconnect()` first.
- **Relay refusals.** A relay frame `{"rejected": "<reason>"}` is now
  reported as its own error, `Sync upload rejected: <reason>`, through the
  sync error handler, the bridge receive error and the C API last error. It
  acknowledges nothing, does not move the checkpoint and does not restart the
  download. It fails a finite cycle. 2.5.1 treated it as an unparsable frame.
- **`floorReset` frames** are accepted as information only. They change no
  rows, checkpoint, upload state or finite-cycle state, and the error handler
  no longer fires for them. `floorReason` is required and must be a string.
  The bridge and C API receive calls return no ids and no error for one. A
  `floorReset` or `floorReason` key on any other frame is refused.
- **Legacy integers.** Integers on wire kind 0 are now read as 64 bits and
  keep kind 0 when sent again. 2.5.1 read them as 32 bits. Both ends of a
  sync pair need this version to exchange larger values intact. Values
  already narrowed by an older reader are not repaired.
- The C ABI version value remains 1.0.0 in this release.
- **C API links.** `lattice_object_get_object` now returns NULL when the
  object has no link, and when the link row exists but the linked row is
  gone. It used to return a handle to an empty object. Check for NULL before
  using the result: `lattice_object_get_table_name` and
  `lattice_object_to_json` return NULL for a NULL object, and passing NULL to
  `lattice_object_set_object` clears the destination link.
  `lattice_object_has_value` can be true while the getter returns NULL,
  because it tests the link row only.
- `lattice_object_get_link_list` on an unmanaged object now returns an empty
  list when no list is staged for the field. It used to return NULL. That
  list is not attached to the object, so appends to it are not kept.
- **No-create opens.** With `configuration::create_if_missing` set to false,
  a writable open of a missing file fails with the ordinary open error and
  creates no database file. An existing file is opened and migrated as usual.
  The dedicated sync connection, IPC writer connections and writer reopens
  inherit the flag. The flag is part of the bridge cache key. A cached handle
  is returned without checking the file again.
- Bridge opens that differ in upload mode, certificate pin, sync identity,
  authentication mode or file-creation policy no longer share a cached
  handle.
- `reset_sync_state` and `remove_sync_channel_state` now throw when the
  channel still has a live synchronizer in this process or when called
  inside a transaction. They also throw when the core cannot confirm that
  the open main file is still the file at its path, for example after the
  file was replaced or on a VFS without the moved-file check. A synchronizer
  refuses to start on a file store whose main file was moved or replaced.
  The error text is `Cannot establish unchanged admitted sync store
  identity`. `reset_sync_state` also throws when the channel has durable
  filtered state; use `reset_filtered_peer_snapshot` there. The bridge call
  `remove_sync_channel_state` keeps its signature and does not throw. A
  refusal is recorded in the bridge error slot, and
  `remove_sync_channel_state_checked` also returns false for it.
- Pending filtered receipts hold back audit pruning until they are
  acknowledged or their channel is retired. `force_compact_audit_log`
  refuses while any receipt is pending. Through the bridge it returns 0 and
  sets the error slot.
- Receive accepts an underscore-prefixed table only when it is a registered
  model, a link table, a registered union table or a registered geo-bounds
  list table. Other such entries are refused and are not acknowledged.
  Ordinary receive writes `Unrecognized internal table in sync entry` to the
  log and skips the entry. A geo-bounds list property must exist in every
  peer's schema before its rows will drain.
- **Schema skew.** A peer that receives a row of a union table or a
  geo-bounds list table that its own schema does not have refuses the row.
  On a WebSocket channel that refusal now stops the download and redials on
  every attempt, so the channel stalls until the peer's schema has the
  property. The sync error handler receives the `Download incomplete:
  applied N of M entries` text. 2.5.1 skipped the row and kept receiving.
  Rows of an unknown model table and unknown columns are still acknowledged
  and skipped, as before. Ship a schema that adds a union or geo-bounds list
  property to every peer before any peer writes such rows.

### Added
- Add `configuration::create_if_missing` (default true) and the matching
  `database` constructor parameter. False omits file creation only.
- Add `configuration::required_existing_schema_version` and
  `open_mode::read_write_existing` for strict opens of an existing file. A
  strict open requires the exact stored schema version and the schema
  structure recorded by an ordinary 3.0.0 open. It performs no creation,
  migration, repair or automatic maintenance, owns no sync transport and is
  never served from the bridge cache.
- Add `configuration::uploads_enabled`. False gives a download-only channel:
  local writes stay local, downloads are applied and acknowledged, and
  pending uploads are kept for a later owner.
- Add `configuration::websocket_sync_identity`, a stable identity for one
  logical WebSocket peer. The durable outbox, checkpoint, replication slot
  and owner registry follow it when the dial URL changes. It is limited to
  4092 bytes without NUL.
- Add `configuration::pinned_server_certificate_sha256`,
  `sync_transport::configure_certificate_pin` and
  `generic_sync_transport::set_certificate_pin_callback`. A nonempty pin
  needs a `wss://` URL and a transport that enforces it. Otherwise the
  connection fails and does not retry. The error text is `This transport
  cannot enforce the configured server certificate pin.`
- Add `sync_authentication::transport_managed` and
  `configuration::sync_authentication_mode`. In this mode sync is enabled
  without a bearer token, and no Authorization header is sent for an empty
  token. Bearer-token mode stays the default.
- Add `main_file_path()` on `database`, `lattice_db` and the bridge
  (`mainFilePath()`). It returns the file name SQLite holds for the primary
  connection. Add `require_main_file_unmoved()`, exposed to Swift as
  `requireMainFileUnmoved(_:)`, a checked probe that the open main file
  still matches a path.
- Add `sync_max_encoded_message_bytes` (4 MiB), `sync_max_encoded_row_bytes`
  (8 MiB), their bridge accessors and `encode_audit_log_prefix`.
- Add `apply_pending_changes` to rescue copied, unacknowledged audit entries
  from a retired replica into its replacement. Each distinct input id is
  reported as imported, already present or rejected, and the source store is
  not changed. Add `query_audit_log_selected` for a bounded export of exact
  audit identities that keeps 64-bit integers intact.
- Add opt-in immutable receive: `apply_remote_changes_immutable`,
  `mark_audit_entries_synced_authorized`,
  `server_sent_event::from_json_immutable`, and the bridge calls
  `receive_sync_data_immutable` and `receive_sync_data_authorized`, which
  return ids and error per call. Named model tables accept complete INSERT
  snapshots and identical replays only. The whole frame applies or rolls
  back, and an optional authorization callback is checked before commit.
- Add `local_metadata` and `insert_local_metadata_if_absent`: namespaced
  write-once values stored in the database file and never synchronized.
  Insertion requires the caller's open write transaction. Remote entries
  that name this storage are refused.
- Add `prepare_for_audited_writes`, which validates the sync control table
  and clears a leftover disabled flag in one owned transaction.
- Add `read_audit_cursor` and `read_audit_read_fence` (`auditCursor()`,
  `auditReadFence()`), scalar snapshots of the audit head, floor and history
  generation. Add the bounded `detached_read::by_ids` and
  `detached_read::by_indexed_uuid` helpers, which return selected columns
  together with such a fence.
- Add `append_current_snapshots`, `ensure_current_history`,
  `current_identity_snapshot` and `has_applied_sync_event` for publishing and
  checking the history of an authoritative store.
- Add `reset_filtered_peer_snapshot` for a fresh peer of a filtered channel
  and the bridge call `remove_sync_channel_state_checked`.
- Run the generic migration block for dynamic, bridge-supplied schemas. It
  is called once per open that detects column changes, inside the schema
  transaction. Add `migration_context::queue_row_value` and
  `dynamic_object::get_property_descriptor`.
- Add `synchronizer::create_owned`, `server_sent_event::type::floor_reset`
  with its head and reason fields, `lattice_db::query_read_checked`, and
  `swift_configuration` setters for the sync identity, certificate pin and
  upload mode.

### Changed
- Bound upload frames and the in-flight window by encoded bytes as well as
  by event count, and send an admitted row larger than one batch alone.
- Keep filtered deliveries as durable receipts with their exact wire bytes.
  Filter membership now commits together with the acknowledgement.
- Stop a continuous WebSocket download after a partial apply or an invalid
  frame and redial from the committed checkpoint. Report the same failures
  on IPC channels and in finite cycles.
- Accept `floorReset` and `rejected` relay frames.
- Key sync ownership, the durable channel id and the checkpoint by the
  effective sync identity instead of the dial URL alone.
- Answer a replay request on a filtered channel with a new snapshot cohort
  under new event identities instead of rewinding the channel's history.
- Write REAL values to audit JSON with 17 significant digits. Existing
  stores refresh their audit triggers on the next writable open.
- Keep the bridge handle cache alive through process exit. Leak checkers
  will report it.
- Abort the migration transaction when a queued row update fails. It used to
  be logged and skipped. The bridge `enumerateObjects` callback no longer
  queues unchanged rows for rewrite.
- Report a closed store through the bridge error slot for object, union and
  count reads. `count(table)` no longer throws into Swift.
- `configuration::is_sync_enabled()` is now true for a transport-managed
  endpoint without a token.

### Fixed
- Read wire kind 0 integers as 64 bits and keep their kind when they are
  sent again.
- Resolve a to-one link once and return an empty object when its target row
  is gone. The old code read the target twice and could dereference null.
- Return default values for scalar reads on an empty unmanaged object, and
  an empty list for a list that was never staged, instead of dereferencing
  null or throwing.
- Copy a staged link when an unmanaged object is read. A read used to move
  the fields out of the shared target and leave it empty.
- Do not seed an empty checkpoint from later rows of a partial delivery, and
  keep an observer's replication slot across an explicit disconnect while a
  download failure is outstanding.
- Schedule one reconnect when a transport reports both an error and a close
  for the same attempt.
- Keep a synchronizer and its dedicated database alive until admitted
  callbacks return. A callback may replace its handler or close its store.
- Keep registry callback guards valid when a thread exits and releases a
  store after C++ thread-local destructors have run.
- Let `std_thread_scheduler` shut down from its own worker without losing
  its loop state, and make an outside shutdown wait for the loop to exit.
- Quote SQL identifiers when applying remote entries and when regenerating
  history, so union tables with a `case` column replay correctly.
- Stop counting list properties as columns of the model table when schema
  changes are detected.
- Release the migration context and clear migration thread state when a
  migration callback throws.
- Seal the lower-level bridge call `remove_sync_channel_state` as well. A
  failure there is now recorded in the bridge error slot instead of escaping
  as a native exception.

### Known limits
- A download entry that fails on every attempt stalls its WebSocket channel.
  Redials are unbounded by default and back off up to 60 seconds. Set
  `max_reconnect_attempts` to bound them. Entries after the failed one in the
  same frame may be applied and acknowledged before the redial. They are
  delivered again and recognized as already applied.
- While a download keeps failing on a channel that also uploads, each redial
  sends unacknowledged uploads again, and acknowledgements that arrive after
  receiving stopped are dropped. Uploads are not lost, but a large row is
  sent on every attempt.
- An observer or download-only channel keeps its replication slot across an
  explicit disconnect only while a download failure is known in memory. A
  later complete apply or a process restart clears that state. A disconnect
  at the wrong moment can still evict the slot and resume from the newest
  remote row.
- An upload that a relay refuses stays pending and is sent again on the
  acknowledgement watchdog's backoff, 10 seconds doubling to 5 minutes. The
  core does not drop it.
- A row over the 8 MiB limit holds back the rows behind it on its channel.
  The core does not skip it. Every refusal names the table. On filtered
  channels some refusals name a generated event id or an empty id instead of
  a stored audit id.
- The bridge returns an empty unmanaged object for a to-one link whose
  target row is missing. Typed consumers must treat it as no link. A link
  read is not one snapshot: a concurrent unlink or delete can make a link
  that was present read as absent.
- Immutable receive protects only the model tables it is given. Link rows
  and geo-bounds list rows that belong to such a model follow ordinary rules.
- With `create_if_missing` false, sync and IPC lock files are still created,
  and a refused IPC writer open is logged without reaching the sync error
  handler.
- A writable open at a path whose file was replaced is unsupported.
  `main_file_path()` returns a name, not a check that it is still the same
  file. Do not replace, rename or delete a store's main file
  while a handle on it is open. Close every handle and move the `-wal` and
  `-shm` files with the main file.

## [2.5.1] - 2026-11-02

### Fixed
- Let concurrent first opens of a file finish enabling WAL within the configured
  busy timeout. SQLite can decline to call its busy handler during this lock
  upgrade; retry only that idempotent initialization statement after releasing
  the failed attempt, with one deadline and cancellation checks.
- Preserve immediate failure for zero wait budgets and non-contention errors.
  Read-only and in-memory behavior, ordinary SQL execution, and the public ABI
  remain unchanged.

## [2.5.0] - 2026-11-01

### Added
- Add generation-scoped native background sync control: cancellable setup,
  finite work receipts, settled WSS suspension, and same-store foreground
  resumption. Managed stores start suspended and preserve the primary handle,
  local data, observers, and Results identity.
- Bound a finite connection to its starting upload horizon and a negotiated
  initial-replay completion marker. Older servers remain usable, but cannot
  certify completion. Keep application progress, error, and state subscriptions
  independent from the finite operation's receipt.

### Fixed
- Keep one shared-pointer-backed Swift handle layout across iOS deployment
  targets and Swift explicit modules. This fixes iOS 15 imports when Xcode
  builds the Clang module for a newer SDK and avoids mismatched native layouts.
- Persist filtered membership transitions in a channel-private outbox before
  resolving their source history. Preserve immutable deliveries and UUIDs
  through full send windows, lost acknowledgements, restart, filter changes,
  and source-history compaction.
- Cancel owned SQLite busy waits during setup and cleanup without interrupting
  unrelated application transactions. Stop managed retention and autonomous
  readers, reject new keeper acquisition while suspended, and release sync
  ownership only after private work settles. Ordinary finite calls restore
  their prior parent-maintenance state.
- Fence queued messages across connection generations and prevent a stale
  expiration or callback from changing a successor's ownership. Keep callback
  registration safe while a session is being replaced or retired.
- Release replaced callback captures outside registration locks, so a capture's
  destructor can reenter registration or close its store without deadlocking.
- Match UUID acknowledgements regardless of hexadecimal letter case, including
  durable filtered deliveries, so mixed Swift/Core UUID formatting cannot leave
  phantom in-flight work waiting for the acknowledgement watchdog.
- Resume foreground readers and observation even when another handle owns WSS.
  Managed local borrowers, including read-only file handles, join lifecycle
  suspension without acquiring a transport; explicit connect can retry WSS
  ownership with a fresh cancellation generation.
- Share observer callback depth across linked modules, avoiding a destructor
  self-wait when SwiftBuild combines Core into an aggregate object.
- Seal Swift bridge filter mutations so lifecycle contention is reported
  through the bridge error slot instead of escaping as a native exception.

### Compatibility
- iOS bridge handles now consistently use the existing value representation,
  including builds targeting iOS 16.4 or newer, simulators, and Mac Catalyst.
  Rebuild all native bridge and Swift consumers together; do not mix previously
  compiled iOS FRT objects with this bridge. macOS/Linux FRT behavior is unchanged.
- LatticeCAPI now uses its dependency's selected bridge ABI. On iOS, private
  retained heap handles own the bridge values; its public opaque C handles and
  retain/release contract remain unchanged. macOS/Linux retain their existing
  FRT handles. Linked-object getters now return one owned reference consistently
  with the other C handle factories.
- Additive C++ and Swift bridge APIs; no public C ABI change. Rebuild Core and
  native bridge consumers together. The iOS scheduler adapter requires the
  matching Lattice SDK; Core alone does not register Apple tasks.
- The new `_lattice_sync_outbox` is durable sync state. Upgrade and restart all
  processes that own a store's sync channels together. Older owners do not
  replay pending outbox rows; downgrading with pending rows is not supported.
- Servers send the new initial-replay marker only when requested by the client.
  Finite completion covers an upload prefix and one replay pass, not ongoing
  global convergence. Finite sync and the SDK's public background policy require
  a writable file store, configured WSS, and no unmanaged IPC targets. Internal
  managed local borrowers may be read-only and omit WSS, but remain file-only
  and cannot perform finite sync themselves.

## [2.4.2] - 2026-10-30

### Fixed
- Add checked dynamic-open factories so Swift consumers can report invalid-store and initialization failures without a native exception escaping the bridge. Preserve independent read-only connections and the existing unchecked overloads.
- Close the partially opened SQLite connection when database initialization throws, including failed PRAGMAs, instead of leaking the connection.
- Index reverse-link lookups for fresh and existing stores, while preserving union-table replay and the configured sync scheduler.
- Recognize relay NACK responses without acknowledging rejected writes, advancing upload progress, or bypassing the existing retry timeout.
- Report malformed sync frames and rejected uploads through the Swift and C receive boundaries instead of returning an unexplained empty success. Keep whole-frame validation and committed-prefix acknowledgement behavior.

### Compatibility
- Additive C++/Swift bridge overloads and native sync-event fields; no public C ABI change. Existing relay NACK messages are now recognized. Rebuild Core and all native/C++ bridge consumers together.
- Internal schema-format epoch advances from 6 to 7 so writable opens add reverse-link indexes to existing stores without a model schema-version bump. Read-only opens remain DDL-free, and the indexes do not replace or rewrite model data.
- Swift consumers must use the matching checked adapter to receive these open failures as Swift errors.

## [2.4.1] - 2026-10-25

### Fixed
- Replicate an observed null for nullable NoHistory fields, so clearing a previously cached value reaches the receiving store. Preserve the distinction between an explicit clear and a legacy unavailable-value placeholder.
- Validate observed-null transport metadata before duplicate handling and require the receiver field to be both NoHistory and physically nullable.
- Clear the nullable-field cache with the existing schema caches after a chunk rollback, allowing a corrected retry to use current column metadata.

### Compatibility
- Optional sync metadata and additive C++/Swift bridge fields; no persistent schema or public C ABI change. Rebuild Core and Swift bridge consumers together.
- Use the matching Swift adapter to preserve observed-null metadata through Codable and bridge transport. Older peers retain their previous null behavior; this release does not retroactively repair already-acknowledged clears.

## [2.4.0] - 2026-10-24

### Added
- Allow configured WSS sync to start explicitly after local rows are read, with
  `configuration.sync_autostart = false`. Connect, disconnect and reconnect keep
  the primary database handle and local observers; automatic startup remains the
  default. Full close is still required to release sync ownership before app
  suspension.

### Fixed
- Preserve fetched row values during Swift bridge hydration so materialized
  reads do not issue another query per row or silently hydrate a newer row image.
- Fence delayed reconnects and in-flight open callbacks across explicit transport
  restarts, publish disconnected state on terminal errors, and retire external
  transport contexts only at destruction.
- Keep dormant deferred siblings out of sync ownership handoff, release ownership
  after failed setup, and tolerate partial transport construction during cleanup.
- Include the existing scheduler implementation in the CMake library target.

### Compatibility
- Additive Core and Swift bridge API; no persistent schema, sync wire format or
  public C API change. Rebuild native and Swift bridge consumers together. Local
  schema/integrity initialization and configured IPC startup are unchanged;
  deferred WSS performs sync-only repair when explicitly started.

## [2.3.1] - 2026-10-23

### Fixed
- Accept the null placeholders produced by UPDATE audit triggers in sync
  `changedFieldsNames` arrays, including the legacy JSON-string form. Swift
  audit-log encoding preserves those slots; rejecting them discarded complete
  deliveries containing valid mutations and their receipts.
- Keep whole-frame rejection for malformed containers, non-string/non-null
  name elements, missing mutation fields and invalid transport identities.

### Compatibility
- No persistent schema, wire-format layout or public API changes. Restores
  compatibility with existing audit rows and Swift audit-log senders.

## [2.3.0] - 2026-10-23

### Added
- Expose the actual persisted schema version through a checked Core and Swift
  bridge query. Missing, malformed, nonpositive, ambiguous and out-of-range
  metadata fails explicitly; read-only clients never infer compatibility from
  their configured migration target or write a replacement version.

### Fixed
- Share callback-context ownership across generic scheduler copies and
  `make_shared()`. The final owner invokes the destroy callback exactly once,
  allowing Swift actor contexts to be released safely after short-lived reads.

### Compatibility
- Additive Core/Swift bridge API; no persistent schema, sync wire format or
  public C API change. Rebuild Core and generated C++/Swift consumers together.

## [2.2.8] - 2026-10-22

### Fixed
- Reject malformed sync deliveries before applying entries or sending ACKs, so
  a dropped or invalid entry cannot be skipped by the download cursor.
- Validate typed entries before duplicate and schema-skew ACK handling. An
  invalid entry that reuses a valid ID cannot advance the cursor past itself.
- Preserve supported schema-skew no-ops, legacy JSON-string field containers,
  and valid neighboring entries in typed per-entry processing.

### Compatibility
- No persistent schema, wire-format layout, or public API signature changes.
  Malformed wire frames now remain unapplied for corrected delivery and retry.
  Rebuild Core and generated C++/Swift bridge consumers together.

## [2.2.7] - 2026-10-22

### Fixed
- Keep complete vector indexes readable after unrelated schema changes while
  another connection holds the writer lock. Validate index identity, triggers,
  and missing rows before caching a bounded readiness proof; incomplete indexes
  still require repair and report failures for retry.
- Invalidate read-only readiness proofs after another connection commits, so a
  removed vector row cannot remain hidden by an earlier successful check.
- Preserve the configured busy timeout in the independently owned WSS and IPC
  sync workers, including their retry behavior after writer contention.

### Compatibility
- No persistent schema, sync wire format, or public API signature changes.
  Rebuild Core and generated C++/Swift bridge consumers together.

## [2.2.6] - 2026-10-22

### Fixed
- Keep the public bridge header importable by Swift consumers using C++17.
  Sync-tuning cache keys still preserve exact double representations, including
  signed zero and NaN payloads, without requiring C++20 `std::bit_cast` in the header.

### Compatibility
- No persistent schema, sync wire format, or public API signature changes.
  Rebuild Core and generated C++/Swift bridge consumers together.

## [2.2.5] - 2026-10-22

### Fixed
- Keep cached bridge connections separate when read-only access, authorization,
  observer mode, sync filters, busy timeout, or audit retention differs. A read-only
  open can no longer inherit a cached writable connection, or vice versa.
- Preserve optional filter boundaries, IPC narrowing policy, and exact sync-tuning
  values in cache identity. Equivalent configurations still share an instance;
  distinct configurations retain independent close and observer lifetimes.

### Compatibility
- No persistent schema, sync wire format, or public API signature changes.
  Rebuild Core and generated C++/Swift bridge consumers together.

## [2.2.4] - 2026-10-22

### Fixed
- Initialize vector indexes with their triggers and existing model rows in one
  transaction, so the first nearest query after cold IPC delivery can find the
  delivered vectors. Repair missing IDs in older empty or partial indexes.
- Preserve caller transactions and roll back failed initialization for retry.
  Propagate initialization errors through both combined query shapes, and refuse
  reuse when cleanup cannot establish a known ending.
- Keep completed initialization checks independent of model row count. Multiple
  vector indexes settle without repeatedly rebuilding one another's triggers.
- Preserve existing explicit rebuild, vacuum and reconciliation behavior.

### Compatibility
- No sync wire format or public API signature changes. Initialization records
  use the existing metadata table. Rebuild Core and generated C++/Swift bridge
  consumers together.

## [2.2.3] - 2026-10-22

### Fixed
- Preserve every parent cascade and custom trigger when expanding a union
  table. Restore definitions rewritten by SQLite before removing the old
  table, without firing custom triggers for copied rows.
- Make union-table preparation atomic for direct Core calls and callers with
  an existing transaction. Failed upgrades retain the prior schema, data,
  parent registrations, audit history and replication state for retry.
- Refuse and roll back a union rebuild when SQLite rewrites an external table
  or view definition, preserving unsupported foreign-key and view dependencies
  instead of leaving dangling references or cascading data loss.

### Compatibility
- No persistent schema, sync wire format or public API signature changes.
  Rebuild Core and generated C++/Swift bridge consumers together.

## [2.2.2] - 2026-10-22

### Fixed
- Contain remote-apply receipt-table and cursor-probe setup failures before
  processing entries. Return no acknowledgement candidates and release the
  applying flag so a later delivery can retry.
- Give each active apply exclusive ownership of its instance's applying flag.
  Reentrant or overlapping applies return no acknowledgement candidates without
  clearing the active delivery's flag.

### Compatibility
- Existing chunk retry, committed-prefix acknowledgements and receive-cursor
  handling are preserved. Persistent schema, sync wire format and public API
  signatures are unchanged.

## [2.2.1] - 2026-10-18

### Fixed
- Refuse grouped-count reads when the owning store or its retained read
  connection closes before or during the query, rather than returning an
  empty success. Keep the same connection borrow and transaction routing.
- Preserve the existing tolerant behavior of other query APIs. Persistent
  schema, sync wire format and public C ABI signatures are unchanged.

## [2.2.0] - 2026-10-18

### Added
- Add a scalar grouped-count query and Swift bridge result containing only a
  string key and count. Bound predicates and the existing read connection are
  preserved; complete model bodies and vectors are not hydrated.
- Preserve independent per-key distinct counts across filtered copies. Counts
  may overlap when the same distinct identity has conflicting keys. As with
  existing grouped queries, the selected representative for conflicting
  copies is unspecified and can vary with the query plan.

### Compatibility
- This release adds a compatible Core and Swift bridge API. Rebuild Core and
  generated C++/Swift bridge consumers together. Persistent schema, sync wire
  format and public C ABI signatures are unchanged.
- The aggregation change removes per-key query amplification for adopting
  consumers; it does not claim a measured end-to-end latency improvement.

## [2.1.0] - 2026-10-17

### Added
- Add a checked uncached Swift bridge constructor for independently owned
  database connections. Open failures return through the existing error
  channel while preserving schema, migration and configuration behavior.

### Fixed
- Keep SQLite statements under their connection mutex through finalization,
  so concurrent work cannot commit while another statement is still active.
- Deliver committed observer batches after statement locks are released.
  Preserve earlier commits across later errors or rollbacks, drain all finite
  queued batches, and retain the first observer error without stranding later
  committed notifications.
- Preserve each committed audit row's identity and changed fields when
  multiple transactions are delivered together, including file-backed stores
  and link-table notifications.

### Compatibility
- This release adds a compatible bridge API. Rebuild Core and generated
  C++/Swift bridge consumers together. Persistent schema, sync wire format
  and public C ABI signatures are unchanged.
- Feedback generated by observers remains bounded to 64 delivery rounds.


## [2.0.8] - 2026-10-17

### Fixed
- Skip startup sync-repair writer admission when no audit entry is acknowledged
  by every currently registered replication slot. When repair is needed,
  recheck eligibility under writer ownership and atomically update the audit
  flags and remove collapsed per-channel state. Confirmations from removed
  channels no longer substitute for missing live-channel acknowledgements;
  best-effort repair preserves an existing caller transaction on failure.
- Avoid waiting for foreign readers when foreground read-generation acquisition
  attempts a pending WAL checkpoint. Keep unsuccessful truncation requests
  pending for bounded maintenance retry, including when no later write occurs.
- Use `poll` for Linux/Android database-change notifications so high-numbered
  descriptors do not index beyond `fd_set`. Handle shutdown and failed watch
  descriptors without spinning on persistent poll errors.

### Compatibility
- No persistent schema, sync wire format, or public API signature change is
  intended. Rebuild Core and generated C++/Swift bridge consumers together.
- Independent SQLite readers still constrain WAL truncation; maintenance keeps
  its existing bounded wait policy.
## [2.0.7] - 2026-09-21

### Fixed
- Serialize concurrent access to the shared global row-ID random generator.
  Concurrent writers in separate database instances could race while drawing
  random values. Initialization and both draws now use one shared mutex;
  UUID formatting occurs after releasing the mutex.
- Preserve the existing random algorithm and UUID representation. This prevents
  the shared-generator data race in future writes; it does not repair earlier
  duplicate identities or restore overwritten values.

### Compatibility
- No persistent schema, sync wire format, or public C ABI change is intended.
- Automatic recovery and the broader performance work remain in development.
  This maintenance release does not claim a measured latency improvement.

## [2.0.6] - 2026-09-19

### Fixed
- Preserve complete SQLite TEXT byte lengths, including embedded NUL bytes,
  when binding and extracting native values.
- Escape quoted attachment aliases when building attached views and detaching
  databases.
- Initialize missing or wrong-type native Double values deterministically.
- Initialize snapshot-reader caches at their final size, avoiding a redundant
  cache-setting statement while retaining ordinary reader defaults.

### Compatibility
- Rebuild Core and generated C++ bridge consumers together. No persistent
  schema, sync wire format, or public C ABI change is intended.
- This maintenance release does not include the development projection,
  exact-read, batch-mutation, relay-admission, or automatic-recovery APIs.
  It does not claim the broader 2× p95 performance target.

## [2.0.5] - 2026-09-19

### Fixed
- Deliver each audit row once for persistent Emscripten stores, including link
  table changes. These stores already buffer audit inserts directly; avoid
  deriving a second notification from the same committed model change.
- Pass the synchronizer's actual scheduler to transport factories, including
  lazy connection setup and handoff to another owner. Browser bindings can now
  retire queued transport callbacks with their database owner. Existing
  factories retain their behavior through the original no-argument method.
- This adds a C++ virtual overload. Rebuild Core and C++ transport implementations
  together; prebuilt C++ factory binaries are not interchangeable across this
  change. The C ABI, database schema and sync wire format are unchanged.

## [2.0.4] - 2026-09-18

### Fixed
- Serialize scheduled native sync work when a synchronizer receives the exact
  C++ `immediate_scheduler`, including overlapping pacer and caller requests.
  Keep each upload pass's enumeration-limit result local to that pass.
- Copy ACK timeout inputs before starting the detached watchdog, so delayed
  startup does not read the synchronizer before checking its lifetime guard.
- Protect mock transport state, message storage and callback slots against
  concurrent access; invoke copied callbacks outside the transport mutex.
- Keep internal ordinary and cross-process reader connections alive through
  their complete query when maintenance retires or replaces a connection.
  Restore attached views before publishing replacement readers, and release
  retired connections outside publication and attachment locks.
- Read audit-retention safety bounds and delete eligible history in one owned
  transaction. Concurrent writer-slot registration or reset can no longer
  invalidate a floor read before pruning begins. Preserve caller transactions,
  trigger flags, rollback errors and post-commit observer work.
- Generate each audit-history batch in its own owned transaction and capture
  its inserted-row count before a concurrent acknowledgement can overwrite it.
  Force regeneration uses a finite row frontier and snapshots current complete
  rows, including rows with partial remote-update history.
- Detect cooperative destructive maintenance or schema changes between
  regeneration batches. Prepare the existing remote-dedup receipt table before
  capturing the schema version, and preserve its receipts during regeneration.
  Batches commit independently; this is not one snapshot across all model tables.
- Add bounded regressions for reader retirement, routing, topology restoration
  and audit-maintenance ownership. Legacy raw connection references still
  require caller serialization; an internal read borrow does not extend its
  parent Lattice object's lifetime or grant write access.
- Rebuild Core and C++/Swift bridge consumers together: connection ownership
  changes private object layout. No schema migration or C API signature change.

### Changed
- For the exact native immediate scheduler, dispatched work runs inline while
  idle; overlapping or reentrant `sync_now()` work queues and returns. Existing
  upload coalescing still applies. This call is not an upload/ACK completion
  barrier. `drain(deadline)` is a bounded wait for an external caller and may
  expire; do not call it from a sync callback or while holding a database lock
  the queued work needs.
- Custom schedulers, including subclasses of `immediate_scheduler`, retain
  their dispatch policy. Worker/actor schedulers and WASM behavior are unchanged;
  custom native schedulers remain responsible for serialized sync operations.
- `mock_sync_transport::get_sent_messages()` now returns an owning snapshot.
  Replace borrowed `auto&` bindings with owning values and keep the snapshot
  alive while using its references/iterators; fetch again for later messages.
  The mock is now noncopyable. Rebuild downstream C++ test helpers and bridge
  consumers; no production transport or C API signature changes are introduced.

## [2.0.3] - Unreleased

### Fixed
- Allocate table and object observer tokens through one shared atomic counter.
  Concurrent registration previously incremented a plain counter under two
  different registry locks, causing an unsynchronized access.
- Preserve the shared token namespace, initial token 1, existing unsigned wrap
  behavior and per-registry cancellation semantics. Add a bounded concurrent
  registration/cancellation regression. No schema or public API changes.
- Rebuild Core and all C++/Swift bridge consumers together: the private counter
  member type changed, so binary layout compatibility is not assumed.

## [2.0.2] - Unreleased

### Fixed
- Destroy removed table, object and invalidation observer captures after
  releasing their registry locks. A captured object can synchronously cancel
  another observer during destruction without deadlocking the same registry.
- Preserve survivor order, missing-token behavior and existing in-flight
  callback semantics; add bounded native child regressions for each removal
  path. No schema or public API changes.

## [2.0.1] - Unreleased

### Fixed
- Read the committed audit cursor from the writer connection when flushing
  local observations. An unfinished SELECT on the ordinary reader could
  retain an older snapshot, rewind that cursor, and cause cross-process
  handling to deliver the same local insert twice.
- Add focused observer regressions for pinned-reader delivery and existing
  rollback/audit-disabled cursor recovery. No schema or public API changes.

## [2.0.0] - Unreleased

Audit-history hygiene. A consumer that rewrote one row ~10×/s grew an
AuditLog to 142K rows / 17 GB with under 1 MB of live data: nothing pruned
history on a store without sync partners, the only alternative renumbered
ids (deafening every sibling process), a streamed column copied its whole
growing body into every UPDATE row, force-compaction dropped link tables,
and VACUUM's outcome was never reported.

### Breaking changes
- Public C++/Swift bridge `vacuum()` now returns `bool`, and `checkpoint()`
  returns `checkpoint_outcome`, instead of `void`. Update explicitly typed
  method references and wrappers to the new result types. Calls that simply
  discard the results retain their ordinary call form.
- Rebuild bridge consumers against the selected 2.0.0 headers and library.
  This release does not claim binary interchangeability with 1.4.x.

### Added
- Add an error-reporting overload for preserving-global-ID insertion and
  expose list bridge error messages; retain the existing insertion overload.
- **`lattice_db::prune_audit_log(retention_seconds)`** — cursor-safe,
  age-based pruning that never touches `sqlite_sequence`. The bound is
  INSERTION time from recorded watermarks (`record_audit_watermark()` stores
  `(now, MAX(id))` in `_lattice_meta`), not the row's own `timestamp` (an
  applied remote row keeps its origin timestamp), capped by the floor of
  non-observer replication slots. O(1) per sample, no index, no scan.
- **`configuration::audit_retention_seconds`** (0 = off) arms one small
  maintenance thread per database that runs the prune every half-window;
  N handles/processes on one file coordinate through
  `_lattice_meta['audit_prune_at']` and do ONE prune per interval.
- **`property_descriptor::no_history`** — a column whose UPDATE audit rows
  record the column NAME but not its value (`changedFields` carries `null`,
  `changedFieldsNames` still lists it, the trigger still fires). INSERT and
  DELETE rows keep full values. Sync **late-binds** the live value:
  `query_audit_log_for_sync` and `events_after` fill such columns from the
  live row (or drop the column when the row is gone); receivers never bind a
  null for a `no_history` column (`apply_remote_changes` drops it instead).
  `no_history_live_values_json()` provides the same fill for audit rows
  serialized outside core. A schema that gains the flag rebuilds its UPDATE
  trigger once on the next open (`_lattice_meta['trigger_flags:<table>']`).
- **Observer replication slots** — `sync_config::is_observer` /
  `configuration::sync_is_observer`, `register_replication_slot(db, id,
  is_observer)`, `set_replication_slot_observer()`: a read-only dial's own
  slot never advances a floor, so it is excluded from `safe_compact_audit_log`
  and `prune_audit_log` bounds and evicted on clean disconnect. The column is
  added lazily (`ensure_observer_column`, the `last_received_event_id`
  pattern) — no schema epoch bump.
- **Bridge** (`swift_lattice`): `reclaim_space()` — VACUUM → TRUNCATE
  checkpoint → reopen, in the order WAL mode needs for the MAIN file to
  shrink, reporting page counts; `bool vacuum()`; `checkpoint()` returns a
  `checkpoint_outcome`; `checkpoint_bounded` returns -2 when the call threw
  (a legitimate 0 used to be indistinguishable); `audit_header_for(id)` (row
  header without touching the payload); `prune_audit_log`,
  `record_audit_watermark`, `set_replication_slot_observer`,
  `no_history_live_values_json` forwarders.
- **C API**: `lattice_db_prune_audit_log`, `lattice_db_record_audit_watermark`,
  `lattice_db_reclaim_space`, `lattice_db_set_slot_observer`;
  `lattice_sync_options_t` gains `audit_retention_seconds` and
  `sync_is_observer` at the tail (size-prefixed; sentinel -1 keeps defaults).
  LatticeJS/wasm bindings mirror the bridge by hand and need a follow-up bump.

### Fixed
- Route standard C++ exceptions from integer increments, list access and
  mutation, and object removal through the bridge error channel so Swift
  callers can detect these failures. Direct bridge consumers should inspect
  the error channel rather than rely on those exceptions escaping.

### Changed
- **`force_compact_audit_log()` keeps the AUTOINCREMENT sequence.** Every
  attached process seeds its cross-process cursor from `MAX(id)` and reads
  forward, and the relay's observer-push cursor is a raw pk; restarting ids at
  1 put every regenerated row BELOW those cursors. Regenerated snapshots now
  take ids above the old maximum and flow through every live cursor. Slots
  still reset to floor 0 (a full re-scan, not incorrect).
- **`generate_history()` regenerates link tables.** The blanket
  underscore-prefix exclusion dropped every `_Parent_Child_prop` link table,
  so a compaction regenerated rows detached from their relationships. Tables
  are now classified by shape (link: `lhs`/`rhs`[/`rhs_type`] + `globalId`,
  no `id`; model: `id` + `globalId`; anything else skipped), and link rows are
  emitted in the live trigger's payload shape.
- `safe_compact_audit_log` computes its floor over non-observer slots only.

## [1.2.1] - 2026-08-05

### Changed
- **Parse-once wire codec**: `server_sent_event::from_json` hands each
  auditLog array element to the entry parser as the ALREADY-PARSED object;
  it used to `dump()` each sub-object and re-parse it, so every entry on
  the wire was parsed twice (changedFields a third time). Symmetrically,
  `server_sent_event::to_json` embeds `entry_to_json_obj(...)` directly
  instead of `json::parse(entry.to_json())`. Wire format is byte-identical;
  this is pure per-entry overhead removal on the exact path catch-up
  hammers — the browser client (2,155 MB measured catch-up payload) is the
  main beneficiary, but every relay hop shares the codec.

## [1.2.0] - 2026-08-04

### Added
- **`lattice_db::delete_rows_no_relay(table, global_row_ids)`** (bridged on
  `swift_lattice_ref`): hard-delete rows and log each as a DELETE audit
  entry carrying the `__lattice_filter_removal` marker — the shape WSS
  receivers skip-and-ack (defense-in-depth gate shipped in 1.1.0/A4) and
  IPC receivers record fully-synchronized. The rows vanish locally; every
  peer keeps its own copy. Row deletion runs with sync disabled so the
  audit triggers stay silent (a trigger-written unmarked DELETE alongside
  the marked one would relay fleet-wide), the marked entries are written by
  hand, and everything commits in one transaction with the pre-existing
  `_SyncControl.disabled` value restored.

  This is the sanctioned emitter of group-wide hard deletes for Engram's
  admin tombstone purge; a normal delete on a shared group DB classifies
  through members' spoke→hub sync sets and cascades into their personal
  hubs. No schema change; purely additive → MINOR.

## [1.1.0] - 2026-08-04

Stage A sync hardening: multi-channel hubs (one database feeding several
independently-filtered synchronizers) are now correct. Public API is
purely additive; the schema-format epoch moves 3 → 6, which migrates
forward automatically but is NOT downgrade-safe (an older binary's
two-column insert into the rebuilt `_lattice_sync_set` hits
`sync_id NOT NULL`).

### Added
- **Stage A sync hardening for multi-channel hubs (A2–A6, Engram Groups increment 1)**:
  - **A2 — per-channel filter control**: `lattice_db::update_sync_filter(channel, filter)` /
    `clear_sync_filter(channel)` ("" = WSS) target ONE synchronizer; the
    fan-out overloads remain but are documented single-channel-only. Bridge:
    `update_sync_filter_for_channel` / `clear_sync_filter_for_channel`.
    `ipc_target.narrowing_emits_removals` plumbs through to the synchronizer.
  - **A3 — schema-skew tolerance**: apply drops unknown columns (loudly) and
    applies the remainder; unknown-table entries skip-and-ack; an
    unknown-only UPDATE acks as a no-op. Ends the silent unacked-resend
    wedge class; the receiver's AuditLog bookkeeping keeps the ORIGINAL
    payload so onward relay is lossless.
  - **A4 — narrowing never deletes beyond bookkeeping**: marked
    filter-removal DELETEs applied over any per-sync channel are recorded
    fully-synchronized (they clear the local mirror and stop dead — an
    unfiltered uplink can no longer forward them to a shared server DB);
    `sync_config.narrowing_emits_removals=false` makes narrowing
    bookkeeping-only (group-channel semantics: spokes stay full mirrors).
  - **A5 — synthesized snapshots are insert-if-absent**: new
    `audit_log_entry.synthesized` provenance flag (AuditLog column, epoch 5;
    optional wire key, ignored by old peers) set by reconcile Phase-2
    additions, classify's UPDATE→INSERT conversion, and nuclear-compact
    regeneration (`generate_history(mark_synthesized:)`). Apply skips the
    SQL when the row already exists — stale local snapshots can no longer
    revert newer peer edits or resurrect tombstones.
  - **A6 — channel teardown hygiene**: eager-collapse counts only sync_ids
    with LIVE replication slots (a dead channel's stale confirmations could
    collapse an entry before a live channel relayed it — silent relay
    loss); new `remove_sync_channel_state(sync_id)` retires a channel
    (state + set + slot) so it can't pin compaction.
  - Tests: `SkewToleranceTests` (3), `FilterRemovalGateTests` (3),
    `SynthesisNoClobberTests` (4), + 2 A6 cases in `MultiChannelSyncSet`.
    Full suite 249/249.

### Changed
- **`_lattice_sync_set` is per-synchronizer (A1, Engram Groups increment 0)**:
  PK widened from `(table_name, global_row_id)` to
  `(sync_id, table_name, global_row_id)`; all membership reads/writes
  (`sync_set_add/remove/contains`, `clear_sync_filter`, both
  `reconcile_sync_filter` phases, `classify_entries` preload, the
  pending-query sync-set EXISTS) scope to the owning synchronizer's
  `sync_id`. Two filtered channels on one database no longer share (or
  clobber) membership state — the shared shape made channel A synthesize
  cross-channel DELETEs for channel B's rows (`!matches && in_set`, and
  reconcile Phase-1 removals over the global set), the mechanism class
  behind the Mar 2026 filter-narrowing data loss. `reset_sync_state` now
  wipes only the named channel's set (the multi-slot skip hack is gone).
  Existing databases rebuild on open via `migrate_sync_set_to_per_sync_id`
  (schema-format epoch 4 → 5): one registered replication slot → rows
  attributed to it; otherwise rows drop and reconcile Phase 2
  re-synthesizes membership idempotently. New `MultiChannelSyncSet` gtest
  suite (5 tests) pins isolation, scoped reconcile, both migration paths,
  and scoped reset.

## [1.0.1] - 2026-07-25

### Fixed
- **In-transaction read routing is now thread-scoped.** 1.0.0's fix for
  C-ABI reads missing an open transaction's uncommitted writes routed ALL
  reads through the write connection while a transaction was open — so a
  concurrent reader on another thread could observe uncommitted state,
  breaking reader isolation (caught by the Swift suite's
  `fileStore_otherThreadReads_neverSeeTheOpenTransaction` pin on the first
  run against the released core). `read_db()` now routes through the write
  connection only for the thread that opened the transaction; every other
  thread keeps the dedicated reader and sees committed state only.

## [1.0.0] - 2026-07-25

LatticeCore 1.0.0. The C ABI is frozen and additive-only from this release
(docs/CAPI-STABILITY.md): exactly the 118 exported `lattice_*` functions in
`lattice_capi.symbols`, enforced by an `nm` diff in CI on macOS and Linux.
The on-disk schema-format epoch is 4.

Consolidates 1.0.0-rc.1 (the freeze) plus the post-rc conformance-driven
fixes below. Changes relative to 0.10.11:

### Fixed
- **Cross-SDK conformance: per-property `is_unique` now produces DDL on the
  C-ABI/core paths.** `lattice_property_t.is_unique` survived into the
  descriptors and the schema fingerprint but generated no `CREATE UNIQUE
  INDEX` anywhere — only the Swift bridge's constraint-driven pass ("Phase 8")
  emitted unique indexes, so C-ABI-created databases (Python/Kotlin/JS) never
  enforced uniqueness that Swift-created ones did, including on the same file.
  The C ABI now canonicalizes `is_unique` into single-column constraints (in
  property declaration order) so Phase 8 emits them, and the core registry
  ensure path gained an equivalent `ensure_unique_property_indexes` pass.
  Index naming is identical across all paths (`unique_<table>_<ordinal>`), so
  mixed-SDK reopens find the index already present instead of double-indexing.
  `kLatticeSchemaFormatEpoch` bumped to 4 (guarded, auto-migration-safe DDL;
  existing fingerprinted databases revalidate once and gain the indexes).
- **Cross-SDK conformance: C-ABI reads inside an open transaction see the
  transaction's uncommitted writes.** `lattice_db_count`/`lattice_db_query`
  always executed on the dedicated read-only connection, which under WAL
  cannot see an open transaction on the write connection
  (`lattice_db_begin_transaction`). `read_db()` now routes reads through the
  write connection while it has an open transaction (live autocommit state —
  self-correcting on COMMIT/ROLLBACK); outside a transaction, read routing is
  unchanged.
- **Cross-SDK conformance: dynamic add with a geo-bounds property no longer
  fails with "table has no column named `<name>`".**
  `lattice_object_create_with_schema` rebuilt property descriptors by hand and
  dropped every index/constraint/geo/vector flag, so an `is_geo_bounds`
  property was treated as a plain column and the INSERT targeted the raw
  property name instead of the four expanded
  `<name>_minLat/_maxLat/_minLon/_maxLon` columns. It now shares the C ABI's
  full descriptor conversion, and `swift_dynamic_object` seeds non-nullable
  geo defaults into the expanded columns rather than the raw name.

### From 1.0.0-rc.1


The C ABI freeze (plan WS-C C1 exit; docs/CAPI-STABILITY.md becomes binding:
additive-only from here).

### Changed
- **Default-hidden visibility + `LATTICE_EXPORT`** (stability rule 8): the
  shared library now exports exactly the 118 declared `lattice_*` functions;
  the static libs it absorbs (LatticeCore, LatticeSwiftCppBridge) build
  hidden too, so their C++ symbols no longer re-export through the `.so`.
- `LATTICE_CAPI_VERSION*` macros bumped to 1.0.0 (`lattice_capi_version()`
  returns 1000000). The rc identity is the git tag; the version string keeps
  its documented MAJOR.MINOR.PATCH shape.

### Added
- **C1 slice 3 — Linux SwiftPM fix, C-ABI CI leg, to_json, unified-open
  decision** (plan WS-C; `docs/capi-gap-audit.md` V1, A-11, A-33):
  - **Linux `swift build` of ALL targets fixed** (audit V1): handwritten
    `module.modulemap`s for `LatticeSwiftCppBridge` and
    `LatticeCAPIHeaderCheck` (the pattern LatticeCore/SqliteVec/GoogleTest
    already used). The bridge map needed a twist the audit's fix shape
    missed: an all-textual map fixes Linux but empties the module for the
    Lattice Swift package's `import LatticeSwiftCppBridge` (C++ interop).
    New `swift_module_umbrella.hpp` is the module's single real header —
    Swift's ClangImporter builds the module from it (all bridge headers
    textually inlined, same alphabetical order the synthesized umbrella
    used); every other header is `textual`, and no C++ TU may ever include
    the anchor. Verified: `swift build` green in swift:6.3-noble (all
    targets) AND the Lattice Swift package builds against the fixed tree.
  - **`lattice_object_to_json(obj, max_depth)`** (audit A-11, sized M):
    object-graph → JSON walker implemented ONCE in the bridge
    (`dynamic_object::to_json`, Swift-reachable as `toJson(maxDepth:)`)
    and wrapped by the C ABI. Output contract PINNED to Swift's
    `DynamicObject.jsonObject(maxDepth:)` shape — `globalId`/`id`,
    primitives by declared column type (blobs base64, embedded JSON text
    inlined), vectors omitted, geo `{lat,lon}`/`{minLat…}`, links recursed
    to depth with `{"globalId"}` stubs at boundary/cycle revisits, lists as
    arrays or `{"count"}`/`{"geoBoundsCount"}` summaries, unions
    `{"unionRef"}`, `table:globalId` cycle guard. Feature string `to_json`
    flipped true; contract documented in `lattice.h` +
    `docs/CAPI-STABILITY.md`. 5 new LatticeCAPITests (28 total): scalar
    types/base64/embedded-JSON, link depth + stubs, cycle termination,
    list expand/summarize, unmanaged + error contract.
  - **C-ABI CI leg** (`.github/workflows/capi.yml`, Linux + macOS): builds
    the SHARED LatticeCAPI via CMake, diffs `nm` exports against
    `lattice_capi.symbols` (the freeze gate, now enforced at the linker
    level), runs LatticeCAPITests against the shared library, compiles
    `lattice.h` as pure C11, and pins the V1 fix with a full Linux
    `swift build`. Kept as its own workflow: the linux/macos legs gate the
    core suite; this one gates the ABI.
  - **CMake-on-Linux portability** (surfaced by the new CI leg; the CMake
    path had only ever been exercised on Android/macOS): `LatticeCore` now
    defines `SQLITE_CORE` (parity with Package.swift — without it,
    sqlite-vec.h flips into sqlite3ext.h extension mode on Linux and every
    sqlite3_* call expands to the undefined `sqlite3_api` thunk table), and
    the SqliteVec NEON kernels are gated to Clang (GCC's strict intrinsic
    signatures reject them on aarch64).
  - **Unified `lattice_db_open`: DEFERRED TO 1.1** (drop-gate applied
    honestly — `docs/design-unified-open.md`): the migration value-union
    ABI cannot be pinned while G3's `(rowId, [String: ColumnValue])` shape
    is unlanded in the Swift repo (its `enumerateObjects` is still a stub),
    write-path ownership is undecided, and the bridge's single
    row-migration slot lacks version dispatch. The plan prices the
    fallback as free (additive post-1.0). `unified_open` stays
    reserved-false; the design doc carries the full proposed
    `lattice_open_options_t`/`lattice_migration_step_t` shape and the 1.1
    checklist. Symbols file: 117 → 118 exports
    (`lattice_object_to_json`).

- **C1 slice 2 — C-ABI sync surface + feature functions** (plan WS-C;
  `docs/capi-gap-audit.md` A-8/9/10, A-15, A-22..A-30, A-32):
  - **Sync options** (audit A-22): size-prefixed `lattice_sync_options_t`
    (`struct_size` first member, impl reads `min(caller_size, sizeof)`)
    carrying the 9 sync-tuning knobs + `sync_filter_json`;
    `lattice_sync_options_init()` fills "keep the library default"
    sentinels; `lattice_db_create_with_sync_options(...)` =
    `lattice_db_create_with_sync` + trailing options pointer (the old
    positional creator stays as-is per the additive policy). Knobs wire
    through `configuration::sync_tuning` via the bridge setters, so
    nonsensical values are ignored identically. `sync_id` field is
    RESERVED (must be NULL — fails loudly, so a future override can't be
    silently dropped by older libraries).
  - **Sync progress + observers** (A-22..A-28): size-prefixed
    `lattice_sync_progress_t` + `lattice_db_get_sync_progress` (zeroed on
    a sync-less db); `lattice_db_observe_sync_progress` /
    `lattice_db_observe_sync_state` / `lattice_db_observe_sync_error`
    (context + fn-pointer + destroy pattern, token-returning,
    multi-observer fan-out over the bridge's single callback slot, keyed
    by the underlying instance so cached-instance-sharing handles don't
    clobber each other) + `lattice_db_remove_sync_observer`;
    `lattice_db_close` tears observers down and fires their destroys.
  - **Attach completion** (A-29/30): `lattice_db_detach` (idempotent,
    same bool + reason contract as attach) and
    `lattice_db_last_attach_error` (thread-local copy of the core's
    mutex-guarded accessor).
  - **Feature functions**: row cache on objects
    (`lattice_object_enable/disable/refresh_row_cache`,
    `lattice_object_is_row_cache_enabled`; per-object receiver — A-8),
    `lattice_object_increment_int` (SQL-side atomic increment — A-9),
    `lattice_db_total_statement_count` / `lattice_db_thread_statement_count`
    (A-10), `lattice_db_checkpoint(db, mode)` (0=passive, 1=truncate —
    A-15), `lattice_db_read_upload_floor(db, sync_id)` (A-32; sync-id
    derivation documented in the header).
  - Feature strings flipped true: `checkpoint`, `detach`, `row_cache`,
    `statement_counters`, `sync_progress`, `sync_tuning` (still reserved:
    `read_generations`, `to_json`, `unified_open`). Symbols file
    regenerated (99 → 117 exports).
  - **Tests/LatticeCAPITests**: new gtest target that LINKS the C surface
    (SwiftPM: macOS-only executable, so the Linux `swift run
    LatticeCoreTests` closure never grows the C API library —
    `docs/capi-gap-audit.md` V1; CMake: built everywhere). Behavioral
    coverage for every slice-2 addition plus slice-1 pins: the
    formerly-phantom cross-process observers fire for sibling-instance
    writes, and `receive_sync_data` per-entry isolation.

### Fixed
- `apply_remote_changes` per-entry isolation now covers the WHOLE entry
  apply, not just the instruction execute: an entry naming an unknown
  table (schema drift) threw out of the pre-apply row lookup and aborted
  the whole batch — and entries applied in earlier committed chunks were
  never reported to the caller (the audit's B-2 "applied but unreported"
  pathology recurring at chunk granularity). Failing entries are now
  skipped (not acked; the sender re-sends) while the rest of the batch
  applies. Surfaced by the new C-level
  `CAPIReceiveSyncData.PerEntryErrorIsolation` test.

### Added
- **C1 slice 1 — C-ABI foundation** (plan WS-C; `docs/capi-gap-audit.md`):
  - Versioning/introspection on the C ABI: `lattice_capi_version()`,
    `lattice_capi_version_string()`, `lattice_schema_format_epoch()`,
    `lattice_capi_has_feature(name)` (+ `LATTICE_CAPI_VERSION*` header
    macros). Feature strings cover what exists today; reserved strings are
    documented and return false until they land.
  - Implemented the two **phantom symbols** (audit B-9):
    `lattice_db_observe_cross_process` /
    `lattice_db_remove_cross_process_observer` — declared in the frozen
    header since 2026-03-27 but never defined. Registered over the core
    cross-process notifier's shared batched change-dispatch path.
  - **ABI freeze enforcement**: checked-in canonical export list
    `Sources/LatticeCAPI/lattice_capi.symbols` + `CAPISurfaceTests`
    (declared⊆implemented, implemented⊆declared, symbols-file exact match)
    + `capi_header_compiles.c` compiled as pure C11 in the suite (new
    C-only target `LatticeCAPIHeaderCheck`). Would have caught B-9 the day
    it happened.
  - ABI policy: `docs/CAPI-STABILITY.md` (additive-only post-1.0, enums
    grow at tail, `struct_size` on new pointer-structs, deprecated wrappers
    survive 1.x, thread-local `lattice_last_error`, symbols-file gate).
  - Core: public `lattice_db::schema_format_epoch()` accessor for the
    protected epoch constant.

### Fixed
- `lattice_db_receive_sync_data` (audit B-2, P1): replaced a divergent
  all-or-nothing reimplementation with the same core path the Swift bridge
  uses (`swift_lattice::receive_sync_data` → `apply_remote_changes`):
  per-entry error isolation, returns ONLY successfully-applied ids; total
  failure returns NULL with `lattice_last_error()` set.
- `lattice_db_set_sync_filter` (audit B-3, P1): the impl parsed only the
  core key `"where_clause"` while the header documented `"predicate"` — a
  documented-form filter silently synced ALL rows. Both keys are now
  accepted (documented; `"predicate"` preferred).
- `lattice_db_create_with_migration` (audit B-8, P1): the JSON row
  round-trip silently dropped BLOB columns. Migrating a table with BLOB
  columns (declared, or encountered in old rows) is now an explicit
  documented error instead of silent data loss; full BLOB-capable migration
  rides the unified-open ABI work.

## [0.10.11] - 2026-07-16

### Added
- **Item-A core machinery (additive)**: synchronous invalidation hooks
  (commit/rollback/advance, fired post-commit on the writer thread via the
  transaction-settled drain), the read-generation keeper pool (held-read-txn
  MVCC generations on pooled read-only connections; max 3, TTL + WAL-threshold
  + lifecycle retirement, force-retire protocol), per-path WAL-threshold
  propagation, pacer-driven read-pool maintenance, and the bridge surface for
  all of it (generation-scoped reads, changed-fields hook variant, data_version,
  exception containment throughout). Consumed by lattice 1.0's Results
  redesign; no existing API changed.

### Fixed
- Generation-read TOCTOU: a read racing a force-retire could serve rows from
  the WRONG snapshot with no error — reads now re-validate retirement after
  the statement and retired keepers with in-flight reads are never re-pooled.

### Added
- **Live Results item A, Commit 4** (lattice repo
  `docs/design-results-item-A-SPEC.md`; bridge — consumed by the lattice
  repo's Commit 5): generation + hook surface on
  `swift_lattice`/`swift_lattice_ref`, exception containment.
  - **Synchronous invalidation hook trampoline** (spec §2.3):
    `add_invalidation_hook(context, c_fn, destroy)` /
    `remove_invalidation_hook(token)` — established C-function-pointer +
    context pattern; the callback receives the changed-table array + reason
    (0 = commit, 1 = rollback, 2 = advance) INLINE on the writer's thread,
    and the §2.3 restrictions (atomics only; no SQL; nothing that throws)
    apply to the Swift body verbatim. Additive overload
    `add_invalidation_hook_with_fields` also delivers per-table
    `changed_fields` — non-empty only for UPDATE-only batches with known
    fields (comma-joined deduped union); delivered now, consumed by the
    v1.1 changedFields skip (Commit 8). Backed by new core
    `add_invalidation_hook_detailed` (+ `invalidation_table_change`);
    the Commit-3 basic hook API and payload are unchanged.
  - **Read-generation pool forwarding** (spec §2.2/§3):
    `acquire_read_generation` (0 = refused/no keeper),
    `retain_read_generation`, `release_read_generation`,
    `retire_all_read_generations` (§3.6 lifecycle),
    `read_generations_outstanding` (+`local_`), `run_read_pool_maintenance`,
    and the §1.7 tunables (`set_read_generation_ttl_ms`,
    `set_read_generation_max_age_ms`,
    `set_wal_keeper_eviction_threshold_bytes` + getter,
    `wal_eviction_pending`). Every wrapper is catch-all — sentinels, never
    a throw across interop.
  - **Generation-scoped reads** routed through core `query_at_generation`
    with the SAME SQL builders as the live paths (`build_query_rows_sql` /
    `build_count_sql` extracted in core; bbox builder factored in the
    bridge): `objects_at`, `count_at` (−1 sentinel),
    `objects_within_bbox_at`. Failures (retired/unknown generation,
    interrupted statement, throwing read) return empty/−1 plus the
    per-thread `last_generation_read_stale()` flag (§2.5 tolerant ladder).
  - **`query_ids_at(table, where, orderBy) → [int64]`** (spec §4.1
    materialized-id capture for the memory family): capture transaction +
    per-store write gate + bounded LOCKED sleep-backoff retry (~250 ms
    budget), degrading to empty + stale. Id order ≡ row query order by
    construction (same builder, `id` select list).
  - **`data_version() → int64`** on the dedicated non-transaction
    `xproc_read_db_` connection (−1 on failure) — the §4.4 cross-process
    belt Commit 6 consumes; changes on foreign-connection commit only.
  - Tests: 8 new (`BridgeGeneration.*`) — synchronous same-thread hook
    delivery through the bridge, generation read round-trip + MVCC pin,
    retired/unknown-generation sentinel path, memory-store acquire refusal,
    id-vector order ≡ row order, fault injection (throwing read ⇒ empty +
    stale, process alive), data_version foreign-commit-only, changed_fields
    payload (INSERT ⇒ empty; UPDATE-only list append ⇒ property name).
    Full suite 223/223 green.
- **Live Results item A, Commit 3** (lattice repo
  `docs/design-results-item-A-SPEC.md`; core only — bridged in Commit 4):
  - **Synchronous invalidation hooks** (spec §2.3):
    `lattice_db::add_invalidation_hook`/`remove_invalidation_hook` fire
    inline on the writer's thread once per settled top-level transaction —
    after the commit is durable, BEFORE the scheduler-dispatched
    table-observer fan-out — fanned to every alive same-path instance via
    the instance registry (sync-handle commits reach app-handle hooks
    synchronously). Payload: changed table names + reason
    (`commit`/`rollback`/`advance`). Rollbacks signal too (wired at the
    `discard_change_buffer` rollback hook); empty-buffer commits
    (bookkeeping-only transactions) signal with an empty payload — every
    commit grows the WAL a keeper pins. Callback contract is normative:
    atomics/leaf-locks only, no SQL, nothing that can throw.
  - **Read-generation keeper pool** (spec §2.2/§2.5):
    `acquire_read_generation`/`retain`/`release` pin a held read transaction
    (`BEGIN` + pin SELECT) on a pooled dedicated read-only connection (cap
    3, cache_size clamped to 2,000 pages); `query_at_generation` executes
    reads at that MVCC snapshot and never throws (retired/interrupted reads
    return nullopt → tolerant ladder). Memory-family stores (private
    `:memory:`, named shared-cache) and Emscripten are refused keepers
    (spec §4.1). Pool exhaustion force-retires the oldest generation.
  - **WAL-retention policy** (spec §3): `run_read_pool_maintenance()` —
    callable with no synchronizer — TTL-retires idle generations (30 s
    default; "active reads" = in-flight statements), force-retires past an
    absolute age cap, and executes pending threshold evictions. The WAL
    hook's frame count arms a per-path eviction flag at
    `wal_keeper_eviction_threshold_bytes` (16 MB default, tunable): ALL
    same-path keepers force-retire (§3.4 protocol: retiring flag +
    `sqlite3_interrupt` + bounded COMMIT retry) and one bounded
    TRUNCATE-else-PASSIVE checkpoint runs in the reader gap.
    `read_generations_outstanding()` aggregates per PATH across
    `instance_registry::for_each_alive` (the synchronizer owns its own
    `lattice_db` — consulting one instance would always read 0).
  - **Pacer interplay** (spec §3.3): `maybe_checkpoint`'s TRUNCATE keeps its
    attempt-with-budget + PASSIVE fallback (no outstanding-gate); when
    beaten by a keeper it now issues `request_generation_advance()`,
    delivered through the invalidation-hook path per path.
  - **Per-store write gate** (spec §4.1): shared-cache memory stores publish
    a per-path recursive gate (`instance_registry::write_gate`); lattice
    write-transaction entry points (`begin_transaction`/`commit`/`rollback`,
    `write`, `add`, `add_bulk`, `remove` cascade) and sync's chunked apply /
    mark-synced paths hold it for the transaction, so generation captures
    and cross-connection writes never overlap (no surfaced SQLITE_LOCKED in
    either direction). File/isolated-`:memory:` stores: no-op.
  - **Close ordering** (spec §4.6): `close()`/`~lattice_db` retire the pool
    (COMMIT keeper txns, close pooled connections) before `db_`/`read_db_`
    teardown; post-close generation reads return empty.
  - `database::interrupt()` (sqlite3_interrupt wrapper) for the force-retire
    protocol.

### Fixed
- **Item-A adversarial verification, CORE findings** (spec
  `docs/design-results-item-A-SPEC.md` in the lattice repo):
  - **Finding 1 (MAJOR — `query_at_generation` TOCTOU):** a reader that
    passed the liveness check and bumped `in_flight` but was descheduled
    before its statement started could be lapped by a force-retire
    (pool-cap victim / max-age / retire-all / WAL eviction):
    `sqlite3_interrupt` no-ops on a not-yet-started statement, the keeper
    COMMITted, the connection was re-pooled, and a new acquire re-pinned
    it — the delayed SELECT then ran at the WRONG snapshot with no error
    and no stale sentinel. Two-sided fix: (a) `commit_and_pool` never pools
    a connection whose generation still has `in_flight > 0` statements
    (drops it — closing a connection is cheaper than a wrong-snapshot
    read); (b) `query_at_generation` re-checks `retiring` after the
    statement returns (`retiring` is set, release, under the pool lock
    before every keeper COMMIT, so a wrong-snapshot read must observe it)
    and yields nullopt → tolerant ladder. Pinned deterministically via a
    new test seam (`test_hook_generation_query_gap_`) that widens the gap
    between the in-flight bump and statement execution; new diagnostics
    accessor `idle_read_pool_size()`.
  - **Finding 2 (MAJOR — WAL eviction threshold never reached
    synchronizer/IPC instances):** `wal_keeper_eviction_threshold_bytes_`
    is read by each instance's OWN WAL hook, and the synchronizer owns its
    OWN `lattice_db` per path — so sync-applied commits policed the default
    forever. `set_wal_keeper_eviction_threshold_bytes` now fans out to
    every alive same-path instance via `instance_registry::for_each_alive`
    AND records a registry-level per-path value
    (`instance_registry::set_wal_eviction_threshold_for_path` /
    `wal_eviction_threshold_for_path`) that new instances adopt at open
    (after registration). Isolated `:memory:` stores stay instance-local
    (they share the literal registry key without sharing storage).
  - **Finding 3 (MINOR — spec §3.2's second enforcement caller dropped):**
    the sync pacer now runs read-pool maintenance each cycle at the
    `maybe_checkpoint` cadence via new
    `lattice_db::run_read_pool_maintenance_all_instances()`, aggregated
    per path like the TRUNCATE gate — the keepers live on the app handles,
    not the synchronizer's own instance.
  - Tests: `ReadGeneration.ForceRetireRaceNeverServesWrongSnapshot`
    (deterministic TOCTOU pin; verified to fail with either fix half
    reverted), `ReadGeneration.QuiescentRetirePoolsConnection` (no pooling
    regression), `ReadGeneration.WalEvictionThresholdPropagatesAcrossSamePathInstances`,
    `ReadGeneration.WalEvictionThresholdIsolatedMemoryStaysLocal`,
    `Sync.PacerRunsReadPoolMaintenancePerPath` (verified to fail without
    the pacer call).

## [0.10.10] - 2026-07-12

### Added
- Bridge forwards `rollback()` on `swift_lattice`/`swift_lattice_ref`
  (core `lattice_db::rollback` already existed) — enables the Swift
  `transaction { }` rollback-on-throw fix (1.0 item G8).

## [0.10.9] - 2026-07-12

### Fixed
- **Transaction-settled observer delivery for memory DBs**: in-memory (and
  Emscripten) update hooks now only buffer; delivery drains after the
  statement that closes the transaction — observers no longer run inside the
  writer's open transaction (shared-cache readers can't hit SQLITE_LOCKED;
  callback exceptions no longer unwind through SQLite's C hook frame).
  Memory-DB observers now see ONE batch per logical transaction in commit
  order, matching file DBs. A rollback hook discards buffered changes (fixes
  a latent file-DB phantom-notification-on-rollback bug), and flush_changes
  drains until empty (fixes stranded observer write-backs).
- **Sync fan-out for named memory**: synced-status AuditLog updates now reach
  all same-name shared-cache handles (new storage_shared_across_instances()
  policy helper); isolated `:memory:` stays local-only.
- **vec0 gap-reconcile reads `main.<table>`**: on an attached clone
  connection the bare table name resolved to the TEMP union view, healing
  the attached lattice's rows into main's vec index as permanent orphans
  (scheduling-dependent; surfaced as a CI flake).

## [0.10.8] - 2026-07-11

### Fixed
- **Path-exact detach**: `lattice_db::detach(lattice&)` resolved the alias by
  recomputing it from the filename stem with no path verification — detaching
  a never-attached lattice whose stem matched an attached one silently
  DETACHed the wrong database. Now resolves by exact path; unknown path is a
  clean no-op.
- **Uncached clone factory**: new `LatticeCache::create_uncached` /
  `swift_lattice_ref.createUncached` for query-only clone connections — the
  keyed cache deduped a clone whose stripped config matched its parent and
  returned the PARENT instance, so the clone's ATTACH mutated the parent's
  own connection.
- ATTACH alias identifier double-quote escaped; `sync_tuning::apply()` drops
  `chunk_size` 0 and nonpositive backoff delays; bridge delay setters require
  `> 0`; `path_is_memory` only classifies `file:`-prefixed URIs (an on-disk
  path merely containing `mode=memory` is a regular file).

## [0.10.7] - 2026-07-11

### Fixed
- **URI-capable connections everywhere**: `SQLITE_OPEN_URI` is set on every
  connection (SQLite only URI-parses names starting with `file:`, so plain
  paths are unaffected). Fixes attaching a named-memory lattice to a
  file-backed lattice, which previously created and attached an empty
  LITERAL file named `file:<name>?mode=memory&cache=shared`.
- **attach SQL escaping**: the attached path and the union views'
  `'<label>' AS _source` literal are single-quote escaped.
- **Sync tuning validation**: `swift_configuration.set_sync_*` setters ignore
  nonsensical values (`chunk_size <= 0` would permanently stall uploads;
  negative delays/windows dropped).
- **Instance-cache tuning fingerprint**: two opens of the same path with
  different sync tuning no longer silently share the first opener's
  synchronizer.
- **`last_attach_error()` thread safety**: mutex-guarded.

## [0.10.6] - 2026-07-11

### Added
- **Sync tuning plumb-through (1.0 item I1)**: `configuration::sync_tuning` —
  an all-optional overlay (chunk_size, reconnect/backoff knobs,
  stable_connection_ms, upload_coalesce_ms, checkpoint intervals,
  use_upload_floor) forwarded into every synchronizer the database creates
  (WSS and IPC). Unset fields keep sync.hpp's defaults. Bridge:
  `swift_configuration.set_sync_*` setters expose every knob to Swift.
- **Named in-memory identity (1.0 item E1, core side)**:
  `configuration::path_is_memory()` / `is_in_memory()` recognize named memory
  URIs (`file:<name>?mode=memory&cache=shared`). Same-name handles share one
  same-process database with exactly-once cross-instance observation via the
  URI-keyed instance registry; distinct names are isolated. Read-only side
  connections (`read_db_`, `xproc_read_db_`) stay null for all memory forms,
  and no cross-process notifier is created for memory URIs (process-local).

## [0.10.5] - 2026-07-11

(Note: the apply-path scan-storm and destroy-from-callback fixes formerly
listed here actually shipped in 0.10.4 — see that entry.)


### Added
- **attach/detach rework (1.0 items ATT-1..ATT-3)**: `lattice_db::attach` is
  now idempotent (repeat attach of the same (alias, path) is a no-op; duplicate
  SQLite alias tolerated), serialized behind an attach mutex, validates the
  peer's schema through its own live handle BEFORE attaching (mismatch throws
  cleanly with no side effects), and is null-tolerant on sync-enabled lattices
  (fixes a `read_db_` null-deref crash). New `detach(lattice_db&)` /
  `detach_alias()` drop the attachment's union views, DETACH with bounded
  retry on transient locks, and rebuild remaining views order-independently
  via `rebuild_attached_views()`. Bridge: `swift_lattice::attach/detach`
  return `bool` with `last_attach_error()` — C++ exceptions no longer cross
  the Swift interop boundary (consumed by lattice's throwing ATT-4 surface).

## [0.10.4] - 2026-07-08

### Added
- **Upload pacing machinery (ships default-off)**: the hot upload-trigger sites
  (AuditLog observer, upload tail-call, post-ACK next-window kick, ack-timeout
  resend) now route through `request_upload()` — the first request after an idle
  period dispatches immediately (leading edge), while requests inside the
  coalescing window collapse into one trailing-edge tick fired by a
  per-synchronizer pacer thread. `sync_config::upload_coalesce_ms` defaults to
  `0` (exact legacy immediate dispatch) for the built-in WSS/IPC synchronizers;
  consumers that measure a need can opt in.
- **Periodic WAL checkpointing**: the pacer drives a PASSIVE checkpoint every
  `checkpoint_passive_interval_ms` (default 60s) — unconditionally, including
  while disconnected — and an idle-gated TRUNCATE every
  `checkpoint_truncate_interval_ms` (default 300s) with a busy budget and a
  same-cycle PASSIVE fallback so backfill progress always happens. New
  `database::wal_checkpoint(truncate, busy_budget_ms)` primitive returns
  `(rc, busy, log, checkpointed)`. Fixes unbounded `-wal` growth under
  long-lived daemon connections (1.1 GB observed).
- **Incremental upload floor**: a per-slot `upload_floor` cursor on
  `_lattice_replication_slots` (guarded ALTER; schema format epoch 1 → 2) turns
  each upload pass from O(AuditLog) into O(send window).
  `query_audit_log_for_sync` gains `(min_id_exclusive, limit)` — the pending
  query is a PK range scan bounded to one send window even against a stalled
  server. The floor is only a scan bound (sync-state rows stay the source of
  truth): it advances only past resolved entries (ACK or skip), and a stale-low
  floor merely re-scans a window that filters back out. The send window now caps
  total in-flight, not sends-per-invocation. Kill-switch:
  `sync_config::use_upload_floor` (default true) restores the unbounded queries.
- **Opt-in row cache on `dynamic_object`**: `enableRowCache()` puts an object in
  materialized-read mode — property gets serve from the hydrated snapshot (zero
  SQL for query-fetched objects; `refreshRowCache()` is one `SELECT *`), with a
  known-NULL contract (`nullptr` in the snapshot = known NULL; an absent key
  falls through to the live per-column path — slower, never wrong). Writes stay
  write-through and mirror stored forms into the snapshot; links/lists/unions
  always read live; `disableRowCache()` restores the default path, which is
  untouched when the cache is off. Ref-level forwards expose the API to Swift,
  and materialized reads serve the primary key from the handle itself —
  `detached()` on a materialized object is 0 SQL statements.
- `dynamic_object::increment_int_field()` — atomic SQL-side
  `SET col = col + ?` increment under the write lock: no read-modify-write race
  and half the statements of get+set.
- SQL statement counters for statement-budget regression tests: process-global
  `database::total_statement_count()` (spans all connections) and thread-local
  `database::thread_statement_count()` (race-free under parallel test suites).

### Changed
- `classify_entries` preloads are gated on batch size: batches of ≤64 entries
  use the indexed per-row helpers instead of scanning all of
  `_lattice_sync_set` and every filtered table — steady-state paced ticks carry
  a handful of entries; bulk catch-up batches preload exactly as before.
- Catch-up continuation: when an upload pass fills its send window and makes
  progress (sent or skip-resolved), the next pass dispatches immediately instead
  of waiting for a coalesce/ACK signal — a floor-bounded backlog drains without
  per-window added latency, and a stalled server still can't spin the loop.
- The ack-timeout resend gains consecutive-failure backoff (10s → 20s → …
  capped at 5 min, reset by any ACK) — a stalled server is no longer
  re-hammered with the same window at a fixed cadence.

### Fixed
- **Self-hang when an observer callback releases the last lattice
  reference**: the destructor's in-flight-callback drain wait now excludes
  the current thread's own holds (it spun on itself forever — the
  long-standing intermittent test-suite hang), and a scheduler shutdown
  reached from its own worker detaches instead of self-joining.
- **Apply-path scan storm**: per-sync-mode applies write one
  `_lattice_sync_state` row per entry, and `flush_changes`' change→audit
  lookup reverse-scanned the entire AuditLog for each (no covering index) —
  1000-entry IPC batches against a 187k-row AuditLog burned minutes of CPU
  per batch, starving ACKs into a permanent resend storm. Pass 2 now skips
  never-audited bookkeeping tables, and AuditLog gains
  `idx_audit_log_change_lookup` (schema format epoch 2 → 3, same unreleased
  train).
- **Pacer ABBA deadlock**: the pacer thread held its coordination mutex while
  performing DB work (WAL checkpoints, inline coalesced ticks under an
  immediate scheduler). A writer mid-`sqlite3_step` holds the connection mutex
  and its change-hook observer calls `request_upload()`, which takes the pacer
  mutex — the two orders deadlock whenever a checkpoint heartbeat coincides
  with a commit. The pacer now releases its mutex around all DB work.
- **Reconnect backoff no longer resets on flappy opens**: `reconnect_attempts_`
  was reset on every `on_websocket_open`, so an endpoint flapping open→error
  re-armed a ~1s reconnect storm forever. The reset now fires on close/error and
  only when the connection was genuinely up for at least
  `sync_config::stable_connection_ms` (default 60s), so the exponential ladder
  escalates as intended.
- **Exact windowed upload counters**: progress `pending` was incremented with
  the full classified backlog before sends were windowed, so multi-window
  catch-ups re-counted the un-sent remainder every pass — `pending` ratcheted
  unboundedly and never returned to 0, permanently blocking `drain()` and any
  idle-gated maintenance. Invariant now: `pending` == in-flight
  (sent-but-unACKed), maintained at every in-flight mutation; `total` counts
  only entries actually sent. `drain()` can exit mid-backlog.
- The pacer thread starts whenever checkpointing is enabled, not only when
  coalescing is — the WAL checkpoint heartbeat no longer silently dies with
  coalescing off.
- BridgeTests macOS compile: migrated to `shared_for_lattice` and by-ref
  `push_back` after the underlying API changes.

## [0.10.3] - 2026-07-04

### Fixed
- **Windowed uploads**: `send_entries` blasted the entire backlog in one burst
  (25 × ~1 MB frames in seconds), blowing up relay backpressure until the server
  reset the connection mid-send. Sends are now windowed to 2 chunks per
  invocation — entries beyond the window stay pending (not in-flight) and the
  ACK-drain path ships the next window; the ack-timeout resend covers a lost one.
- **Reconnect after a transport error without a close event**: a connection
  reset left `is_connected_` true, so the reconnect gate refused to run and the
  synchronizer sat dead until process restart. `on_websocket_error` now marks
  the transport disconnected before scheduling the reconnect.

## [0.10.2] - 2026-07-04

### Fixed
- Linux/Docker build: the bridge header's WAL maintenance calls
  (`sqlite3_wal_checkpoint_v2`, `sqlite3_wal_autocheckpoint`, `sqlite3_exec`)
  are replaced with their exact SQL equivalents (`PRAGMA
  wal_checkpoint(TRUNCATE)`, `PRAGMA wal_autocheckpoint=N`, `PRAGMA optimize`) —
  in translation units that include `sqlite3ext.h` every `sqlite3_*` name is a
  macro over an undeclared extension pointer, breaking the build. `checkpoint()`
  keeps its busy/log/checkpointed telemetry from the pragma's result row.

## [0.10.1] - 2026-07-03

### Fixed
- Value-path (pre-FRT) migration backlink API:
  `migration_take_backlink_result` was declared FRT-pointer-only and
  `migration_lookup_backlinks` was defined only inside the FRT branch — below
  the FRT floor (iOS < 16.4) the first failed to import correctly in Swift and
  the second was a linker hole. Both now follow the dual-declaration
  convention, with value-path definitions returning an empty ref
  (`isValid() == false`) when absent. No behavior change on the FRT path.

## [0.10.0] - 2026-07-03

### Added
- **iOS 15 support — `LATTICE_HAS_FRT` floor switch**: Swift foreign-reference
  types are hard-floored at iOS 16.4 / macOS 13.3 and don't back-deploy. Below
  the floor the `*_ref` handle family now compiles as plain copyable value types
  over the same `shared_ptr`-owned state (factories return by value; the
  delegating surface is `const` so Swift holds the handles in `let`s), so the
  existing C++-interop Swift code runs on iOS 15 without a separate C backend.
  `std::format` is gated behind availability (`LATTICE_HAS_STD_FORMAT`) and the
  minimum iOS version drops to 15.
- **Schemaless (dynamic) open**: the full Swift schema (property descriptors,
  unions, constraints) is persisted into `_lattice_meta` on the DDL path and
  reconstructed on an open with no compile-time types (with a
  `sqlite_master`/PRAGMA fallback). `swift_lattice_ref.create_dynamic(config:)`
  opens read-only with no DDL; `dynamic_table_names()` /
  `dynamic_properties_for()` expose the schema to Swift. Backs the Lattice MCP
  query server, which now reads live rooms directly — no checkpoint required.
- **Union type support**: schema, storage, and bridge layer for discriminated
  union fields; union table schema evolution (rebuild on case addition); union
  values set in migration callbacks are persisted correctly (tables created
  before the migration loop, values persisted after the table rebuild).
- **IVF vector search**: sqlite-vec upgraded to v0.1.10; count-only
  nearest-query path; nearest-query CTE builder extracted.
- **`@Unique(compoundedWith:)` on link-kind fields**: link columns live in a
  separate table, so the UNIQUE index is built on shadow `<field>__link_gid`
  columns kept in sync by link-table triggers (shadow columns never ride sync).
  Adding a `@Unique` constraint over existing duplicate data auto-deduplicates
  (keeps the newest row per group) before retrying index creation, and a bare
  `@Unique` (no arguments) now generates its constraint.
- **Fresh-peer replay handshake (IPC)**: a recreated synced DB used to receive
  nothing on reconnect (the peer's sync set marked every row already-synced).
  An IPC synchronizer that has never applied a remote entry now announces a
  `replay_request` on connect, and the peer re-arms its filtered snapshot
  (reset + reconcile + upload). IPC only — never WSS.
- **Bounded teardown drain**: `drain(deadline)` runs one upload pass and waits
  until everything sent is ACKed, the connection dies, or the deadline passes;
  teardown runs it with a single 2s budget shared across all synchronizers.
  Dropping the last reference right after a write no longer cuts the in-flight
  sync entry. Definitively idle synchronizers skip the drain round-trip
  entirely.
- `find_indices()` bridge method: position-only list queries from joined SQL,
  skipping dangling links.
- Batched `generate_history()` (per-table batches in their own transactions,
  with a transient dedup index) and `cxx_error` propagation of C++ exceptions
  across the Swift bridge.
- `LATTICE_LOG_LEVEL` env var seeds the log level (0=off … 4=debug) without
  code changes.
- Comprehensive sync system documentation.

### Changed
- **No more `ANALYZE` at open.** `database::database` no longer runs `ANALYZE` on
  every read-write open — on multi-GB databases this scanned every index (seconds
  of I/O) while holding the write lock at the worst possible moment. Stats now
  refresh incrementally: `PRAGMA analysis_limit=400` is set at open and a
  best-effort `PRAGMA optimize` runs in the destructor. Long-lived processes that
  never destruct cleanly should run `PRAGMA optimize` from their own maintenance
  paths.
- **WAL bounded via `journal_size_limit`.** Read-write connections set
  `PRAGMA journal_size_limit=256MB` so successful TRUNCATE/RESTART checkpoints
  shrink the `-wal` file instead of leaving it fully allocated.
- **Busy timeout is configurable and defaults to 30s.** New
  `configuration::busy_timeout_ms` (default `kDefaultBusyTimeoutMs` = 30000,
  previously hardcoded 5000) applies to all connections of a `lattice_db`.
  Interactive apps that write on the main thread should set a small value
  (e.g. 5000). `begin_transaction` now zeroes the statement-level timeout during
  its retry loop and uses a wall-clock 30s deadline — previously each BEGIN
  attempt busy-waited the full statement timeout *and* the loop only counted its
  own sleeps, multiplying the worst-case wait far past the intended budget.
- **LatticeCache: build on-disk instances outside the cache lock.** `get_or_create`
  no longer holds `mutex_` across `swift_lattice` construction (DB open, migration,
  `ensure_swift_tables` COMMIT, sync/IPC setup). Concurrent opens of the same key now
  de-dup via a per-key in-flight `std::shared_future` instead of serializing the whole
  function, so `get_by_pointer` (the per-object materialization / `resolve()` hot path)
  and unrelated opens no longer block while another connection is opening or migrating.
  The `:memory:` path is unchanged (still constructs under the lock; each open stays a
  distinct instance).
- **Read-only opens are WAL-aware; `immutable` mode removed.** SQLite's
  `immutable=1` structurally ignores the `-wal` file, so a reader saw only the
  last checkpoint (a live DB with a 213 MB WAL read as 0 rows).
  `open_mode::read_only_immutable` is gone; read-only opens join a concurrent
  writer's WAL and see committed-but-not-yet-checkpointed rows.
- **Cascade delete overhauled**: indexed lookups (link / virtual-link / list
  tables by target) replace per-table try/catch scans, with bulk DELETE per
  cascade target; the parent DELETE and cascade cleanup commit in a single
  transaction; cascade audits are delivered to table observers in one batch.
- **Batched table observers**: `add_table_observer` callbacks now take
  `const std::vector<change_event>&`; `flush_changes` dispatches once per WAL
  flush with each table's slice, so a 3-row transaction delivers one 3-element
  batch and wire-relay consumers ship one frame per logical transaction.
- AuditLog observers fire once per row, not coalesced per batch — consumers
  that yield the specific delivered row no longer strand the rest of a
  multi-row transaction with `isSynchronized=0`.
- Upserts emit `DO NOTHING` when the `DO UPDATE SET` clause would be empty
  (previously invalid SQL), and the conflict path re-reads `globalId` from the
  write connection so link writes never reference nonexistent globalIds.
- Preserved globalIds are lowercased at ingestion (`bind_managed`): uppercase
  `UUID.uuidString` values broke case-sensitive TEXT joins through link tables
  (`@Relation` backlinks silently filtered synced rows out).
- Logging is thread-safe (mutex-protected `fprintf` + `fflush`).

### Fixed
- **Sync state collapses against the live slot registry (+ startup heal)**:
  audit entries collapse to `isSynchronized=1` once every sync channel has
  acknowledged them, but the check compared against an init-time config
  snapshot — a configured-but-never-running channel made collapse unreachable,
  orphaning `_lattice_sync_state` rows and wedging the passive pending count.
  Both mark paths now compare against the live `_lattice_replication_slots`
  registry, and `heal_collapsed_sync_state()` at open repairs existing
  databases.
- **Unshare no longer fleet-deletes**: narrowing a sync filter emitted plain
  DELETE audit entries that rode the normal upload pipeline — the server
  applied and relayed them, destroying every peer's copy. Filter-removal
  DELETEs now carry a `__lattice_filter_removal` marker and are scoped to one
  IPC hop; WSS receivers skip applying marked DELETEs but still ACK them.
- **At-least-once delivery**: a sent frame can vanish without any transport
  error. After `send_entries`, a timer waits up to 10s for the batch's ACKs and
  releases + re-enqueues any entries still in-flight, so dropped frames recover
  without waiting for a reconnect. Re-delivery is safe (applies are idempotent
  via `ON CONFLICT(globalId) DO UPDATE`).
- **IPC dialer auto-reconnect**: IPC synchronizers hard-disabled reconnection
  and stayed dead forever after a peer restart. `sync_transport::
  supports_reconnect()` now drives the behavior — dialers (with a socket path)
  redial; server-accepted fd wrappers never do.
- **Busy timeout installed before open-time pragmas**: the busy handler was
  configured after `PRAGMA journal_mode`/`cache_size` ran, so the very first
  statement of every connection had no lock protection — a concurrent open or
  in-flight writer made open throw "database is locked" instantly.
- **Close-after-use safety**: an atomic `closed_` flag on the database wrapper
  is checked at the top of each SQL op, `close()` only sets the flag
  (`sqlite3_close_v2`; the connection is freed solely in the destructor after
  sync/scheduler threads join), and the Swift write funnels early-return when
  closed — a reader on another thread can never dereference a freed handle
  (previously a logout-time `Lattice.delete()` under a live `@LatticeQuery`
  crashed). `LatticeCache::evict()` no longer erases `ptr_cache_` (use-after-
  free when delete/close raced a concurrent read).
- `dynamic_object::get_object()` on an unset to-one link returned by segfault:
  a nil link now yields an empty (unmanaged) object, and missing target tables
  in partially reconstructed schemas are null-checked.
- LatticeCache re-entrancy deadlock: SQLite's commit hook fires synchronously
  inside `swift_lattice` construction and re-entered the cache mutex via
  sibling observer notification; the mutex is now recursive.
- Conflicting-URL same-process siblings are kicked off the sync flock
  (`teardown_sync(fire_handoff: false)`) so a new opener with a different
  `wssEndpoint` can acquire sync ownership; same-URL dormants still skip
  silently.
- Cascade-clean of link and union tables on row delete: the cascade filter
  skipped every link table, so deletes left orphaned link rows whose traversal
  segfaulted on peers; union tables (no `rhs` column) get a dedicated
  post-cascade pass, and are skipped by the generic rhs cascade.
- vec0: correct table names for schema-qualified (attached) model tables; the
  vector CTE joins the per-schema model table instead of the UNION ALL view;
  IVF reconcile uses a LEFT JOIN on the `_rowids` shadow table.
- WASM/browser build: no-thread guards for the reconnect backoff loop (ran
  inline under `immediate_scheduler` and froze the tab), the ack-timeout
  resend, and vec0 reconciliation; the bridge try/catch utility is gated behind
  `__BLOCKS__` for non-blocks compilers.

## [0.9.2] - 2026-03-27

### Added
- `lattice_set_log_level()` in the C API.

### Fixed
- vec0 tables created lazily at query time are backfilled from the model table
  on creation — rows inserted before the vec0 table existed (C API / Python /
  Kotlin path) are searchable again (restores the reconciliation removed in
  0.9.1's move to init-time).

## [0.9.1] - 2026-03-26

### Added
- `rebuild_vec0()` / `vacuum_vec0()` APIs for explicit vector-index
  maintenance.
- `apply_remote` diagnostic logging for sync debugging.

### Changed
- vec0 reconciliation moved from per-query to init-time
  (`ensure_swift_tables`), filling gaps from cross-connection IPC sync writes
  without taxing every query.

### Fixed
- `has_value()` falls through to a DB check when the property isn't in the
  `properties_` map — Optional property loading works on models not passed to
  Lattice init (e.g. AuditLog queried via the ORM).
- Defensive vec0 orphan cleanup on delete handles entries left behind by
  unreliable DELETE triggers under write contention.
- `get_table_name` uses the proper accessor.

## [0.9.0] - 2026-03-16

- Re-release of 0.8.6 under a new minor version — no source changes (the tag
  points at the same commit as 0.8.6).

## [0.8.6] - 2026-03-16

### Added
- **VirtualList / VirtualLink**: polymorphic relationships via discriminated
  link tables with `rhs_type` columns; the sync receiver creates virtual link
  tables (with `rhs_type`) when the audit entry carries `rhs_type` in its
  changed fields.
- **Link table observation**: internal-table changes fire both link-table and
  parent-table observer notifications with changed field names, enabling Swift
  Observation property tracking on relationship mutations.
- Explicit IPC socket path support (cross-platform IPC between processes with
  different HOMEs).
- vec0 write-path reconciliation (`reconcile_vec0`) with hardened embedding
  triggers.
- Expanded C API surface, plus a native C++ unit-test suite (vendored
  GoogleTest + CMake build): Bridge, CascadeDelete, InstanceLifecycle,
  MultiConnection, Observation, Query, Schema, SyncUnit, and Vec0 tests.

### Changed
- Junction tables are eagerly created at startup (fixes relay/downstream
  nodes that receive link rows before ever writing one).
- `COLLATE NOCASE` on all link-table globalId queries for case-insensitive
  matching.
- List `size()` uses `load_if_needed()` for Collection conformance
  consistency.

### Fixed
- Cascade delete removes referencing link-table entries when objects are
  deleted.
- Cross-process notifications resolve internal tables to a parent UPDATE with
  property names and a parent rowId lookup.

## [0.8.5] - 2026-03-06

### Added
- `_lattice_post_cross_process_notification()` test helper for posting Darwin
  notifications from external writers.

### Fixed
- Cross-process sync progress observer not firing for AuditLog UPDATEs: when
  the sync daemon marks entries synced (`isSynchronized=1`) no new audit rows
  appear, and the cursor-based notification handler returned early — passive
  progress observers never re-queried `pending_sync_entry_count()`. A synthetic
  AuditLog UPDATE notification now fires in the empty-rows path.

## [0.8.4] - 2026-03-05

### Changed
- **Unlimited reconnect with capped exponential backoff**: the synchronizer
  used to give up after 6 attempts (~63s), permanently killing sync in
  long-lived daemons on a transient outage. `max_reconnect_attempts` now
  defaults to 0 (unlimited) with the delay capped at 60s
  (1s, 2s, 4s, 8s, 16s, 32s, 60s, 60s, …).

## [0.8.3] - 2026-03-05

- Re-release of 0.8.2 — no source changes (the tag points at the same commit
  as 0.8.2).

## [0.8.2] - 2026-03-05

### Fixed
- Deadlock in `mark_as_synced` under `immediate_scheduler`: the in-flight
  mutex was held across a synchronous `scheduler->invoke()` whose upload path
  re-locked the same non-recursive mutex; the lock is released before invoking.
- `receive_sync_data` crash: C++ exceptions are caught at the Swift boundary
  (previously `std::terminate` → SIGTRAP) and surfaced via the
  `last_receive_error()` accessor.
- Migration lookup crash when the target model has new columns: schema
  properties are filtered to columns that exist in the DB so `detach()` no
  longer SELECTs not-yet-added columns ("no such column").

## [0.8.1] - 2026-03-04

### Added
- `LATTICE_DISABLE_XPROC` env-var kill-switch for cross-process notifications.
- `backdate_replication_slots()` test helper for deterministic stale-slot
  eviction.

### Changed
- `notify_changes_batched` coalesces AuditLog table observers to fire at most
  once per batch (model table observers still fire per row).

## [0.8.0] - 2026-03-04

### Added
- **Replication slots** for slot-aware audit log compaction: `safe_compact`
  deletes only entries confirmed by all synchronizers; `force_compact`
  regenerates snapshots and resets slot cursors; stale-slot eviction with a
  configurable threshold.
- `is_sync_agent()` — file-lock-based sync ownership detection.
- Sync error and state-change callbacks (`set_on_sync_error`,
  `set_on_sync_state_change`).
- `pending_sync_entry_count()` for cross-process progress observation.
- `distinct_by` support on `count()` and `objects()`; `combinedNearestQuery`
  supports `distinctBy` for nearest results.
- C++ try/catch bridge utility.

## [0.7.0] - 2026-03-03

### Added
- **Sync Progress API**: Real-time upload/download progress tracking
  - `synchronizer::sync_progress` struct with `pending_upload`, `total_upload`, `acked`, `received` counters
  - `get_progress()` polling and `set_on_progress()` callback APIs
  - `lattice_db::get_sync_progress()` aggregates progress across all synchronizers (WSS + IPC)
  - `lattice_db::set_on_sync_progress()` callback fires on synchronizer thread
  - Swift bridge: `sync_progress_*()` polling methods and `set_on_sync_progress()` C callback
- **Owned-DB Synchronizer Architecture**: Each synchronizer owns a dedicated `lattice_db` connection
  - Constructor takes `std::unique_ptr<lattice_db>` instead of `lattice_db&`
  - Each synchronizer runs on its own `std_thread_scheduler`, isolating sync I/O from the caller's thread
  - Cross-process notifications bridge writes between parent and sync connections
  - Eliminates SQLite write contention between sync operations and application writes
- **Instance Guard System**: Safe cross-instance observer notifications
  - `instance_guard` with atomic `alive` flag and `notify_refcount` for in-flight call tracking
  - `instance_registry::for_each_alive()` replaces raw `get_instances()` — prevents use-after-free when instances are destroyed during notification
  - Destructor spins on `notify_refcount` before proceeding, ensuring in-flight `notify_change()` calls complete
- **Scheduler Resilience**
  - `std_thread_scheduler::run_loop()` catches exceptions from work items (logs and continues instead of killing the thread)
  - `scheduler::shutdown()` virtual method for orderly drain — blocks until in-flight work completes
  - Synchronizer destructor calls `scheduler_->shutdown()` to drain in-flight lambdas before member destruction
  - `is_destroyed_` atomic flag guards all scheduled lambdas against post-destruction execution
- **In-Flight Tracking**: Prevents duplicate upload of entries awaiting ACK
  - `in_flight_ids_` set with mutex tracks sent-but-unacknowledged entries
  - `query_pending_entries()` filters out in-flight entries before upload
  - ACK handler removes acknowledged entries from in-flight set
- **Upload Coalescing**: Observer-triggered uploads batched through scheduler
  - `upload_requested_` atomic flag coalesces rapid AuditLog INSERTs into a single upload cycle
  - Tail-call re-scheduling: if new entries arrive during upload, re-queues without starving other work
- **IPC Stale Socket Recovery**: Probe logic detects and cleans up sockets from crashed processes
  - `ECONNREFUSED` on probe → unlink stale socket file, retry bind as server
  - Zombie detection: connected probe polls for `POLLHUP` / `POLLIN` with `recv(MSG_PEEK)` to distinguish dead peers from live servers sending data
- **Deferred Sync Setup**: `lattice_db(config, defer_sync=true)` delays sync/IPC initialization
  - `swift_lattice` uses deferred mode so all Swift model tables are created before sync starts
- **Sync Filter Versioning**: Prevents stale filter reconciliation from rapid toggles
  - `filter_version_` atomic counter — scheduled reconcile checks version before acting
- Synchronizer destroy-during-scheduled-work race condition test (`test_synchronizer_destroy_race`)
- Lifecycle logging: `lattice_db`, `std_thread_scheduler`, and `synchronizer` log CREATED/DESTROYED with alive counts

### Changed
- **Synchronizer constructor**: Takes `std::unique_ptr<lattice_db>` (owned) instead of `lattice_db&` (borrowed)
  - Legacy single-sync path removed — all synchronizers use per-synchronizer `sync_id` state
  - `setup_observer()` and `setup_transport_handlers()` extracted as shared helpers
- **Teardown ordering**: `close()` and `~lattice_db()` follow strict phase ordering:
  1. Mark `guard_->alive = false` (prevents new notifications)
  2. Spin on `guard_->notify_refcount` (waits for in-flight notifications)
  3. Disconnect ALL synchronizers before destroying any (prevents cross-sync use-after-free in flush_changes)
  4. Unregister from instance registry
- **IPC synchronizer dedup**: `try_register_sync_key()` now covers IPC channels (not just WSS), preventing duplicate synchronizers across instances sharing the same database
- **Sync filter reconciliation**: Inserts synthetic AuditLog entries instead of sending directly, leveraging the normal upload pipeline (in-flight tracking, chunking, ACK confirmation)
- `apply_remote_changes()` and `apply_remote_changes_for()` return `std::vector<std::string>` of successfully applied global IDs (previously void)
- `build_insert_entry_from_current_row()` returns `std::optional` instead of throwing when the row is deleted
- `mark_audit_entries_synced_for()` processes in chunks of 50 to avoid holding write lock
- `on_transport_message()` dispatches apply and ACK to scheduler thread (prevents SQLite contention with IPC/NIO read thread)
- `on_websocket_open()` dispatches initial reconcile + upload to scheduler (avoids blocking IPC accept thread)
- `schedule_reconnect()` uses interruptible 50ms sleep loop (checks `is_destroyed_`) instead of a single blocking sleep
- WAL checkpoint on close changed from `TRUNCATE` to `PASSIVE` (non-blocking)
- `ANALYZE` on init uses raw `sqlite3_exec` to avoid retry-timeout on busy databases
- `_lattice_sync_state` excluded from update hook (internal table)
- `update_sync_filter()` / `clear_sync_filter()` propagate to IPC synchronizers (not just WSS)
- `LatticeRefCacheKey` includes `schema_version` — differentiates pre/post migration instances
- Cache no longer skips entries for `target_schema_version > 1` (migration is idempotent)
- `query_audit_log_for_sync()` accepts optional `sync_filter` parameter for pre-filtering at query time

### Fixed
- **IPC probe misidentifying live server as dead**: `POLLIN` set by real sync data during 50ms probe window caused the target to incorrectly become a second server. Now uses `recv(MSG_PEEK)` to distinguish EOF from real data.
- **IPC SIGPIPE crash**: `suppress_sigpipe()` applied to all IPC sockets (server, accepted client, connected client). Without `SO_NOSIGPIPE` (macOS), writing to a closed peer kills the process.
- **IPC send interleaving**: `send()` uses `send_mutex_` to prevent interleaved length-prefix frames from concurrent callers. `fd_` changed to `std::atomic<int>` for safe concurrent read/close.
- **Scheduler thread death on exception**: Any exception from a work item (e.g., `SQLITE_BUSY` after retry timeout) killed the scheduler thread silently, dropping all future work (ACKs, uploads, applies). Tests hung waiting for conditions that required the dead scheduler.
- **Infinite resend loop**: `query_audit_log_for_sync()` WHERE clause now includes `AND a.isSynchronized = 0` to prevent eagerly-cleaned entries (deleted `_lattice_sync_state` rows) from being re-queried as pending
- **Enum deserialization crash**: `getField` returns `defaultValue` instead of `fatalError` for unknown raw values (graceful handling of schema evolution)
- Hex-encoded BLOB fields from `build_insert_entry_from_current_row()` stored as `string_kind` (matching AuditLog trigger format) instead of `data_kind`
- `any_property::to_column_value()` handles hex-encoded BLOB strings stored in `data_kind` variant
- `on_transport_message()` guards against use-after-free from late NIO/IPC callbacks via `is_destroyed_` check

## [0.6.0] - 2026-02-28

### Added
- **IPC Transport**: Cross-process sync via Unix domain sockets
  - `ipc_server` — binds and listens on a channel socket
  - `ipc_socket_client` — implements `sync_transport` interface
  - Length-prefix framing over `SOCK_STREAM`
  - Channel-based naming: `resolve_ipc_socket_path()` maps channel names to platform paths
  - macOS: `~/Library/Caches/Lattice/ipc/<channel>.sock`
  - Linux: `$XDG_RUNTIME_DIR/lattice/<channel>.sock` (fallback: `/tmp/lattice-<uid>/`)
- **Per-Synchronizer Sync State**: `_lattice_sync_state` table
  - Independent sync tracking per transport via `sync_id`
  - `query_audit_log_for_sync()` — returns pending entries for a specific synchronizer
  - Backwards compatible: single-synchronizer mode still uses `isSynchronized` column
- **Cloud Relay Mode**: `sync_apply_mode::relay`
  - IPC-received entries written with `isFromRemote=1, isSynchronized=0`
  - Receiving synchronizer's own `sync_id` marked as synced (loop prevention)
  - Other synchronizers (WSS, other IPC) see entries as pending
- **Filtered Sync**: Per-table upload filtering
  - `sync_filter_entry` with table name + SQL predicate
  - `reconcile_sync_filter()` — generates initial sync set from filter
  - Applied at upload time; downloads always accepted
- `collect_all_sync_ids()` — gathers WSS + IPC sync IDs for multi-transport
- IPC integration tests (C++ test suite)

### Changed
- `websocket_client` interface renamed to `sync_transport`
- `synchronizer` now accepts `sync_transport*` instead of `websocket_client*`
- `upload_pending_changes()` uses `_lattice_sync_state` JOIN when `sync_id` is set

### Fixed
- Linux `resolve_ipc_socket_path` test assertion for Docker environments without `XDG_RUNTIME_DIR`

## [0.5.1] - 2026-02-27

### Added
- Preserved global ID support for object insertion

### Fixed
- Cache eviction crash
- Migration guard
- Attached DB vector queries

## [0.5.0] - 2026-02-26

### Added
- `@Indexed` attribute support for non-unique column indexes
