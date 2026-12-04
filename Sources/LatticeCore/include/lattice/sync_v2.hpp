#pragma once

#ifdef __cplusplus

#include "db.hpp"
#include "hlc.hpp"
#include "network.hpp"
#include "types.hpp"
#include "wire_v2.hpp"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace lattice {

class lattice_db;
class synchronizer_v2;
struct sync_v2_capture_bridge;

// ============================================================================
// Sync v2 Schema & Intern Mapping
// ============================================================================

struct sync_v2_column_schema {
    std::string name;
    column_type type = column_type::text;
    bool nullable = true;
    bool is_vector = false;
    bool is_geo_bounds = false;
    bool is_timestamp = false;
    bool is_uuid = false;
};

struct sync_v2_table_schema {
    std::string name;
    wire_v2::table_kind kind = wire_v2::table_kind::model;
    std::vector<sync_v2_column_schema> columns;
    // Optional metadata for link tables
    std::string lhs_table;
    std::string rhs_table;
    bool is_virtual = false;
};

/// Maps table/column names <-> deterministic local IDs and session server IDs.
class schema_intern_map {
public:
    /// Reserved protocol col_id for the system `scopeKey` column (`0 <-> 0`).
    static constexpr uint64_t kScopeKeyColId = 0;

    schema_intern_map() = default;
    explicit schema_intern_map(std::vector<sync_v2_table_schema> tables);

    void register_table(sync_v2_table_schema table);
    void rebuild_local_ids();

    /// Install server-assigned intern IDs received in HELLO_ACK.
    void apply_server_map(const std::vector<wire_v2::intern_table_entry>& server_tables);
    void clear_server_map();
    bool has_server_map() const noexcept { return has_server_map_; }

    /// Build wire intern table descriptors from local IDs (useful for server/tests).
    std::vector<wire_v2::intern_table_entry> to_intern_entries() const;

    // Local ID lookups (1-based; 0 = not found)
    uint64_t local_table_id(const std::string& table_name) const;
    uint64_t local_col_id(const std::string& table_name, const std::string& col_name) const;
    const sync_v2_table_schema* table_by_name(const std::string& table_name) const;
    const sync_v2_table_schema* table_by_local_id(uint64_t local_id) const;
    std::optional<std::string> col_name_by_local_id(uint64_t local_table_id, uint64_t local_col_id) const;

    // Server ID lookups (falls back to local IDs if no server map installed)
    const sync_v2_table_schema* table_by_server_id(uint64_t server_id) const;
    std::optional<std::string> col_name_by_server_id(uint64_t server_table_id, uint64_t server_col_id) const;
    uint64_t server_table_id_for_local(uint64_t local_tid) const;
    uint64_t server_col_id_for_local(uint64_t local_tid, uint64_t local_cid) const;
    uint64_t local_table_id_for_server(uint64_t server_tid) const;
    uint64_t local_col_id_for_server(uint64_t server_tid, uint64_t server_cid) const;

    /// Translate instruction table_id/col_id between local IDs and server session IDs.
    std::vector<wire_v2::instruction> remap_to_server(const std::vector<wire_v2::instruction>& instrs) const;
    std::vector<wire_v2::instruction> remap_to_local(const std::vector<wire_v2::instruction>& instrs) const;

    const std::vector<sync_v2_table_schema>& tables() const noexcept { return tables_; }

private:
    std::vector<sync_v2_table_schema> tables_;
    // Local 1-based maps
    std::unordered_map<std::string, uint64_t> name_to_local_tid_;
    std::unordered_map<uint64_t, size_t> local_tid_to_index_;
    std::unordered_map<uint64_t, std::unordered_map<std::string, uint64_t>> local_col_name_to_id_;
    std::unordered_map<uint64_t, std::unordered_map<uint64_t, std::string>> local_col_id_to_name_;

    // Server session maps (populated on HELLO_ACK)
    bool has_server_map_ = false;
    std::unordered_map<uint64_t, uint64_t> local_to_server_tid_;
    std::unordered_map<uint64_t, uint64_t> server_to_local_tid_;
    std::unordered_map<uint64_t, std::unordered_map<uint64_t, uint64_t>> local_to_server_cid_;
    std::unordered_map<uint64_t, std::unordered_map<uint64_t, uint64_t>> server_to_local_cid_;
};

// ============================================================================
// Sync v2 SQLite Metadata Tables (Epoch 10 Contract)
// ============================================================================

/// Scope subscription state persisted in `_lattice_scopes.state`.
enum class scope_state : int32_t {
    unsubscribed = 0,
    subscribing = 1,
    active = 2,
    bootstrapping = 3,
    denied = 4,
};

struct scope_record {
    std::string scope_key;
    uint64_t watermark_seq = 0;
    scope_state state = scope_state::unsubscribed;
    double last_accessed_at = 0.0;
    bool pinned = false;
};

/// Idempotently creates `_lattice_scopes`, `_lattice_hlc_meta` (WITHOUT ROWID),
/// and `_lattice_sync_outbox_v2`.
void ensure_sync_v2_tables(database& db);

/// Read/write `_lattice_scopes` records.
std::optional<scope_record> read_scope_record(database& db, const std::string& scope_key);
std::vector<scope_record> list_scope_records(database& db);
void upsert_scope_record(database& db, const scope_record& rec);

// ============================================================================
// Per-Row HLC Metadata (`_lattice_hlc_meta`)
// ============================================================================

struct row_hlc_meta {
    hlc_stamp created{};
    hlc_stamp deleted{};
    std::unordered_map<std::string, hlc_stamp> col_hlcs;

    bool is_deleted() const noexcept {
        return !deleted.is_zero() && created <= deleted;
    }

    hlc_stamp column_stamp(const std::string& col) const {
        auto it = col_hlcs.find(col);
        return it == col_hlcs.end() ? hlc_stamp{} : it->second;
    }

    std::vector<uint8_t> encode_col_hlcs_blob() const;
    static row_hlc_meta decode_col_hlcs_blob(hlc_t deleted_hlc, const std::vector<uint8_t>& blob);
};

row_hlc_meta load_row_hlc_meta(database& db, const std::string& table_name, const uuid_t& global_id);
void save_row_hlc_meta(database& db, const std::string& table_name, const uuid_t& global_id, const row_hlc_meta& meta);
void delete_row_hlc_meta(database& db, const std::string& table_name, const uuid_t& global_id);

// ============================================================================
// Outbox v2 Coalescer (`_lattice_sync_outbox_v2`)
// ============================================================================

struct outbox_v2_entry {
    int64_t tx_id = 0;
    std::string scope_key;
    hlc_t hlc = 0;
    std::vector<wire_v2::instruction> instructions;
    bool in_flight = false;
};

class outbox_v2 {
public:
    /// Enqueue instructions for `scope_key` (in local schema IDs).
    /// Coalesces repeated `UpdateColumns` to the same `(table_id, global_id)` into
    /// the latest pending (`in_flight == 0`) row for `scope_key` (never coalescing
    /// across `in_flight == 1` rows or `AssertCondition` transactions).
    static int64_t enqueue(database& db,
                           const std::string& scope_key,
                           hlc_t hlc,
                           const std::vector<wire_v2::instruction>& instructions);

    /// Claim up to `max_entries` oldest `in_flight == 0` rows, marking them `in_flight = 1`.
    static std::vector<outbox_v2_entry> claim_pending(database& db, size_t max_entries = 16);

    /// Return `in_flight` rows to `0` (all rows if `tx_id` is nullopt, else one tx).
    static void release_in_flight(database& db, std::optional<int64_t> tx_id = std::nullopt);

    /// Immediately truncate ACKed rows: `DELETE FROM _lattice_sync_outbox_v2 WHERE scope_key = ? AND tx_id <= ?`.
    /// Leaves 0 rows at rest once all transactions are acknowledged.
    static int64_t ack_through(database& db, const std::string& scope_key, int64_t acked_tx_id);

    /// Drop one permanently rejected transaction (CAS_CONFLICT / POLICY / SCHEMA).
    static int64_t drop_tx(database& db, const std::string& scope_key, int64_t tx_id);

    /// Inspect current outbox rows (for tests / bootstrap overlay).
    static std::vector<outbox_v2_entry> read_all(database& db, const std::string& scope_key = "");
    static int64_t count(database& db, const std::string& scope_key = "");
};

// ============================================================================
// Per-Column HLC Merge Applier (`sync_v2_applier`)
// ============================================================================

class sync_v2_applier {
public:
    /// Apply a single instruction with per-column HLC LWW merge semantics:
    /// - Delete-Wins over partial UpdateColumns; only full InsertObject with
    ///   (insert_hlc, actor_hash) > (deleted_hlc, deleted_actor) resurrects.
    /// - SetLink performs to-one LWW per (link_table, lhs).
    /// - LinkListInsert / Move / Erase maintain fractional `ord` + tombstone safety.
    /// - ScopeEnter / ScopeExit support non-destructive scope moves.
    /// Returns true if state changed.
    static bool apply_instruction(database& db,
                                  const schema_intern_map& schema,
                                  const std::string& scope_key,
                                  const wire_v2::instruction& instr,
                                  bool ids_are_server_ids = false);

    /// Apply a list of instructions inside the caller's transaction (or opens one
    /// if not already in a transaction). Returns number of instructions that mutated state.
    static size_t apply_batch(database& db,
                              const schema_intern_map& schema,
                              const std::string& scope_key,
                              const std::vector<wire_v2::instruction>& instructions,
                              bool ids_are_server_ids = false);

    /// Evaluate an `AssertCondition` CAS precondition against current DB state.
    static bool evaluate_assert_condition(database& db,
                                          const schema_intern_map& schema,
                                          const wire_v2::instr_assert_condition& cond,
                                          bool ids_are_server_ids = false);

    /// Outbox-suppressed local eviction of `scope_key` across all registered model,
    /// link, union, and geo tables, plus associated `_lattice_hlc_meta` rows,
    /// resetting `_lattice_scopes.watermark_seq = 0`. Never emits deletes upstream.
    static void evict_scope_local(database& db,
                                  const schema_intern_map& schema,
                                  const std::string& scope_key);
};

// ============================================================================
// Synchronizer v2 State Machine
// ============================================================================

enum class sync_v2_state {
    disconnected = 0,
    connecting = 1,
    awaiting_hello_ack = 2,
    ready = 3,
    closing = 4,
    closed = 5,
};

struct sync_v2_config {
    std::string websocket_url;
    wire_v2::auth_mode auth_mode = wire_v2::auth_mode::bearer;
    std::string auth_token;
    std::string client_id = "lattice-client";
    uint32_t actor_hash = 0;  // 0 = derived via hlc_actor_hash(client_id)
    std::vector<uint8_t> schema_digest;
    std::string pinned_server_certificate_sha256;
    std::vector<std::string> initial_scopes;
    size_t max_frame_bytes = wire_v2::kMaxUncompressedFrameBytes;
    bool enable_zstd = false;
    bool enable_intern = true;
    bool auto_reconnect = true;
    wire_v2::compression_codec compression;
    hlc_clock::wall_clock_fn wall_clock;  // optional deterministic test clock
};

class synchronizer_v2 {
public:
    using on_state_change_fn = std::function<void(sync_v2_state)>;
    using on_scope_state_fn = std::function<void(const std::string& scope_key,
                                                 wire_v2::sub_status status,
                                                 uint64_t watermark_seq,
                                                 const std::string& error_message)>;
    using on_bootstrap_complete_fn = std::function<void(const std::string& scope_key,
                                                        uint64_t watermark_seq,
                                                        size_t applied_count)>;
    using on_stream_tx_fn = std::function<void(const std::string& scope_key,
                                               uint64_t scope_seq,
                                               size_t applied_count)>;
    using on_ack_fn = std::function<void(const wire_v2::msg_ack&)>;
    using on_nack_fn = std::function<void(const wire_v2::msg_nack&)>;
    using on_scope_revoked_fn = std::function<void(const wire_v2::msg_scope_revoked&)>;
    using on_ephemeral_delta_fn = std::function<void(const wire_v2::msg_ephemeral_delta&)>;
    using on_pong_fn = std::function<void(const wire_v2::msg_pong&)>;
    using on_error_fn = std::function<void(const std::string&)>;

    synchronizer_v2(database& db,
                    schema_intern_map schema,
                    sync_v2_config config,
                    std::unique_ptr<sync_transport> transport);
    synchronizer_v2(lattice_db& owner,
                    schema_intern_map schema,
                    sync_v2_config config,
                    std::unique_ptr<sync_transport> transport);
    ~synchronizer_v2();

    synchronizer_v2(const synchronizer_v2&) = delete;
    synchronizer_v2& operator=(const synchronizer_v2&) = delete;

    // Lifecycle
    void connect();
    void disconnect();
    sync_v2_state state() const noexcept { return state_.load(std::memory_order_acquire); }
    bool is_ready() const noexcept { return state() == sync_v2_state::ready; }

    // Dynamic scope management
    void subscribe(const std::vector<std::string>& scope_keys);
    void unsubscribe(const std::vector<std::string>& scope_keys);
    void evict_scope(const std::string& scope_key);
    void cancel_scope_for_eviction(const std::string& scope_key);
    std::optional<scope_record> get_scope_record(const std::string& scope_key);

    // Local write-path enqueue (coalesced into `_lattice_sync_outbox_v2`) & flush
    int64_t enqueue_local_tx(const std::string& scope_key,
                             const std::vector<wire_v2::instruction>& instructions,
                             bool apply_locally = false);
    size_t upload_pending();

    // Ephemeral unlogged sideband (20 Hz LLM streaming; zero SQLite writes)
    bool send_ephemeral_delta(const std::string& scope_key,
                              const uuid_t& stream_id,
                              uint64_t seq,
                              const std::vector<uint8_t>& payload);

    // Control frames
    bool send_ping();
    bool refresh_auth(wire_v2::auth_mode mode, const std::string& auth_token);

    // Accessors
    hlc_clock& clock() noexcept { return *clock_; }
    const hlc_clock& clock() const noexcept { return *clock_; }
    const schema_intern_map& schema() const noexcept { return schema_; }

    // Event handlers
    void set_on_state_change(on_state_change_fn fn);
    void set_on_scope_state(on_scope_state_fn fn);
    void set_on_bootstrap_complete(on_bootstrap_complete_fn fn);
    void set_on_stream_tx(on_stream_tx_fn fn);
    void set_on_ack(on_ack_fn fn);
    void set_on_nack(on_nack_fn fn);
    void set_on_scope_revoked(on_scope_revoked_fn fn);
    void set_on_ephemeral_delta(on_ephemeral_delta_fn fn);
    void set_on_pong(on_pong_fn fn);
    void set_on_error(on_error_fn fn);

private:
    struct bootstrap_buffer {
        std::string scope_key;
        uint64_t watermark_seq = 0;
        hlc_t snapshot_hlc = 0;
        uint64_t expected_chunk_index = 0;
        std::vector<wire_v2::instruction> instructions;
        std::vector<wire_v2::msg_stream_tx> buffered_stream_txs;
    };

    void set_state(sync_v2_state next);
    uint8_t next_req_id();
    void send_wire_frame(const wire_v2::frame& f);
    void send_hello();
    void send_subscribe_for_scopes(const std::vector<std::string>& scope_keys);

    // Transport callbacks
    void on_transport_open();
    void on_transport_message(const transport_message& msg);
    void on_transport_error(const std::string& err);
    void on_transport_close(int code, const std::string& reason);

    // Server frame handlers
    void handle_hello_ack(const wire_v2::msg_hello_ack& msg);
    void handle_sub_ack(const wire_v2::msg_sub_ack& msg);
    void handle_bootstrap_begin(const wire_v2::msg_bootstrap_begin& msg);
    void handle_bootstrap_chunk(const wire_v2::msg_bootstrap_chunk& msg);
    void handle_bootstrap_end(const wire_v2::msg_bootstrap_end& msg);
    void handle_stream_tx(const wire_v2::msg_stream_tx& msg);
    void handle_ack(const wire_v2::msg_ack& msg);
    void handle_nack(const wire_v2::msg_nack& msg);
    void handle_scope_revoked(const wire_v2::msg_scope_revoked& msg);
    void handle_ephemeral_delta(const wire_v2::msg_ephemeral_delta& msg);
    void handle_pong(const wire_v2::msg_pong& msg);

    database& db_;
    lattice_db* owner_db_ = nullptr;
    schema_intern_map schema_;
    sync_v2_config config_;
    std::shared_ptr<hlc_clock> clock_;
    std::shared_ptr<sync_v2_capture_bridge> capture_bridge_;

    std::atomic<sync_v2_state> state_{sync_v2_state::disconnected};
    std::atomic<uint8_t> req_id_seq_{0};
    // Deferred `_lattice_sync_outbox_v2.in_flight` reset, consumed by the next
    // claim inside its exclusive transaction (set on open/close/disconnect).
    std::atomic<bool> release_in_flight_pending_{true};
    size_t negotiated_max_frame_bytes_ = wire_v2::kMaxUncompressedFrameBytes;
    bool negotiated_zstd_ = false;
    bool negotiated_intern_ = true;

    mutable std::recursive_mutex mutex_;
    std::unordered_set<std::string> desired_scopes_;
    std::unordered_map<std::string, bootstrap_buffer> active_bootstraps_;

    // Handlers
    mutable std::mutex callback_mutex_;
    on_state_change_fn on_state_change_;
    on_scope_state_fn on_scope_state_;
    on_bootstrap_complete_fn on_bootstrap_complete_;
    on_stream_tx_fn on_stream_tx_;
    on_ack_fn on_ack_;
    on_nack_fn on_nack_;
    on_scope_revoked_fn on_scope_revoked_;
    on_ephemeral_delta_fn on_ephemeral_delta_;
    on_pong_fn on_pong_;
    on_error_fn on_error_;

    // Declared LAST (and reset inside ~synchronizer_v2) so transport destruction
    // drains external receive callbacks before mutex_/callback_mutex_/clock_ tear down.
    std::unique_ptr<sync_transport> transport_;
};

}  // namespace lattice

#endif  // __cplusplus
