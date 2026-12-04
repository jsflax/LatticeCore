#pragma once

#ifdef __cplusplus

#include "types.hpp"
#include <sqlite3.h>
#include <stdexcept>
#include <unordered_map>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <chrono>
#include <mutex>
#include <thread>

namespace lattice {
class lattice_db;
namespace detail {
bool sync_delivery_transaction(lattice_db&, const std::function<bool()>&);
struct checkpoint_access;
}

struct audit_log_entry;

/// Default statement-level busy timeout. Headless/server processes tolerate long
/// waits; interactive apps should pass a smaller value (e.g. 5000) via
/// configuration::busy_timeout_ms so a stuck writer can't hang the UI thread.
inline constexpr int kDefaultBusyTimeoutMs = 30000;

class db_error : public std::runtime_error {
public:
    explicit db_error(const std::string& msg) : std::runtime_error(msg) {}
};

class database {
    // Selected audit capture spans bounded reads on one snapshot and must not
    // deliver previously sealed observers until its outer statement unlocks.
    friend std::vector<audit_log_entry> query_audit_log_selected(database&,
        const std::vector<std::pair<int64_t, std::string>>&, size_t);
    friend class lattice_db;
    friend class synchronizer_base;
    friend struct detached_read_access;
    friend struct detail::checkpoint_access;
    friend bool detail::sync_delivery_transaction(lattice_db&, const std::function<bool()>&);
    // Test-only friend seam: install on the query's calling thread and clear
    // before that thread exits. No public setter, bridge API or instance field.
    friend struct database_query_test_access;
    static inline thread_local std::function<void(sqlite3_stmt*)> test_hook_query_row_;
    // A complete statement owns SQLite until finalize and commit sealing.
    // Delivery is a separate C++ tail, after every enclosing scope unlocks.
    struct statement_scope {
        database& owner;
        sqlite3_mutex* mutex;
        statement_scope* previous;
        static inline thread_local statement_scope* current = nullptr;
        sqlite3_stmt* statement = nullptr;
        explicit statement_scope(database& db) noexcept;
        ~statement_scope() noexcept;
        statement_scope(const statement_scope&) = delete;
        statement_scope& operator=(const statement_scope&) = delete;
        static bool active_for(sqlite3* connection) noexcept;
    };
    // Only database can create the key. The keyed overload is accessible to
    // make_shared so a keeper retains its single allocation.
    class initialization_key {
        friend class database;
        const bool keeper_cache_;
        explicit initialization_key(bool keeper_cache) : keeper_cache_(keeper_cache) {}
    public:
        initialization_key(const initialization_key&) = default;
    };
    static std::shared_ptr<database> make_read_keeper(const std::string& path,
                                                    int busy_timeout_ms);
    // Tests exercise the bootstrap helper with an actual SQLite trace receipt;
    // no public hook or per-connection test state is installed.
    friend struct database_wal_test_access;
    void enable_wal_mode();
    // The update hook may query globalId through database::query(). That
    // nested query must not drain a prior row's dirty state while the outer
    // SQLite statement still owns its connection mutex. Track the actual
    // callback frame, including callers that step SQLite directly.
    struct update_hook_scope {
        sqlite3* connection;
        update_hook_scope* previous;
        static inline thread_local update_hook_scope* current = nullptr;
        explicit update_hook_scope(database& db) noexcept
            : connection(db.db_), previous(current) { current = this; }
        ~update_hook_scope() noexcept { current = previous; }
        update_hook_scope(const update_hook_scope&) = delete;
        update_hook_scope& operator=(const update_hook_scope&) = delete;
        static bool active_for(sqlite3* connection) noexcept {
            for (auto* frame = current; frame; frame = frame->previous) {
                if (frame->connection == connection) return true;
            }
            return false;
        }
    };

    // Private multi-statement maintenance ownership. FULLMUTEX alone only
    // serializes individual SQLite calls; another thread must not join this
    // owner's transaction between its safety reads and writes. The caller
    // takes any store gate first and drains notifications after both scopes.
    struct maintenance_scope {
        database& owner;
        sqlite3_mutex* mutex;
        maintenance_scope* previous = nullptr;
        static inline thread_local maintenance_scope* current = nullptr;
        static bool idle(database& db) noexcept;
        static void probe_before_store_gate(database& db);
        explicit maintenance_scope(database& db);
        ~maintenance_scope() noexcept;
        maintenance_scope(const maintenance_scope&) = delete;
        maintenance_scope& operator=(const maintenance_scope&) = delete;
        static bool active_for(sqlite3* connection) noexcept {
            for (auto* frame = current; frame; frame = frame->previous) {
                if (frame->owner.db_ == connection) return true;
            }
            return false;
        }
    };

public:
    /// Internal ownership for a cancellable sequence of SQL busy waits.
    /// Take any store write gate BEFORE this scope. Admission never waits for
    /// another SQLite owner and rejects an existing transaction or statement.
    /// Only the creating thread may use/destroy the non-nestable scope; another
    /// thread may set `cancelled`, which must outlive it. No sqlite3_interrupt
    /// is sent to the connection, and ordinary callers retain SQLite's handler.
    /// This cancels lock waits, not arbitrary long-running SQL. The caller still
    /// owns its transaction's commit/rollback and post-commit notification drain.
    class cancellable_operation {
        friend class database;
        database& owner_;
        sqlite3_mutex* mutex_;
        const std::atomic<bool>& cancelled_;
        int wait_budget_ms_ = 0;
        std::chrono::steady_clock::time_point wait_deadline_{};
        static inline thread_local cancellable_operation* current_ = nullptr;
        static int busy(void* context, int previous_calls) noexcept;
        void set_wait_budget(int timeout_ms) noexcept;
    public:
        cancellable_operation(database& owner, const std::atomic<bool>& cancelled);
        ~cancellable_operation() noexcept;
        cancellable_operation(const cancellable_operation&) = delete;
        cancellable_operation& operator=(const cancellable_operation&) = delete;
        cancellable_operation(cancellable_operation&&) = delete;
        cancellable_operation& operator=(cancellable_operation&&) = delete;
    };

    /// Bind cancellation to an exclusively owned internal connection before
    /// workers start. Binding is one-time, requires an idle serialized
    /// connection, and retains the token through connection destruction.
    /// Application-shared writers must use cancellable_operation instead.
    /// Cancellation ends busy waits; it does not disable rollback or interrupt
    /// another connection that happens to use the same database file.
    void bind_cancellation_token(std::shared_ptr<const std::atomic<bool>> cancelled);

    /// Open mode for database connections
    enum class open_mode {
        read_write,  ///< Full read/write access (default)
        read_only,   ///< Read-only; joins a concurrent writer's WAL (sees committed WAL rows)
        read_write_existing ///< No CREATE, journal-mode changes, automatic optimize or checkpoint.
    };

    /// File creation is independent of writable setup and maintenance. False
    /// omits SQLITE_OPEN_CREATE; it does not select strict existing-file mode.
    explicit database(const std::string& path, open_mode mode = open_mode::read_write,
                      int busy_timeout_ms = kDefaultBusyTimeoutMs,
                      std::shared_ptr<const std::atomic<bool>> cancellation = {},
                      bool create_if_missing = true);
    // Private construction capability; callers cannot manufacture the key.
    database(const std::string& path, open_mode mode, int busy_timeout_ms,
             initialization_key key,
             std::shared_ptr<const std::atomic<bool>> cancellation = {},
             bool create_if_missing = true);
    ~database();

    /// Logically close the connection: subsequent ops short-circuit to empty/no-op.
    /// The underlying sqlite3* is NOT freed here — it is released in ~database (which
    /// is single-threaded), so a reader on another thread can never deref a freed
    /// handle. Use instead of destroying the wrapper while readers may still hold it.
    void close();

    // Non-copyable
    database(const database&) = delete;
    database& operator=(const database&) = delete;

    // Moveable
    database(database&& other) noexcept;
    database& operator=(database&& other) noexcept;

    // Schema management
    void create_table(const table_schema& schema);
    void ensure_table(const table_schema& schema);
    bool table_exists(const std::string& name) const;

    // Get existing column names and types from a table (for migration)
    // Returns map of column_name -> SQL_TYPE (uppercase)
    std::unordered_map<std::string, std::string> get_table_info(const std::string& table) const;

    // CRUD operations
    // conflict_columns: if non-empty, generates ON CONFLICT (...) DO UPDATE SET for upsert
    primary_key_t insert(const std::string& table,
                         const std::vector<std::pair<std::string, column_value_t>>& values,
                         const std::vector<std::string>& conflict_columns = {});

    void update(const std::string& table,
                primary_key_t id,
                const std::vector<std::pair<std::string, column_value_t>>& values);

    void remove(const std::string& table, primary_key_t id);

    // Query - returns rows as vector of column maps
    using row_t = std::unordered_map<std::string, column_value_t>;
    std::vector<row_t> query(const std::string& sql,
                             const std::vector<column_value_t>& params = {});

    // Transaction support
    void begin_transaction(bool exclusive = false);
    /// Try to begin an IMMEDIATE transaction with a short timeout.
    /// Returns true if the transaction was started, false if the DB is busy.
    /// Use for optional write paths (e.g. vec0 reconciliation) where blocking is worse than skipping.
    bool try_begin_immediate(int timeout_ms = 100);
    void commit();
    void rollback();
    bool is_in_transaction() const;

    /// Shared-connection writer isolation (Sync v2 inbound apply / outbox claim).
    /// Waits until no transaction is open on this connection, then BEGINs an
    /// IMMEDIATE transaction while excluding every OTHER thread's write
    /// statements (execute/insert/update/remove/begin) on this connection until
    /// end_exclusive_writer_transaction(). Reads are not blocked. Not nestable.
    /// Zero cost for all other callers (one atomic load per write statement).
    void begin_exclusive_writer_transaction(int max_wait_ms = 0);
    void end_exclusive_writer_transaction(bool commit);
    bool exclusive_writer_is_current_thread() const noexcept {
        return exclusive_owner_.load(std::memory_order_acquire) == std::this_thread::get_id();
    }
    bool foreign_exclusive_writer_active() const noexcept {
        const auto owner = exclusive_owner_.load(std::memory_order_acquire);
        return owner != std::thread::id{} && owner != std::this_thread::get_id();
    }
    /// Block while another thread owns the exclusive writer transaction.
    void wait_for_foreign_exclusive_writer() const;

    // Execute SQL with optional params (for INSERT/UPDATE/DELETE without return)
    void execute(const std::string& sql,
                 const std::vector<column_value_t>& params = {});

    /// Rows changed by the most recent INSERT/UPDATE/DELETE on this
    /// connection (sqlite3_changes64). With value-guarded writes (a DO
    /// UPDATE arm or UPDATE gated on actual value inequality) 0 means the
    /// statement was a genuine no-op — the sync apply path uses this to
    /// suppress relay minting for value-identical redundant deliveries.
    int64_t changes() const;

    /// Advance this connection's WAL read snapshot to see the latest committed data.
    /// Needed when another connection wrote and this connection's mmap'd WAL index is stale.
    void refresh_wal_snapshot();

    /// Interrupt any in-flight statement on this connection
    /// (sqlite3_interrupt). Safe to call from another thread. Used by the
    /// read-generation force-retire protocol: SQLite refuses COMMIT while
    /// statements are in progress, so a wedged in-flight read must be kicked
    /// before the keeper transaction can close (results spec §3.4).
    void interrupt();

    /// Result of a wal_checkpoint() call. rc is the SQLite result code;
    /// busy is 1 if any writable schema could not complete its checkpoint.
    /// Frame counts sum the writable schemas with a WAL (-1 if unavailable).
    struct checkpoint_result {
        int rc = 0;
        int busy = 1;
        int64_t log_frames = -1;
        int64_t checkpointed = -1;
    };

    /// Checkpoint main and writable attachment aliases by name, leaving
    /// read-only aliases untouched, on this (read-write) connection.
    /// PASSIVE (truncate=false) backfills as far as the oldest live reader
    /// allows and never blocks anyone. TRUNCATE (truncate=true) additionally
    /// resets the -wal file to zero length, but must wait out readers — the
    /// busy_budget_ms bounds that wait so a held snapshot makes it FAIL FAST
    /// instead of stalling writers. No-op (busy=1) on read-only connections,
    /// closed connections, and Emscripten (DELETE journal mode).
    checkpoint_result wal_checkpoint(bool truncate, int busy_budget_ms = 250);

    /// Process-global count of SQL statements issued through the public
    /// funnels (query/execute/insert/update/remove) across ALL connections.
    /// Test/bench primitive: recall-style code paths span multiple
    /// connections (read/write/xproc, attached lattices), so a per-connection
    /// counter undercounts — tests assert on deltas of this global.
    static uint64_t total_statement_count();

    /// Thread-local twin of total_statement_count(): counts only statements
    /// issued from the calling thread. Exact budgets for single-threaded
    /// read paths, immune to parallel test suites in the same process.
    static uint64_t thread_statement_count();

    /// Mark this connection dirty: buffered row changes await delivery once
    /// the enclosing transaction settles. Relaxed store — callable from inside
    /// sqlite3_update_hook (C frame: no locks, nothing that can throw).
    void mark_txn_dirty() { txn_dirty_.store(true, std::memory_order_relaxed); }

    /// Install post-commit notification and rollback callbacks. Notifications
    /// run outside SQLite frames and enclosing statement/maintenance scopes;
    /// committed work survives a later error or rollback before delivery.
    /// `rolled_back` runs in SQLite's C frame and must not throw or call SQL.
    /// This overload is suitable for notification-only consumers. Consumers
    /// buffering transaction rows use the seal overload below.
    void set_txn_hooks(std::function<void()> settled, std::function<void()> rolled_back);

    /// `sealed` transfers the completed transaction's buffered rows to a
    /// committed queue. It runs under the connection mutex after SQLite has
    /// settled the write, before another statement can modify that buffer.
    /// It MUST NOT throw, allocate, call SQL, or deliver observer callbacks.
    /// Rollback clears only the current transaction, never sealed rows.
    void set_txn_hooks(std::function<void()> settled, std::function<void()> rolled_back,
                       std::function<void()> sealed);

    /// Checked current-state probe of this exact open main file. No SQL, reopen or metadata writes.
    /// Throws for a moved/unlinked file, closed/memory database or unsupported VFS.
    void require_main_file_unmoved(const std::string& expected_path);

    /// Copy SQLite's actual main filename under the connection mutex. No SQL or path resolution.
    /// Throws for a closed or memory database. This is a name, not a currentness check.
    std::string main_file_path();

    // Raw access (use sparingly)
    sqlite3* handle() const { return db_; }

    // Bind a value to a prepared statement (public for lattice_db bulk insert)
    void bind_value(sqlite3_stmt* stmt, int index, const column_value_t& value);

    /// Whether close() has been called. Ops check this and short-circuit.
    bool is_closed() const { return closed_.load(std::memory_order_acquire); }

private:
    sqlite3* db_ = nullptr;
    std::string path_;
    open_mode mode_;
    // Set by close(); ops short-circuit when set. db_ stays valid until ~database,
    // so this is a logical-close flag, not a lifetime guard.
    std::atomic<bool> closed_{false};
    int busy_timeout_ms_ = kDefaultBusyTimeoutMs;
    struct bound_cancellation;
    // Heap-stable callback context also survives moving an idle database wrapper.
    std::unique_ptr<bound_cancellation> bound_cancellation_;
    void configure_busy_timeout(int timeout_ms) noexcept;
    bool operation_cancelled() const noexcept;
    // Current transaction and committed-but-undelivered work are distinct.
    // The connection mutex protects sealing; rollback never clears pending.
    std::atomic<bool> txn_dirty_{false};
    std::atomic<bool> committed_pending_{false};
    std::function<void()> on_txn_settled_;
    std::function<void()> on_txn_rolled_back_;
    std::function<void()> on_txn_sealed_;
    // Exclusive writer owner (Sync v2) — see begin_exclusive_writer_transaction.
    mutable std::mutex exclusive_mutex_;
    mutable std::condition_variable exclusive_cv_;
    std::atomic<std::thread::id> exclusive_owner_{};
    void release_exclusive_writer() noexcept;
    column_value_t extract_column(sqlite3_stmt* stmt, int index);
    void seal_if_settled_locked() noexcept;
    void drain_if_settled();
    void discard_if_rolled_back();
    primary_key_t execute_statement(const char* sql, const std::vector<column_value_t>& params,
                                    const char** tail, bool returning_rowid = false,
                                    const char* prepare_error = nullptr, const char* step_error = nullptr);

};

namespace detail {
// Internal checkpoint funnel shared by core, bridge and C entry points.
// Keeps the caller's busy policy; throws on query failure. Never checkpoints
// a read-only alias, even when its WAL is already completely backfilled.
database::checkpoint_result checkpoint_writable_schemas(database& db, bool truncate);
}

// RAII transaction guard
class transaction {
public:
    explicit transaction(database& db, bool exclusive = false);
    ~transaction();

    void commit();
    void rollback();

private:
    database& db_;
    bool completed_ = false;
};

} // namespace lattice

#endif // __cplusplus
