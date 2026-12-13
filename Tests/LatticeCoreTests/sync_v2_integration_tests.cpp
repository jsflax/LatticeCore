#include <gtest/gtest.h>

#include <LatticeCore.hpp>
#include <lattice.hpp>
#include <list.hpp>
#include <geo_bounds.hpp>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <future>
#include <vector>

namespace {

using l_uuid = lattice::uuid_t;

struct TempDir {
    std::filesystem::path dir;

    explicit TempDir(const std::string& prefix) {
        static std::atomic<int> counter{0};
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        dir = std::filesystem::temp_directory_path() /
              (prefix + "_" + std::to_string(stamp) + "_" + std::to_string(++counter));
        std::filesystem::create_directories(dir);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    std::string file(const std::string& name) const {
        return (dir / name).string();
    }

    // Alternate path string resolving to the SAME SQLite file on disk, so
    // `instance_registry` treats it as a distinct process while SQLite shares
    // the exact same WAL and database file.
    std::string sibling_file(const std::string& name) const {
        return dir.string() + "/./" + name;
    }
};

std::vector<uint8_t> pack_floats(const std::vector<float>& vals) {
    std::vector<uint8_t> out(vals.size() * sizeof(float));
    if (!vals.empty()) {
        std::memcpy(out.data(), vals.data(), out.size());
    }
    return out;
}

int64_t scalar_int(lattice::database& db, const std::string& sql,
                   const std::vector<lattice::column_value_t>& params = {}) {
    auto rows = db.query(sql, params);
    if (rows.empty() || rows[0].empty()) return 0;
    const auto& v = rows[0].begin()->second;
    if (const auto* i = std::get_if<int64_t>(&v)) return *i;
    return 0;
}

// ============================================================================
// In-memory sync_transport + factory for deterministic Sync v2 E2E tests
// ============================================================================

class MockSyncV2Transport : public lattice::sync_transport {
public:
    void connect(const std::string& url,
                 const std::map<std::string, std::string>& headers) override {
        last_url = url;
        last_headers = headers;
        state_ = lattice::transport_state::open;
        if (on_open_) on_open_();
    }

    void disconnect() override {
        if (state_ == lattice::transport_state::closed) return;
        state_ = lattice::transport_state::closed;
        if (on_close_) on_close_(1000, "closed");
    }

    lattice::transport_state state() const override { return state_; }

    void send(const lattice::transport_message& message) override {
        std::lock_guard<std::mutex> lock(send_mutex_);
        sent_frames.push_back(message.data);
    }

    void set_on_open(on_open_handler h) override { on_open_ = std::move(h); }
    void set_on_message(on_message_handler h) override { on_message_ = std::move(h); }
    void set_on_error(on_error_handler h) override { on_error_ = std::move(h); }
    void set_on_close(on_close_handler h) override { on_close_ = std::move(h); }

    void deliver_from_server(const lattice::wire_v2::frame& f) {
        auto bytes = lattice::wire_v2::encode_frame(f);
        if (on_message_) {
            on_message_(lattice::transport_message::from_binary(std::move(bytes)));
        }
    }

    lattice::wire_v2::frame decode_sent(size_t idx) const {
        return lattice::wire_v2::decode_frame(sent_frames.at(idx));
    }

    std::string last_url;
    std::map<std::string, std::string> last_headers;
    std::vector<std::vector<uint8_t>> sent_frames;

private:
    std::mutex send_mutex_;
    lattice::transport_state state_ = lattice::transport_state::closed;
    on_open_handler on_open_;
    on_message_handler on_message_;
    on_error_handler on_error_;
    on_close_handler on_close_;
};

class ScopedMockNetworkFactory : public lattice::network_factory {
public:
    ScopedMockNetworkFactory() : prev_(lattice::get_network_factory()) {}

    void install(const std::shared_ptr<ScopedMockNetworkFactory>& self) {
        lattice::set_network_factory(self);
    }

    ~ScopedMockNetworkFactory() override {
        lattice::set_network_factory(prev_);
    }

    std::unique_ptr<lattice::http_client> create_http_client() override { return nullptr; }

    std::unique_ptr<lattice::sync_transport> create_sync_transport() override {
        auto t = std::make_unique<MockSyncV2Transport>();
        last_transport = t.get();
        return t;
    }

    std::unique_ptr<lattice::sync_transport> create_sync_transport(
        std::shared_ptr<lattice::scheduler> sched) override {
        scheduler_overload_called = true;
        last_scheduler = std::move(sched);
        return create_sync_transport();
    }

    MockSyncV2Transport* last_transport = nullptr;
    bool scheduler_overload_called = false;
    std::shared_ptr<lattice::scheduler> last_scheduler;

private:
    std::shared_ptr<lattice::network_factory> prev_;
};

// ============================================================================
// C++ Model for Core Sync v2 Integration Tests
// ============================================================================

struct IntSyncNote {
    std::string title;
    std::string body;
    std::vector<uint8_t> embedding;
    lattice::geo_bounds area;
};

}  // namespace

LATTICE_SCHEMA(IntSyncNote, title, body, embedding, area);

namespace {

lattice::schema_intern_map make_int_note_schema() {
    lattice::sync_v2_table_schema t;
    t.name = "IntSyncNote";
    t.kind = lattice::wire_v2::table_kind::model;
    t.columns = {
        {"title", lattice::column_type::text, false, false, false, false, false},
        {"body", lattice::column_type::text, false, false, false, false, false},
        {"embedding", lattice::column_type::blob, true, true, false, false, false},
        {"area", lattice::column_type::real, true, false, true, false, false},
    };
    return lattice::schema_intern_map({std::move(t)});
}

lattice::wire_v2::frame make_hello_ack(const lattice::schema_intern_map& schema,
                                       lattice::hlc_t server_hlc) {
    lattice::wire_v2::msg_hello_ack ack;
    ack.server_hlc = server_hlc;
    ack.negotiated_flags = lattice::wire_v2::kCapIntern | lattice::wire_v2::kCapEphemeral;
    ack.max_frame_bytes = static_cast<uint32_t>(lattice::wire_v2::kMaxUncompressedFrameBytes);
    ack.tables = schema.to_intern_entries();
    lattice::wire_v2::frame f;
    f.flags = lattice::wire_v2::kFlagIntern;
    f.req_id = 1;
    f.message = std::move(ack);
    return f;
}

lattice::wire_v2::instruction make_note_insert(const lattice::schema_intern_map& schema,
                                               const l_uuid& gid,
                                               lattice::hlc_t hlc,
                                               uint32_t actor,
                                               const std::string& title,
                                               const std::string& body,
                                               const std::vector<float>& vec,
                                               const lattice::geo_bounds& box) {
    using namespace lattice::wire_v2;
    const uint64_t tid = schema.local_table_id("IntSyncNote");
    instr_insert_object ins;
    ins.table_id = tid;
    ins.global_id = gid;
    ins.insert_hlc = hlc;
    ins.actor_hash = actor;
    ins.columns = {
        {schema.local_col_id("IntSyncNote", "title"), wire_value(title), hlc, actor},
        {schema.local_col_id("IntSyncNote", "body"), wire_value(body), hlc, actor},
        {schema.local_col_id("IntSyncNote", "embedding"), wire_value(float32_vec{vec}), hlc, actor},
        {schema.local_col_id("IntSyncNote", "area"), wire_value(box), hlc, actor},
    };
    return instruction{std::move(ins)};
}

// ============================================================================
// 1. E2E: scoped_lattice_view <-> synchronizer_v2 <-> BOOTSTRAP_END compact
//    header-ring wake <-> STREAM_TX <-> evict_scope (FTS5 + vec0 + R*Tree)
// ============================================================================

TEST(SyncV2Integration, BootstrapCompactHeaderRingWakeStreamTxAndFullEvict) {
    TempDir tmp("sync_v2_e2e_core");
    const std::string owner_path = tmp.file("shared.sqlite");
    const std::string peer_path = tmp.sibling_file("shared.sqlite");

    lattice::configuration owner_cfg(owner_path);
    owner_cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    lattice::lattice_db owner_db(owner_cfg);

    // Ensure FTS5 and vec0 sidecar indexes on owner_db (single-geo R*Tree is auto-created by schema).
    owner_db.ensure_fts5_table("IntSyncNote", "body");
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);

    // Seed stale rows in scope:alpha and sibling rows in scope:beta.
    const auto vec_beta = pack_floats({0.0f, 1.0f, 0.0f, 0.0f});
    const auto vec_stale = pack_floats({0.0f, 0.0f, 1.0f, 0.0f});
    const lattice::geo_bounds box_alpha(10.0, 11.0, 20.0, 21.0);
    const lattice::geo_bounds box_beta(50.0, 51.0, 60.0, 61.0);

    for (int i = 0; i < 3; ++i) {
        owner_db.scoped("scope:alpha").add(IntSyncNote{
            "Stale-" + std::to_string(i), "obsolete_alpha_token", vec_stale, box_alpha
        });
    }
    for (int i = 0; i < 2; ++i) {
        owner_db.scoped("scope:beta").add(IntSyncNote{
            "Beta-" + std::to_string(i), "sibling_beta_token", vec_beta, box_beta
        });
    }

    // Open a sibling reader handle on the same SQLite file via distinct path key
    // so `instance_registry` does NOT share in-process hooks (simulates another process).
    lattice::configuration peer_cfg(peer_path);
    peer_cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    lattice::lattice_db peer_db(peer_cfg);
    if (auto* notifier = lattice::instance_registry::instance().get_or_create_notifier(peer_path)) {
        notifier->stop_listening();
    }

    std::atomic<int> peer_alpha_fires{0};
    std::atomic<int> peer_beta_fires{0};
    auto peer_alpha_tok = peer_db.scoped("scope:alpha").add_table_observer(
        "IntSyncNote", [&](const auto& batch) {
            peer_alpha_fires.fetch_add(static_cast<int>(batch.size()), std::memory_order_relaxed);
        });
    auto peer_beta_tok = peer_db.scoped("scope:beta").add_table_observer(
        "IntSyncNote", [&](const auto& batch) {
            peer_beta_fires.fetch_add(static_cast<int>(batch.size()), std::memory_order_relaxed);
        });

    // Attach synchronizer_v2 to owner_db (lattice_db& constructor!).
    auto schema = make_int_note_schema();
    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();

    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/v2";
    sync_cfg.client_id = "e2e-client";
    sync_cfg.initial_scopes = {"scope:alpha"};

    lattice::synchronizer_v2 sync(owner_db, schema, sync_cfg, std::move(transport_owner));
    sync.connect();

    // Server replies HELLO_ACK -> client sends SUBSCRIBE(scope:alpha).
    const lattice::hlc_t base_hlc = lattice::pack_hlc(1735689600000ULL, 1);
    transport->deliver_from_server(make_hello_ack(schema, base_hlc));
    ASSERT_TRUE(sync.is_ready());

    // Record AuditLog max id immediately before BOOTSTRAP_END.
    const int64_t audit_before_bootstrap = scalar_int(owner_db.db(), "SELECT COALESCE(MAX(id), 0) FROM AuditLog");

    // Deliver BOOTSTRAP_BEGIN + CHUNK(20 rows replacing 3 stale rows) + BOOTSTRAP_END.
    const uint32_t srv_actor = 0x55667788u;
    {
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_bootstrap_begin{"scope:alpha", 10, base_hlc + 10, 20};
        transport->deliver_from_server(f);
    }
    l_uuid tracked_gid = l_uuid::generate();
    {
        lattice::wire_v2::msg_bootstrap_chunk chunk;
        chunk.scope_key = "scope:alpha";
        chunk.chunk_index = 0;
        for (int i = 0; i < 20; ++i) {
            l_uuid gid = (i == 0) ? tracked_gid : l_uuid::generate();
            chunk.instructions.push_back(make_note_insert(
                schema, gid, base_hlc + 20 + static_cast<uint64_t>(i), srv_actor,
                "Boot-" + std::to_string(i),
                "fresh_bootstrap_token row_" + std::to_string(i),
                {1.0f, 0.0f, 0.0f, 0.0f},
                box_alpha));
        }
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = std::move(chunk);
        transport->deliver_from_server(f);
    }
    {
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_bootstrap_end{"scope:alpha", 10};
        transport->deliver_from_server(f);
    }

    // 1. Atomic replacement: scope:alpha now has 20 fresh rows (0 stale); scope:beta untouched.
    EXPECT_EQ(owner_db.scoped("scope:alpha").count<IntSyncNote>(), 20u);
    EXPECT_EQ(owner_db.scoped("scope:beta").count<IntSyncNote>(), 2u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").fts5_query("IntSyncNote", "body", "obsolete_alpha_token").size(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").fts5_query("IntSyncNote", "body", "fresh_bootstrap_token", 50).size(), 20u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").rtree_query("IntSyncNote", "area", box_alpha).size(), 20u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").knn_query("IntSyncNote", "embedding",
                                                       pack_floats({1.0f, 0.0f, 0.0f, 0.0f}), 5).size(), 5u);

    // 2. Compact header-ring wake row: EXACTLY 1 AuditLog row added for the 20-row bootstrap!
    const int64_t audit_after_bootstrap = scalar_int(owner_db.db(), "SELECT COALESCE(MAX(id), 0) FROM AuditLog");
    EXPECT_EQ(audit_after_bootstrap - audit_before_bootstrap, 1)
        << "BOOTSTRAP_END must emit exactly 1 compact wake row per affected model table";
    auto wake_rows = owner_db.db().query(
        "SELECT tableName, operation, rowId, globalRowId, changedFields, changedFieldsNames, "
        "isFromRemote, isSynchronized FROM AuditLog WHERE id = ?",
        {audit_after_bootstrap});
    ASSERT_EQ(wake_rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(wake_rows[0].at("tableName")), "IntSyncNote");
    EXPECT_EQ(std::get<std::string>(wake_rows[0].at("operation")), "UPDATE");
    EXPECT_EQ(std::get<int64_t>(wake_rows[0].at("rowId")), 0);
    EXPECT_EQ(std::get<std::string>(wake_rows[0].at("globalRowId")), "");
    EXPECT_EQ(std::get<std::string>(wake_rows[0].at("changedFields")), "{}");
    EXPECT_EQ(std::get<std::string>(wake_rows[0].at("changedFieldsNames")), "");
    EXPECT_EQ(std::get<int64_t>(wake_rows[0].at("isFromRemote")), 1);
    EXPECT_EQ(std::get<int64_t>(wake_rows[0].at("isSynchronized")), 1);
    EXPECT_LE(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM AuditLog"), 64);

    // 3. Cross-process wake: peer_db reads the single compact wake row and refreshes scope:alpha!
    peer_db.handle_cross_process_notification();
    EXPECT_GE(peer_alpha_fires.load(), 1);
    EXPECT_EQ(peer_db.scoped("scope:alpha").count<IntSyncNote>(), 20u);

    // Reset counters before STREAM_TX isolation check.
    peer_alpha_fires.store(0);
    peer_beta_fires.store(0);

    // 4. STREAM_TX(scope:alpha, seq=11): updates tracked_gid -> header-only AuditLog + scoped xproc!
    {
        using namespace lattice::wire_v2;
        const lattice::hlc_t upd_hlc = base_hlc + 200;
        instr_update_columns upd;
        upd.table_id = schema.local_table_id("IntSyncNote");
        upd.global_id = tracked_gid;
        upd.columns = {
            {schema.local_col_id("IntSyncNote", "body"), wire_value("streamed_live_token"), upd_hlc, srv_actor},
        };
        msg_stream_tx stx;
        stx.scope_key = "scope:alpha";
        stx.scope_seq = 11;
        stx.tx_hlc = upd_hlc;
        stx.origin_actor = srv_actor;
        stx.instructions = {instruction{std::move(upd)}};
        frame f;
        f.flags = kFlagIntern;
        f.message = std::move(stx);
        transport->deliver_from_server(f);
    }

    EXPECT_EQ(owner_db.scoped("scope:alpha").fts5_query("IntSyncNote", "body", "streamed_live_token").size(), 1u);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM AuditLog WHERE changedFields != '{}'"), 0);
    EXPECT_LE(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM AuditLog"), 64);
    // Audit #4 regression: remote STREAM_TX AuditLog rows MUST carry isFromRemote=1, isSynchronized=1
    EXPECT_GT(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM AuditLog WHERE id > ?", {audit_after_bootstrap}), 0);
    EXPECT_EQ(scalar_int(owner_db.db(),
                         "SELECT COUNT(*) FROM AuditLog WHERE id > ? AND (isFromRemote != 1 OR isSynchronized != 1)",
                         {audit_after_bootstrap}),
              0)
        << "Remote STREAM_TX AuditLog rows must be stamped isFromRemote=1, isSynchronized=1";

    peer_db.handle_cross_process_notification();
    EXPECT_EQ(peer_alpha_fires.load(), 1) << "STREAM_TX on scope:alpha must wake peer scope:alpha";
    EXPECT_EQ(peer_beta_fires.load(), 0) << "STREAM_TX on scope:alpha must NOT wake peer scope:beta";

    // 5. synchronizer_v2::evict_scope("scope:alpha") delegates to lattice_db::evict_scope:
    //    ZERO orphans across model, FTS5, vec0, R*Tree, _lattice_hlc_meta;
    //    ZERO outbox rows; ZERO AuditLog DELETEs; watermark reset to 0; scope:beta untouched.
    const int64_t audit_before_evict = scalar_int(owner_db.db(), "SELECT COALESCE(MAX(id), 0) FROM AuditLog");
    const size_t frames_before_evict = transport->sent_frames.size();

    sync.evict_scope("scope:alpha");

    // Sent UNSUBSCRIBE for scope:alpha
    ASSERT_GT(transport->sent_frames.size(), frames_before_evict);
    const auto unsub_frame = transport->decode_sent(frames_before_evict);
    EXPECT_EQ(unsub_frame.opcode(), lattice::wire_v2::frame_opcode::unsubscribe);

    // Zero orphans in scope:alpha across all tables & indexes
    EXPECT_EQ(owner_db.scoped("scope:alpha").count<IntSyncNote>(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").fts5_query("IntSyncNote", "body", "fresh_bootstrap_token").size(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").fts5_query("IntSyncNote", "body", "streamed_live_token").size(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:alpha").rtree_query("IntSyncNote", "area", box_alpha).size(), 0u);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _IntSyncNote_embedding_vec"), 2)
        << "vec0 must hold ONLY the 2 scope:beta rows after evicting scope:alpha";
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _IntSyncNote_area_rtree"), 2)
        << "R*Tree must hold ONLY the 2 scope:beta rows after evicting scope:alpha";
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _lattice_hlc_meta"), 0)
        << "All scope:alpha HLC metadata must be purged on evict";

    // Outbox & AuditLog completely suppressed during evict
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2"), 0);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COALESCE(MAX(id), 0) FROM AuditLog"), audit_before_evict);

    // Watermark reset to 0 + state unsubscribed
    auto rec = sync.get_scope_record("scope:alpha");
    ASSERT_TRUE(rec.has_value());
    EXPECT_EQ(rec->watermark_seq, 0u);
    EXPECT_EQ(rec->state, lattice::scope_state::unsubscribed);

    // scope:beta completely intact
    EXPECT_EQ(owner_db.scoped("scope:beta").count<IntSyncNote>(), 2u);
    EXPECT_EQ(owner_db.scoped("scope:beta").fts5_query("IntSyncNote", "body", "sibling_beta_token").size(), 2u);
    EXPECT_EQ(owner_db.scoped("scope:beta").rtree_query("IntSyncNote", "area", box_beta).size(), 2u);
    EXPECT_EQ(owner_db.scoped("scope:beta").knn_query("IntSyncNote", "embedding", vec_beta, 5).size(), 2u);
}

TEST(SyncV2Integration, ScopeRevokedEvictsLocallyAndPurgesPendingOutbox) {
    TempDir tmp("sync_v2_e2e_revoked");
    lattice::configuration cfg(tmp.file("revoked.sqlite"));
    cfg.local_history = lattice::local_history_config::bounded_header_ring(32);
    lattice::lattice_db owner_db(cfg);
    owner_db.ensure_fts5_table("IntSyncNote", "body");
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);

    auto schema = make_int_note_schema();
    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();

    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/v2";
    sync_cfg.client_id = "revoke-client";
    sync_cfg.initial_scopes = {"scope:secret"};

    lattice::synchronizer_v2 sync(owner_db, schema, sync_cfg, std::move(transport_owner));
    std::string revoked_seen;
    sync.set_on_scope_revoked([&](const lattice::wire_v2::msg_scope_revoked& m) {
        revoked_seen = m.scope_key;
    });
    sync.connect();
    transport->deliver_from_server(make_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1)));

    // Populate scope:secret + a pending offline outbox entry + sibling scope:public
    owner_db.scoped("scope:secret").add(IntSyncNote{
        "Classified", "top_secret_text", pack_floats({1.0f, 0.0f, 0.0f, 0.0f}), {1.0, 2.0, 1.0, 2.0}
    });
    owner_db.scoped("scope:public").add(IntSyncNote{
        "Public", "public_text", pack_floats({0.0f, 1.0f, 0.0f, 0.0f}), {3.0, 4.0, 3.0, 4.0}
    });
    // Queue a pending outbox row for scope:secret (local add above already captured 1 in-flight row,
    // plus this second queued row = 2 total pending rows before revocation).
    lattice::outbox_v2::enqueue(
        owner_db.db(), "scope:secret", lattice::pack_hlc(1735689600500ULL, 1),
        {make_note_insert(schema, l_uuid::generate(), lattice::pack_hlc(1735689600500ULL, 1),
                          1u, "Queued", "queued_secret", {1.0f, 0.0f, 0.0f, 0.0f}, {1.0, 2.0, 1.0, 2.0})});
    ASSERT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2 WHERE scope_key='scope:secret'"), 2);

    // Server sends SCOPE_REVOKED for scope:secret
    {
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_scope_revoked{
            "scope:secret", lattice::wire_v2::scope_revoked_reason::access_revoked, "membership removed"};
        transport->deliver_from_server(f);
    }

    EXPECT_EQ(revoked_seen, "scope:secret");
    EXPECT_EQ(owner_db.scoped("scope:secret").count<IntSyncNote>(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:secret").fts5_query("IntSyncNote", "body", "top_secret_text").size(), 0u);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _IntSyncNote_embedding_vec"), 1);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2 WHERE scope_key='scope:secret'"), 0);
    EXPECT_EQ(owner_db.scoped("scope:public").count<IntSyncNote>(), 1u);
}

// ============================================================================
// 2. LatticeSwiftCppBridge: LocalHistoryMode cache key, scoped CRUD/observers,
//    exact filtered vec0 kNN (no 2*k starvation), and Sync v2 lifecycle
// ============================================================================

lattice::swift_schema_entry make_bridge_doc_schema() {
    lattice::SwiftSchema props;
    lattice::property_descriptor label;
    label.name = "label";
    label.column_name = "label";
    label.type = lattice::column_type::text;
    label.kind = lattice::property_kind::primitive;
    props["label"] = label;

    lattice::property_descriptor emb;
    emb.name = "embedding";
    emb.column_name = "embedding";
    emb.type = lattice::column_type::blob;
    emb.kind = lattice::property_kind::primitive;
    emb.is_vector = true;
    props["embedding"] = emb;

    return lattice::swift_schema_entry("BridgeScopedDoc", props);
}

lattice::dynamic_object_ref* make_bridge_doc_ref(const lattice::SwiftSchema& props,
                                                 const std::string& label,
                                                 const std::vector<float>& vec) {
    lattice::swift_dynamic_object sdo;
    sdo.table_name = "BridgeScopedDoc";
    sdo.properties = props;
    sdo.values["label"] = label;
    sdo.values["embedding"] = pack_floats(vec);
    auto dobj = std::make_shared<lattice::dynamic_object>(sdo);
    return lattice::dynamic_object_ref::wrap(dobj);
}

TEST(SyncV2Integration, BridgeScopedApisLocalHistoryCacheAndExactFilteredVec0Knn) {
    TempDir tmp("sync_v2_bridge_scoped");
    const std::string db_path = tmp.file("bridge.sqlite");
    auto entry = make_bridge_doc_schema();
    lattice::SchemaVector schemas = {entry};

    // 1. Different LocalHistoryMode configurations must NOT alias in LatticeCache.
    lattice::swift_configuration cfg_ring(db_path);
    cfg_ring.set_local_history_mode(static_cast<int32_t>(lattice::local_history_mode::bounded_header_ring), 32);
    lattice::swift_configuration cfg_full(db_path);
    cfg_full.set_local_history_mode(static_cast<int32_t>(lattice::local_history_mode::full_audit_log), 0);

    auto* ref_ring = lattice::swift_lattice_ref::create(cfg_ring, schemas);
    ASSERT_NE(ref_ring, nullptr);
    auto* ref_full = lattice::swift_lattice_ref::create(cfg_full, schemas);
    ASSERT_NE(ref_full, nullptr);
    EXPECT_NE(ref_ring->get(), ref_full->get())
        << "LatticeCache must separate instances with distinct LocalHistoryMode configs";
    ref_full->close();
    delete ref_full;

    // 2. Scoped observer fires ONLY for target scope and invokes destroy on remove.
    struct ObsCtx {
        std::atomic<int> hits{0};
        std::atomic<bool> destroyed{false};
    } obs_ctx;

    const uint64_t obs_tok = ref_ring->add_scoped_table_observer(
        "scope:target", "BridgeScopedDoc", &obs_ctx,
        [](void* ctx, const char* const*, const int64_t*, const char* const*, size_t count) {
            static_cast<ObsCtx*>(ctx)->hits.fetch_add(static_cast<int>(count), std::memory_order_relaxed);
        },
        [](void* ctx) {
            static_cast<ObsCtx*>(ctx)->destroyed.store(true, std::memory_order_release);
        });
    ASSERT_NE(obs_tok, 0u);

    // 3. Insert 20 closer vectors into scope:noise via add_bulk_in_scope.
    //    Old `fetch_k = 2 * k` (4) would miss scope:target completely!
    std::vector<lattice::dynamic_object_ref*> noise_refs;
    for (int i = 0; i < 20; ++i) {
        noise_refs.push_back(make_bridge_doc_ref(
            entry.properties, "noise-" + std::to_string(i),
            {1.0f, 0.001f * static_cast<float>(i), 0.0f, 0.0f}));
    }
    ref_ring->add_bulk_in_scope(noise_refs, "scope:noise");
    for (auto* r : noise_refs) delete r;
    EXPECT_EQ(obs_ctx.hits.load(), 0) << "scope:target observer must ignore scope:noise bulk writes";

    // 4. Insert 2 farther vectors into scope:target via add_in_scope + add_preserving_global_id_in_scope.
    lattice::cxx_error err;
    auto* t1 = make_bridge_doc_ref(entry.properties, "target-1", {0.0f, 1.0f, 0.0f, 0.0f});
    ref_ring->add_in_scope(*t1, "scope:target", err);
    EXPECT_TRUE(err.msg.empty()) << err.msg;
    delete t1;

    const std::string preserved_gid = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
    auto* t2 = make_bridge_doc_ref(entry.properties, "target-2", {0.0f, 0.9f, 0.1f, 0.0f});
    ref_ring->add_preserving_global_id_in_scope(*t2, preserved_gid, "scope:target", err);
    EXPECT_TRUE(err.msg.empty()) << err.msg;
    delete t2;

    EXPECT_EQ(obs_ctx.hits.load(), 2) << "scope:target observer must fire for both target inserts";

    // Verify preserved globalId landed in scope:target
    auto fetched = ref_ring->object_by_global_id(preserved_gid, "BridgeScopedDoc");
    ASSERT_TRUE(fetched.has_value());
    EXPECT_EQ(fetched->get_string("label"), "target-2");

    // 5. Filtered combined_nearest_query with k=2 on scope:target must return BOTH target rows
    //    even though scope:noise holds 20 strictly closer vectors!
    //    Also tests Audit #2 regression: unqualified `embedding` and `rowid` in where_clause
    //    must NOT fail with SQLite "ambiguous column name: embedding/rowid".
    lattice::VectorConstraintVector vecs = {
        lattice::vector_constraint("embedding", pack_floats({1.0f, 0.0f, 0.0f, 0.0f}), /*k=*/2, /*metric=*/0)
    };
    auto knn = ref_ring->combined_nearest_query(
        "BridgeScopedDoc", {}, vecs, {}, {},
        std::string("scopeKey = 'scope:target' AND embedding IS NOT NULL AND rowid > 0"),
        lattice::sort_descriptor(lattice::sort_descriptor::Type::vector_distance, "embedding", true),
        /*limit=*/10);
    EXPECT_FALSE(ref_ring->last_query_error().has_value())
        << "Filtered vec0 CTE must not throw SQL ambiguity error: "
        << ref_ring->last_query_error().value_or("");
    ASSERT_EQ(knn.size(), 2u) << "Filtered vec0 CTE must not starve scoped rows behind other scopes";
    std::set<std::string> found_labels;
    for (const auto& r : knn) found_labels.insert(r.object.get_string("label"));
    EXPECT_TRUE(found_labels.count("target-1"));
    EXPECT_TRUE(found_labels.count("target-2"));

    // 6. touch_scope + evict_scope via swift_lattice_ref
    ref_ring->touch_scope("scope:noise");
    auto ev = ref_ring->evict_scope("scope:noise");
    EXPECT_EQ(ev.model_rows_deleted, 20);
    EXPECT_EQ(ev.vec_rows_deleted, 20);
    EXPECT_EQ(ref_ring->count("BridgeScopedDoc", std::nullopt, std::nullopt, std::nullopt), 2u);

    // 7. Remove scoped observer and verify destroy callback ran
    ref_ring->remove_scoped_table_observer(obs_tok);
    EXPECT_TRUE(obs_ctx.destroyed.load());

    ref_ring->close();
    delete ref_ring;
}

TEST(SyncV2Integration, BridgeSyncV2LifecycleCallbacksAndEphemeral) {
    auto factory = std::make_shared<ScopedMockNetworkFactory>();
    factory->install(factory);

    TempDir tmp("sync_v2_bridge_lifecycle");
    auto entry = make_bridge_doc_schema();
    lattice::SchemaVector schemas = {entry};
    lattice::swift_configuration cfg(tmp.file("v2_bridge.sqlite"));
    cfg.set_local_history_mode(static_cast<int32_t>(lattice::local_history_mode::bounded_header_ring), 32);

    auto* ref = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(ref, nullptr);

    struct CbState {
        std::vector<int32_t> states;
        std::vector<std::pair<std::string, int32_t>> scope_states;
        std::vector<std::string> errors;
        std::vector<std::tuple<std::string, std::string, uint64_t, std::string>> ephemerals;
        std::atomic<int> destroys{0};
    } cb_state;

    ref->sync_v2_set_on_state_change(
        &cb_state,
        [](void* ctx, int32_t st) { static_cast<CbState*>(ctx)->states.push_back(st); },
        [](void* ctx) { static_cast<CbState*>(ctx)->destroys.fetch_add(1); });
    ref->sync_v2_set_on_scope_state(
        &cb_state,
        [](void* ctx, const char* sk, int32_t st, uint64_t, const char*) {
            static_cast<CbState*>(ctx)->scope_states.emplace_back(sk ? sk : "", st);
        },
        [](void* ctx) { static_cast<CbState*>(ctx)->destroys.fetch_add(1); });
    ref->sync_v2_set_on_error(
        &cb_state,
        [](void* ctx, const char* err, int64_t len) {
            static_cast<CbState*>(ctx)->errors.emplace_back(err, static_cast<size_t>(len));
        },
        [](void* ctx) { static_cast<CbState*>(ctx)->destroys.fetch_add(1); });

    const uint64_t eph_tok = ref->sync_v2_add_ephemeral_observer(
        &cb_state,
        [](void* ctx, const char* sk, const char* sid, uint64_t seq, const uint8_t* data, size_t len) {
            std::string body(reinterpret_cast<const char*>(data), len);
            static_cast<CbState*>(ctx)->ephemerals.emplace_back(sk ? sk : "", sid ? sid : "", seq, body);
        },
        [](void* ctx) { static_cast<CbState*>(ctx)->destroys.fetch_add(1); });
    ASSERT_NE(eph_tok, 0u);

    // Offline pin + subscribe persisted in _lattice_scopes
    EXPECT_TRUE(ref->sync_v2_set_scope_pinned("room:one", true));
    EXPECT_TRUE(ref->sync_v2_subscribe({"room:one"}));
    auto st_pre = ref->sync_v2_get_scope_status("room:one");
    EXPECT_EQ(st_pre.scope_key, "room:one");
    EXPECT_TRUE(st_pre.pinned);
    EXPECT_EQ(st_pre.state, static_cast<int32_t>(lattice::scope_state::subscribing));

    // Enable Sync v2 -> connects & sends HELLO
    lattice::swift_sync_v2_config v2cfg;
    v2cfg.wss_endpoint = "wss://sync.example.test/v2";
    v2cfg.auth_mode = static_cast<int32_t>(lattice::wire_v2::auth_mode::bearer);
    v2cfg.auth_token = "tok-initial";
    v2cfg.client_id = "swift-bridge-client";
    ASSERT_TRUE(ref->enable_sync_v2(v2cfg));
    EXPECT_TRUE(factory->scheduler_overload_called)
        << "enable_sync_v2 must invoke scheduler-aware create_sync_transport(get_scheduler())";
    ASSERT_NE(factory->last_transport, nullptr);
    ASSERT_GE(factory->last_transport->sent_frames.size(), 1u);
    EXPECT_EQ(factory->last_transport->decode_sent(0).opcode(), lattice::wire_v2::frame_opcode::hello);

    // Server sends HELLO_ACK -> client becomes ready and subscribes room:one
    auto empty_schema = lattice::schema_intern_map{};
    factory->last_transport->deliver_from_server(
        make_hello_ack(empty_schema, lattice::pack_hlc(1735689600000ULL, 1)));
    EXPECT_TRUE(ref->is_sync_v2_connected());
    EXPECT_EQ(ref->sync_v2_state(), static_cast<int32_t>(lattice::sync_v2_state::ready));

    // Server sends SUB_ACK(STREAM)
    {
        lattice::wire_v2::msg_sub_ack sub_ack;
        sub_ack.scopes.push_back({"room:one", lattice::wire_v2::sub_status::stream, 0, ""});
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = std::move(sub_ack);
        factory->last_transport->deliver_from_server(f);
    }
    ASSERT_EQ(cb_state.scope_states.size(), 1u);
    EXPECT_EQ(cb_state.scope_states[0].first, "room:one");
    EXPECT_EQ(cb_state.scope_states[0].second, static_cast<int32_t>(lattice::wire_v2::sub_status::stream));

    const auto listed = ref->sync_v2_list_scopes();
    ASSERT_EQ(listed.size(), 1u);
    EXPECT_EQ(listed[0].scope_key, "room:one");
    EXPECT_EQ(listed[0].state, static_cast<int32_t>(lattice::scope_state::active));
    EXPECT_TRUE(listed[0].pinned);

    // Ephemeral send & receive (zero SQLite writes)
    const int64_t audit_before_eph = scalar_int(ref->get()->db(), "SELECT COALESCE(MAX(id), 0) FROM AuditLog");
    const std::string sid_str = "11111111-2222-4333-8444-555555555555";
    const lattice::ByteVector chunk{'h', 'e', 'l', 'l', 'o'};
    EXPECT_TRUE(ref->sync_v2_send_ephemeral("room:one", sid_str, 7, chunk));

    {
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_ephemeral_delta{
            "room:one", l_uuid::from_string(sid_str), 8, {'w', 'o', 'r', 'l', 'd'}
        };
        factory->last_transport->deliver_from_server(f);
    }
    ASSERT_EQ(cb_state.ephemerals.size(), 1u);
    EXPECT_EQ(std::get<0>(cb_state.ephemerals[0]), "room:one");
    EXPECT_EQ(std::get<1>(cb_state.ephemerals[0]), sid_str);
    EXPECT_EQ(std::get<2>(cb_state.ephemerals[0]), 8u);
    EXPECT_EQ(std::get<3>(cb_state.ephemerals[0]), "world");
    EXPECT_EQ(scalar_int(ref->get()->db(), "SELECT COALESCE(MAX(id), 0) FROM AuditLog"), audit_before_eph);
    EXPECT_EQ(scalar_int(ref->get()->db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2"), 0);

    // AUTH_REFRESH
    EXPECT_TRUE(ref->sync_v2_refresh_auth(
        static_cast<int32_t>(lattice::wire_v2::auth_mode::bearer), "tok-rotated"));
    EXPECT_EQ(factory->last_transport->decode_sent(factory->last_transport->sent_frames.size() - 1).opcode(),
              lattice::wire_v2::frame_opcode::auth_refresh);

    // Clean teardown invokes all 4 destroy callbacks (3 handlers + 1 ephemeral observer)
    // and clears callbacks before disconnect so no stale callback can UAF after disable/delete.
    const size_t states_before_disable = cb_state.states.size();
    ref->disable_sync_v2();
    EXPECT_FALSE(ref->is_sync_v2_connected());
    EXPECT_EQ(cb_state.states.size(), states_before_disable)
        << "disable_sync_v2 must clear callbacks before disconnect";
    ref->close();
    EXPECT_EQ(cb_state.destroys.load(), 4);
    delete ref;
}

TEST(SyncV2Integration, BridgeSyncV2SchemaMapAndUnionLinkScopePropagation) {
    TempDir tmp("sync_v2_schema_and_union_scope");

    // Build Swift-style schemas matching Lattice/Sources/Lattice/Model.swift:
    // prop.link_table = Self.entityName (parent model name, NOT `_...` junction name),
    // to-one link, typed list, virtual_link, virtual_list, single geo_bounds, geo_list,
    // and union with single unnamed, multi-value unnamed, and link-bearing cases.
    lattice::SwiftSchema child_props;
    {
        lattice::property_descriptor name;
        name.name = "name";
        name.column_name = "name";
        name.type = lattice::column_type::text;
        name.kind = lattice::property_kind::primitive;
        child_props["name"] = name;
    }

    lattice::union_descriptor udesc;
    udesc.union_table_name = "_SwiftTestUnion";
    udesc.cases = {
        {"note", {{"", lattice::column_type::text, false, ""}}},
        {"pair", {
            {"", lattice::column_type::text, false, ""},
            {"", lattice::column_type::integer, false, ""},
        }},
        {"ref", {{"target", lattice::column_type::text, true, "SwiftUnionTarget"}}},
    };

    lattice::SwiftSchema parent_props;
    {
        lattice::property_descriptor title;
        title.name = "title";
        title.column_name = "title";
        title.type = lattice::column_type::text;
        title.kind = lattice::property_kind::primitive;
        parent_props["title"] = title;

        lattice::property_descriptor fav;
        fav.name = "favorite";
        fav.column_name = "favorite";
        fav.kind = lattice::property_kind::link;
        fav.target_table = "SwiftUnionTarget";
        fav.link_table = "SwiftUnionOwner";  // Swift Model.swift style!
        parent_props["favorite"] = fav;

        lattice::property_descriptor kids;
        kids.name = "children";
        kids.column_name = "children";
        kids.kind = lattice::property_kind::list;
        kids.target_table = "SwiftUnionTarget";
        kids.link_table = "SwiftUnionOwner";  // Swift Model.swift style!
        parent_props["children"] = kids;

        lattice::property_descriptor vlink;
        vlink.name = "vlink";
        vlink.column_name = "vlink";
        vlink.kind = lattice::property_kind::virtual_link;
        vlink.link_table = "SwiftUnionOwner";
        parent_props["vlink"] = vlink;

        lattice::property_descriptor vlist;
        vlist.name = "vlist";
        vlist.column_name = "vlist";
        vlist.kind = lattice::property_kind::virtual_list;
        vlist.link_table = "SwiftUnionOwner";
        parent_props["vlist"] = vlist;

        lattice::property_descriptor single_geo;
        single_geo.name = "singleArea";
        single_geo.column_name = "singleArea";
        single_geo.type = lattice::column_type::real;
        single_geo.kind = lattice::property_kind::primitive;
        single_geo.is_geo_bounds = true;
        parent_props["singleArea"] = single_geo;

        lattice::property_descriptor zones;
        zones.name = "zones";
        zones.column_name = "zones";
        zones.type = lattice::column_type::real;
        zones.kind = lattice::property_kind::list;
        zones.is_geo_bounds = true;
        parent_props["zones"] = zones;

        lattice::property_descriptor payload;
        payload.name = "payload";
        payload.column_name = "payload";
        payload.type = lattice::column_type::text;
        payload.kind = lattice::property_kind::union_type;
        payload.is_union = true;
        payload.union_desc = udesc;
        parent_props["payload"] = payload;
    }

    lattice::SchemaVector schemas = {
        lattice::swift_schema_entry("SwiftUnionTarget", child_props),
        lattice::swift_schema_entry("SwiftUnionOwner", parent_props),
    };
    lattice::swift_configuration cfg(tmp.file("schema_union.sqlite"));
    auto* ref = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(ref, nullptr);

    // Audit #1 assertions: canonical link/virtual/geo-list/union schema map
    const auto smap = ref->get()->build_sync_v2_schema_map();

    const auto* owner_tbl = smap.table_by_name("SwiftUnionOwner");
    ASSERT_NE(owner_tbl, nullptr);
    EXPECT_EQ(owner_tbl->kind, lattice::wire_v2::table_kind::model);
    for (const auto& c : owner_tbl->columns) {
        EXPECT_NE(c.name, "favorite") << "To-one link must NOT appear as a model table column";
    }

    const auto* fav_tbl = smap.table_by_name("_SwiftUnionOwner_SwiftUnionTarget_favorite");
    ASSERT_NE(fav_tbl, nullptr);
    EXPECT_EQ(fav_tbl->kind, lattice::wire_v2::table_kind::link_to_one);
    EXPECT_FALSE(fav_tbl->is_virtual);

    const auto* kids_tbl = smap.table_by_name("_SwiftUnionOwner_SwiftUnionTarget_children");
    ASSERT_NE(kids_tbl, nullptr);
    EXPECT_EQ(kids_tbl->kind, lattice::wire_v2::table_kind::link_list);
    EXPECT_FALSE(kids_tbl->is_virtual);

    const auto* vlink_tbl = smap.table_by_name("_SwiftUnionOwner_vlink");
    ASSERT_NE(vlink_tbl, nullptr);
    EXPECT_EQ(vlink_tbl->kind, lattice::wire_v2::table_kind::link_to_one);
    EXPECT_TRUE(vlink_tbl->is_virtual);

    const auto* vlist_tbl = smap.table_by_name("_SwiftUnionOwner_vlist");
    ASSERT_NE(vlist_tbl, nullptr);
    EXPECT_EQ(vlist_tbl->kind, lattice::wire_v2::table_kind::link_list);
    EXPECT_TRUE(vlist_tbl->is_virtual);

    EXPECT_EQ(smap.table_by_name("_SwiftUnionOwner_singleArea"), nullptr)
        << "Single geo_bounds primitive must not register a geo_list table";
    const auto* zones_tbl = smap.table_by_name("_SwiftUnionOwner_zones");
    ASSERT_NE(zones_tbl, nullptr);
    EXPECT_EQ(zones_tbl->kind, lattice::wire_v2::table_kind::geo_list);

    const auto* union_tbl = smap.table_by_name("_SwiftTestUnion");
    ASSERT_NE(union_tbl, nullptr);
    EXPECT_EQ(union_tbl->kind, lattice::wire_v2::table_kind::union_table);
    std::set<std::string> union_cols;
    for (const auto& c : union_tbl->columns) union_cols.insert(c.name);
    EXPECT_TRUE(union_cols.count("note"));
    EXPECT_TRUE(union_cols.count("pair___0"));
    EXPECT_TRUE(union_cols.count("pair___1"));
    EXPECT_TRUE(union_cols.count("ref__target"));
    EXPECT_FALSE(union_cols.count("pair__"));

    // Audit #5 assertions: unmanaged linked object inside a union inherits parent's scopeKey!
    lattice::swift_dynamic_object leaf_sdo;
    leaf_sdo.table_name = "SwiftUnionTarget";
    leaf_sdo.properties = child_props;
    leaf_sdo.values["name"] = std::string("UnionLeaf");
    auto leaf_dobj = std::make_shared<lattice::dynamic_object>(leaf_sdo);
    auto* leaf_ref = lattice::dynamic_object_ref::wrap(leaf_dobj);

    lattice::union_value uval;
    uval.case_name = "ref";
    uval.set_link_ref("target", *leaf_ref);

    lattice::swift_dynamic_object owner_sdo;
    owner_sdo.table_name = "SwiftUnionOwner";
    owner_sdo.properties = parent_props;
    owner_sdo.values["title"] = std::string("OwnerInRoom");
    owner_sdo.union_values["payload"] = std::make_shared<lattice::union_value>(uval);
    auto owner_dobj = std::make_shared<lattice::dynamic_object>(owner_sdo);
    auto* owner_ref = lattice::dynamic_object_ref::wrap(owner_dobj);

    lattice::cxx_error err;
    ref->add_in_scope(*owner_ref, "scope:union-room", err);
    EXPECT_TRUE(err.msg.empty()) << err.msg;

    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM SwiftUnionOwner WHERE scopeKey = 'scope:union-room'"), 1);
    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM _SwiftTestUnion WHERE scopeKey = 'scope:union-room'"), 1);
    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM SwiftUnionTarget WHERE scopeKey = 'scope:union-room'"), 1)
        << "Unmanaged object embedded in a union must be persisted in parent's scopeKey, not 'default'";
    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM SwiftUnionTarget WHERE scopeKey = 'default'"), 0);

    delete owner_ref;
    delete leaf_ref;
    ref->close();
    delete ref;
}

TEST(SyncV2Integration, LegacyV1EmptyOrdPreservesRowidWhileNonEmptyOrdUsesFractionalOrder) {
    // Regression for #77: legacy v1 sync omits `ord` (SQLite default ''), so synced
    // link rows must preserve exact replay rowid order instead of sorting by random
    // UUID `rhs`, while non-empty fractional-index `ord` rows still break ties
    // deterministically by `(ord ASC, rhs ASC)` regardless of insertion rowid.
    lattice::SchemaVector schemas;

    lattice::SwiftSchema item_props;
    {
        lattice::property_descriptor name_p;
        name_p.name = "name";
        name_p.column_name = "name";
        name_p.type = lattice::column_type::text;
        name_p.kind = lattice::property_kind::primitive;
        item_props["name"] = name_p;
    }
    schemas.push_back({"OrdItem", item_props, {}});

    lattice::SwiftSchema container_props;
    {
        lattice::property_descriptor typed_list;
        typed_list.name = "items";
        typed_list.column_name = "items";
        typed_list.type = lattice::column_type::text;
        typed_list.kind = lattice::property_kind::list;
        typed_list.target_table = "OrdItem";
        typed_list.link_table = "_OrdContainer_OrdItem_items";
        container_props["items"] = typed_list;

        lattice::property_descriptor vlist;
        vlist.name = "vitems";
        vlist.column_name = "vitems";
        vlist.type = lattice::column_type::text;
        vlist.kind = lattice::property_kind::virtual_list;
        vlist.target_table = "OrdItem";
        vlist.link_table = "_OrdContainer_vitems";
        container_props["vitems"] = vlist;
    }
    schemas.push_back({"OrdContainer", container_props, {}});

    lattice::swift_configuration cfg;
    cfg.path = "";  // in-memory
    auto* ref = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(ref, nullptr);
    auto& db = ref->get()->db();

    lattice::swift_dynamic_object parent_sdo;
    parent_sdo.table_name = "OrdContainer";
    parent_sdo.properties = container_props;
    auto parent_dobj = std::make_shared<lattice::dynamic_object>(parent_sdo);
    auto* parent_ref = lattice::dynamic_object_ref::wrap(parent_dobj);
    lattice::cxx_error add_err;
    ref->add(*parent_ref, add_err);
    ASSERT_TRUE(add_err.msg.empty()) << add_err.msg;
    const std::string parent_gid = parent_ref->get_string("globalId");
    ASSERT_FALSE(parent_gid.empty());

    // Insert 5 target items with explicit reverse-alphabetical globalIds for both
    // legacy v1 rows (ord = '') and fractional-index tied rows (ord = 'V').
    auto insert_item = [&](const std::string& gid, const std::string& name) {
        db.execute("INSERT INTO OrdItem (globalId, scopeKey, name) VALUES (?, 'default', ?)",
                   {gid, name});
    };
    insert_item("gid-z-first", "first");
    insert_item("gid-m-second", "second");
    insert_item("gid-a-third", "third");
    insert_item("gid-w-tie-hi", "tie-hi");
    insert_item("gid-b-tie-lo", "tie-lo");

    // 1. Typed link list: 3 legacy v1 rows (omitting `ord` -> '') followed by 2 tied fractional rows.
    db.execute("INSERT INTO _OrdContainer_OrdItem_items (lhs, rhs) VALUES (?, ?)", {parent_gid, "gid-z-first"});
    db.execute("INSERT INTO _OrdContainer_OrdItem_items (lhs, rhs) VALUES (?, ?)", {parent_gid, "gid-m-second"});
    db.execute("INSERT INTO _OrdContainer_OrdItem_items (lhs, rhs) VALUES (?, ?)", {parent_gid, "gid-a-third"});
    db.execute("INSERT INTO _OrdContainer_OrdItem_items (lhs, rhs, ord) VALUES (?, ?, 'V')", {parent_gid, "gid-w-tie-hi"});
    db.execute("INSERT INTO _OrdContainer_OrdItem_items (lhs, rhs, ord) VALUES (?, ?, 'V')", {parent_gid, "gid-b-tie-lo"});

    // 2. Virtual link list: same pattern.
    db.execute("INSERT INTO _OrdContainer_vitems (lhs, rhs, rhs_type) VALUES (?, ?, 'OrdItem')", {parent_gid, "gid-z-first"});
    db.execute("INSERT INTO _OrdContainer_vitems (lhs, rhs, rhs_type) VALUES (?, ?, 'OrdItem')", {parent_gid, "gid-m-second"});
    db.execute("INSERT INTO _OrdContainer_vitems (lhs, rhs, rhs_type) VALUES (?, ?, 'OrdItem')", {parent_gid, "gid-a-third"});
    db.execute("INSERT INTO _OrdContainer_vitems (lhs, rhs, rhs_type, ord) VALUES (?, ?, 'OrdItem', 'V')", {parent_gid, "gid-w-tie-hi"});
    db.execute("INSERT INTO _OrdContainer_vitems (lhs, rhs, rhs_type, ord) VALUES (?, ?, 'OrdItem', 'V')", {parent_gid, "gid-b-tie-lo"});

    const std::vector<std::string> expected = {
        "gid-z-first", "gid-m-second", "gid-a-third", "gid-b-tie-lo", "gid-w-tie-hi"
    };

    auto* typed_ll = parent_ref->get_link_list("items");
    ASSERT_NE(typed_ll, nullptr);
    ASSERT_EQ(typed_ll->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        auto* elem_ref = (*typed_ll)[i].getObjectRef();
        EXPECT_EQ(elem_ref->get_string("globalId"), expected[i]) << "typed list idx " << i;
        delete elem_ref;
    }
    // Verify list.cpp find_where() ROW_NUMBER() window uses the exact same ordering!
    const auto second_pos = typed_ll->get()->find_where("name = 'second'");
    ASSERT_EQ(second_pos.size(), 1u);
    EXPECT_EQ(second_pos[0], 1u);
    const auto tie_lo_pos = typed_ll->get()->find_where("name = 'tie-lo'");
    ASSERT_EQ(tie_lo_pos.size(), 1u);
    EXPECT_EQ(tie_lo_pos[0], 3u);
    delete typed_ll;

    auto* virt_ll = parent_ref->get_link_list("vitems");
    ASSERT_NE(virt_ll, nullptr);
    ASSERT_EQ(virt_ll->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        auto* elem_ref = (*virt_ll)[i].getObjectRef();
        EXPECT_EQ(elem_ref->get_string("globalId"), expected[i]) << "virtual list idx " << i;
        delete elem_ref;
    }
    delete virt_ll;

    delete parent_ref;
    ref->close();
    delete ref;
}

// ============================================================================
// 3. Client-to-Server Sync v2 Wiring Seams (#100 / #101):
//    (a) Local write capture -> _lattice_sync_outbox_v2 / UPLOAD_TX + batching/rollback/no-echo
//    (b) Reserved col_id == 0 for scopeKey (BOOTSTRAP_CHUNK / ScopeEnter / UpdateColumns)
//    (c) handle_scope_revoked bridge callback + live observer / header-ring invalidation
// ============================================================================

namespace {

std::vector<lattice::wire_v2::msg_upload_tx> collect_upload_txs(const MockSyncV2Transport& transport,
                                                                size_t start_idx = 0) {
    std::vector<lattice::wire_v2::msg_upload_tx> out;
    for (size_t i = start_idx; i < transport.sent_frames.size(); ++i) {
        auto frame = transport.decode_sent(i);
        if (frame.opcode() == lattice::wire_v2::frame_opcode::upload_tx) {
            out.push_back(std::get<lattice::wire_v2::msg_upload_tx>(frame.message));
        }
    }
    return out;
}

lattice::wire_v2::frame make_offset_hello_ack(const lattice::schema_intern_map& schema,
                                              lattice::hlc_t server_hlc,
                                              uint64_t tid_offset,
                                              uint64_t cid_offset) {
    lattice::wire_v2::msg_hello_ack ack;
    ack.server_hlc = server_hlc;
    ack.negotiated_flags = lattice::wire_v2::kCapIntern | lattice::wire_v2::kCapEphemeral;
    ack.max_frame_bytes = static_cast<uint32_t>(lattice::wire_v2::kMaxUncompressedFrameBytes);
    ack.tables = schema.to_intern_entries();
    for (auto& t : ack.tables) {
        t.table_id += tid_offset;
        for (auto& c : t.columns) {
            c.col_id += cid_offset;
        }
    }
    lattice::wire_v2::frame f;
    f.flags = lattice::wire_v2::kFlagIntern;
    f.req_id = 1;
    f.message = std::move(ack);
    return f;
}

}  // namespace

TEST(SyncV2Integration, LocalWriteCaptureBridgeEmitsAllTypedInstructions) {
    auto factory = std::make_shared<ScopedMockNetworkFactory>();
    factory->install(factory);

    lattice::SchemaVector schemas;

    // Child model
    lattice::SwiftSchema child_props;
    {
        lattice::property_descriptor name_p;
        name_p.name = "name";
        name_p.column_name = "name";
        name_p.type = lattice::column_type::text;
        name_p.kind = lattice::property_kind::primitive;
        child_props["name"] = name_p;

        lattice::property_descriptor score_p;
        score_p.name = "score";
        score_p.column_name = "score";
        score_p.type = lattice::column_type::integer;
        score_p.kind = lattice::property_kind::primitive;
        child_props["score"] = score_p;
    }
    schemas.push_back({"WireChild", child_props, {}});

    // Union descriptor
    lattice::union_descriptor udesc;
    udesc.union_table_name = "_WireUnion";
    udesc.cases = {
        {"note", {{"", lattice::column_type::text, false, ""}}},
        {"ref", {{"target", lattice::column_type::text, true, "WireChild"}}},
    };

    // Parent model covering primitives, vector, geo_bounds, link, virtual_link, list, virtual_list, geo_list, union
    lattice::SwiftSchema parent_props;
    {
        lattice::property_descriptor title_p;
        title_p.name = "title";
        title_p.column_name = "title";
        title_p.type = lattice::column_type::text;
        title_p.kind = lattice::property_kind::primitive;
        parent_props["title"] = title_p;

        lattice::property_descriptor count_p;
        count_p.name = "count";
        count_p.column_name = "count";
        count_p.type = lattice::column_type::integer;
        count_p.kind = lattice::property_kind::primitive;
        parent_props["count"] = count_p;

        lattice::property_descriptor emb_p;
        emb_p.name = "embedding";
        emb_p.column_name = "embedding";
        emb_p.type = lattice::column_type::blob;
        emb_p.kind = lattice::property_kind::primitive;
        emb_p.nullable = true;
        emb_p.is_vector = true;
        parent_props["embedding"] = emb_p;

        lattice::property_descriptor area_p;
        area_p.name = "area";
        area_p.column_name = "area";
        area_p.type = lattice::column_type::real;
        area_p.kind = lattice::property_kind::primitive;
        area_p.nullable = true;
        area_p.is_geo_bounds = true;
        parent_props["area"] = area_p;

        lattice::property_descriptor link_p;
        link_p.name = "primary";
        link_p.column_name = "primary";
        link_p.type = lattice::column_type::text;
        link_p.kind = lattice::property_kind::link;
        link_p.target_table = "WireChild";
        link_p.link_table = "_WireParent_WireChild_primary";
        parent_props["primary"] = link_p;

        lattice::property_descriptor vlink_p;
        vlink_p.name = "vlink";
        vlink_p.column_name = "vlink";
        vlink_p.type = lattice::column_type::text;
        vlink_p.kind = lattice::property_kind::virtual_link;
        vlink_p.target_table = "WireChild";
        vlink_p.link_table = "_WireParent_vlink";
        parent_props["vlink"] = vlink_p;

        lattice::property_descriptor list_p;
        list_p.name = "items";
        list_p.column_name = "items";
        list_p.type = lattice::column_type::text;
        list_p.kind = lattice::property_kind::list;
        list_p.target_table = "WireChild";
        list_p.link_table = "_WireParent_WireChild_items";
        parent_props["items"] = list_p;

        lattice::property_descriptor vlist_p;
        vlist_p.name = "vitems";
        vlist_p.column_name = "vitems";
        vlist_p.type = lattice::column_type::text;
        vlist_p.kind = lattice::property_kind::virtual_list;
        vlist_p.target_table = "WireChild";
        vlist_p.link_table = "_WireParent_vitems";
        parent_props["vitems"] = vlist_p;

        lattice::property_descriptor zones_p;
        zones_p.name = "zones";
        zones_p.column_name = "zones";
        zones_p.type = lattice::column_type::real;
        zones_p.kind = lattice::property_kind::list;
        zones_p.is_geo_bounds = true;
        parent_props["zones"] = zones_p;

        lattice::property_descriptor union_p;
        union_p.name = "payload";
        union_p.column_name = "payload";
        union_p.type = lattice::column_type::text;
        union_p.kind = lattice::property_kind::union_type;
        union_p.is_union = true;
        union_p.union_desc = udesc;
        parent_props["payload"] = union_p;
    }
    schemas.push_back({"WireParent", parent_props, {}});

    lattice::swift_configuration cfg;
    cfg.path = "";
    auto* ref = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(ref, nullptr);

    lattice::swift_sync_v2_config v2_cfg;
    v2_cfg.wss_endpoint = "wss://sync.example.test/v2";
    v2_cfg.client_id = "wire-capture-client";
    ASSERT_TRUE(ref->enable_sync_v2(v2_cfg));
    ASSERT_NE(factory->last_transport, nullptr);
    auto* transport = factory->last_transport;

    // Install non-identity server intern map (+100 on table_id, +50 on col_id)
    constexpr uint64_t kTidOff = 100;
    constexpr uint64_t kCidOff = 50;
    auto local_schema = ref->get()->build_sync_v2_schema_map();
    auto server_schema = local_schema;
    auto hello_ack = make_offset_hello_ack(local_schema, lattice::pack_hlc(1735689600000ULL, 1), kTidOff, kCidOff);
    server_schema.apply_server_map(std::get<lattice::wire_v2::msg_hello_ack>(hello_ack.message).tables);
    transport->deliver_from_server(hello_ack);
    ASSERT_TRUE(ref->is_sync_v2_connected());

    auto make_child = [&](const std::string& name, int64_t score) {
        lattice::swift_dynamic_object sdo;
        sdo.table_name = "WireChild";
        sdo.properties = child_props;
        sdo.values["name"] = name;
        sdo.values["score"] = score;
        return lattice::dynamic_object_ref::wrap(std::make_shared<lattice::dynamic_object>(sdo));
    };

    // 1. add_in_scope with embedded unmanaged link, list, geo_list, union (with linked leaf), vector, geo_bounds
    size_t sent_cursor = transport->sent_frames.size();
    auto* primary_child = make_child("Primary", 10);
    auto* list_child_a = make_child("ItemA", 1);
    auto* list_child_b = make_child("ItemB", 2);
    auto* union_leaf = make_child("UnionLeaf", 99);

    lattice::swift_dynamic_object parent_sdo;
    parent_sdo.table_name = "WireParent";
    parent_sdo.properties = parent_props;
    parent_sdo.values["title"] = std::string("Root");
    parent_sdo.values["count"] = int64_t{5};
    parent_sdo.values["embedding"] = pack_floats({0.25f, 0.5f, 0.75f, 1.0f});
    parent_sdo.set_geo_bounds("area", lattice::geo_bounds(10.0, 20.0, 30.0, 40.0));
    parent_sdo.link_values["primary"] = primary_child->shared();
    auto staged_list = std::make_shared<lattice::link_list>();
    staged_list->push_back(*list_child_a);
    staged_list->push_back(*list_child_b);
    parent_sdo.list_values["items"] = staged_list;
    parent_sdo.geo_bounds_lists["zones"] = {
        lattice::geo_bounds(1.0, 2.0, 3.0, 4.0),
        lattice::geo_bounds(5.0, 6.0, 7.0, 8.0),
    };
    lattice::union_value staged_union;
    staged_union.case_name = "ref";
    staged_union.set_link_ref("target", *union_leaf);
    parent_sdo.union_values["payload"] = std::make_shared<lattice::union_value>(staged_union);

    auto* parent_ref = lattice::dynamic_object_ref::wrap(std::make_shared<lattice::dynamic_object>(parent_sdo));
    lattice::cxx_error err;
    ref->add_in_scope(*parent_ref, "scope:alpha", err);
    ASSERT_TRUE(err.msg.empty()) << err.msg;

    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        std::string upload_dump;
        for (const auto& u : uploads) {
            upload_dump += "[tx=" + std::to_string(u.tx_id) + " scope=" + u.scope_key + " ops=";
            for (const auto& i : u.instructions) upload_dump += std::to_string(static_cast<int>(i.opcode())) + ",";
            upload_dump += "] ";
        }
        ASSERT_EQ(uploads.size(), 1u) << "add_in_scope with children/links/geo/union must batch into ONE UPLOAD_TX: " << upload_dump;
        EXPECT_EQ(uploads[0].scope_key, "scope:alpha");
        const auto local_instrs = server_schema.remap_to_local(uploads[0].instructions);

        size_t insert_count = 0, set_link_count = 0, list_ins_count = 0, geo_rep_count = 0, union_count = 0;
        bool saw_parent_scope_col0 = false, saw_parent_vec = false, saw_parent_geo = false;
        const uint64_t parent_tid = local_schema.local_table_id("WireParent");
        const uint64_t emb_cid = local_schema.local_col_id("WireParent", "embedding");
        const uint64_t area_cid = local_schema.local_col_id("WireParent", "area");
        for (const auto& ins : local_instrs) {
            switch (ins.opcode()) {
                case lattice::wire_v2::instr_opcode::insert_object: {
                    ++insert_count;
                    const auto& io = std::get<lattice::wire_v2::instr_insert_object>(ins.payload);
                    if (io.table_id == parent_tid) {
                        for (const auto& c : io.columns) {
                            if (c.col_id == 0 && std::get<std::string>(c.value.storage) == "scope:alpha") {
                                saw_parent_scope_col0 = true;
                            }
                            if (c.col_id == emb_cid && c.value.tag() == lattice::wire_v2::value_tag::float32_vec_val) {
                                saw_parent_vec = true;
                            }
                            if (c.col_id == area_cid && c.value.tag() == lattice::wire_v2::value_tag::geo_bounds_val) {
                                saw_parent_geo = true;
                            }
                        }
                    }
                    break;
                }
                case lattice::wire_v2::instr_opcode::set_link: ++set_link_count; break;
                case lattice::wire_v2::instr_opcode::link_list_insert: {
                    const auto& lli = std::get<lattice::wire_v2::instr_link_list_insert>(ins.payload);
                    EXPECT_FALSE(lli.link_id.is_nil());
                    EXPECT_FALSE(lli.ord.empty());
                    ++list_ins_count;
                    break;
                }
                case lattice::wire_v2::instr_opcode::geo_list_replace: {
                    const auto& glr = std::get<lattice::wire_v2::instr_geo_list_replace>(ins.payload);
                    EXPECT_EQ(glr.boxes.size(), 2u);
                    ++geo_rep_count;
                    break;
                }
                case lattice::wire_v2::instr_opcode::union_upsert: {
                    const auto& uu = std::get<lattice::wire_v2::instr_union_upsert>(ins.payload);
                    EXPECT_EQ(uu.case_tag, "ref");
                    ++union_count;
                    break;
                }
                default: break;
            }
        }
        EXPECT_EQ(insert_count, 5u);  // parent + primary + 2 list items + union leaf
        EXPECT_EQ(set_link_count, 1u);
        EXPECT_EQ(list_ins_count, 2u);
        EXPECT_EQ(geo_rep_count, 1u);
        EXPECT_EQ(union_count, 1u);
        EXPECT_TRUE(saw_parent_scope_col0);
        EXPECT_TRUE(saw_parent_vec);
        EXPECT_TRUE(saw_parent_geo);
    }

    // 2. add_preserving_global_id_in_scope & add_bulk_in_scope
    sent_cursor = transport->sent_frames.size();
    const std::string preserved_gid = l_uuid::generate().to_string();
    auto* preserved_child = make_child("Preserved", 77);
    ref->add_preserving_global_id_in_scope(*preserved_child, preserved_gid, "scope:alpha", err);
    ASSERT_TRUE(err.msg.empty()) << err.msg;
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u);
        const auto local_instrs = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(local_instrs.size(), 1u);
        ASSERT_EQ(local_instrs[0].opcode(), lattice::wire_v2::instr_opcode::insert_object);
        EXPECT_EQ(std::get<lattice::wire_v2::instr_insert_object>(local_instrs[0].payload).global_id.to_string(),
                  preserved_gid);
    }

    sent_cursor = transport->sent_frames.size();
    auto* bulk1 = make_child("Bulk1", 101);
    auto* bulk2 = make_child("Bulk2", 102);
    std::vector<lattice::dynamic_object_ref*> bulk_vec;
    bulk_vec.push_back(bulk1);
    bulk_vec.push_back(bulk2);
    ref->add_bulk_in_scope(bulk_vec, "scope:alpha");
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u);
        const auto local_instrs = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(local_instrs.size(), 2u);
        EXPECT_EQ(local_instrs[0].opcode(), lattice::wire_v2::instr_opcode::insert_object);
        EXPECT_EQ(local_instrs[1].opcode(), lattice::wire_v2::instr_opcode::insert_object);
    }

    // 3. Managed property updates: string, increment_int_field, geo_bounds, set_nil(geo_bounds), and scopeKey move (col_id == 0!)
    sent_cursor = transport->sent_frames.size();
    parent_ref->set_string("title", "RootV2");
    parent_ref->increment_int_field("count", 3);
    parent_ref->set_geo_bounds("area", lattice::geo_bounds(11.0, 22.0, 33.0, 44.0));
    parent_ref->set_nil("area");
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 4u);
        const auto u0 = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(u0[0].opcode(), lattice::wire_v2::instr_opcode::update_columns);
        EXPECT_EQ(std::get<std::string>(std::get<lattice::wire_v2::instr_update_columns>(u0[0].payload).columns[0].value.storage), "RootV2");

        const auto u1 = server_schema.remap_to_local(uploads[1].instructions);
        ASSERT_EQ(u1[0].opcode(), lattice::wire_v2::instr_opcode::update_columns);
        EXPECT_EQ(std::get<int64_t>(std::get<lattice::wire_v2::instr_update_columns>(u1[0].payload).columns[0].value.storage), 8);

        const auto u2 = server_schema.remap_to_local(uploads[2].instructions);
        EXPECT_EQ(std::get<lattice::wire_v2::instr_update_columns>(u2[0].payload).columns[0].value.tag(),
                  lattice::wire_v2::value_tag::geo_bounds_val);

        const auto u3 = server_schema.remap_to_local(uploads[3].instructions);
        EXPECT_TRUE(std::get<lattice::wire_v2::instr_update_columns>(u3[0].payload).columns[0].value.is_null());
    }

    // scopeKey move via managed setter -> UpdateColumns(col_id == 0, "scope:beta") sent under old scope ("scope:alpha")!
    sent_cursor = transport->sent_frames.size();
    parent_ref->set_string("scopeKey", "scope:beta");
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u);
        EXPECT_EQ(uploads[0].scope_key, "scope:alpha") << "scopeKey move must upload under previous scopeKey";
        ASSERT_EQ(uploads[0].instructions.size(), 1u);
        ASSERT_EQ(uploads[0].instructions[0].opcode(), lattice::wire_v2::instr_opcode::update_columns);
        const auto& upd = std::get<lattice::wire_v2::instr_update_columns>(uploads[0].instructions[0].payload);
        ASSERT_EQ(upd.columns.size(), 1u);
        EXPECT_EQ(upd.columns[0].col_id, 0u);
        EXPECT_EQ(std::get<std::string>(upd.columns[0].value.storage), "scope:beta");
    }
    // Live object retargets to the new scope (P1, asserted via expect_all_beta below)
    // and owned side-table rows migrate locally.
    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM _WireParent_WireChild_items WHERE scopeKey = 'scope:beta'"), 2);
    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM _WireParent_WireChild_items WHERE scopeKey = 'scope:alpha'"), 0);
    EXPECT_EQ(scalar_int(ref->get()->db(),
                         "SELECT COUNT(*) FROM _WireParent_zones WHERE scopeKey = 'scope:alpha'"), 0);
    auto expect_all_beta = [](const std::vector<lattice::wire_v2::msg_upload_tx>& ups) {
        for (const auto& u : ups) {
            EXPECT_EQ(u.scope_key, "scope:beta") << "post-move side-table write uploaded under stale scope";
        }
    };

    // 4. SetLink clear (typed) + VirtualLink assign/clear (via link_list, matching Swift VirtualLink!)
    sent_cursor = transport->sent_frames.size();
    parent_ref->set_nil("primary");
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u);
        expect_all_beta(uploads);
        const auto local_instrs = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(local_instrs.size(), 1u);
        ASSERT_EQ(local_instrs[0].opcode(), lattice::wire_v2::instr_opcode::set_link);
        EXPECT_FALSE(std::get<lattice::wire_v2::instr_set_link>(local_instrs[0].payload).rhs.has_value());
    }

    sent_cursor = transport->sent_frames.size();
    auto* vlink_ll = parent_ref->get_link_list("vlink");
    vlink_ll->push_back(*preserved_child);
    vlink_ll->clear();
    delete vlink_ll;
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 2u);
        expect_all_beta(uploads);
        const auto set_ins = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(set_ins[0].opcode(), lattice::wire_v2::instr_opcode::set_link);
        const auto& sl_set = std::get<lattice::wire_v2::instr_set_link>(set_ins[0].payload);
        ASSERT_TRUE(sl_set.rhs.has_value());
        EXPECT_EQ(sl_set.rhs->to_string(), preserved_gid);
        EXPECT_EQ(sl_set.rhs_type_id, local_schema.local_table_id("WireChild"));

        const auto clr_ins = server_schema.remap_to_local(uploads[1].instructions);
        ASSERT_EQ(clr_ins[0].opcode(), lattice::wire_v2::instr_opcode::set_link);
        EXPECT_FALSE(std::get<lattice::wire_v2::instr_set_link>(clr_ins[0].payload).rhs.has_value());
    }

    // 5. LinkList move (preserving fractional ord) + erase
    sent_cursor = transport->sent_frames.size();
    auto* items_ll = parent_ref->get_link_list("items");
    ASSERT_EQ(items_ll->size(), 2u);
    items_ll->move(1, 0);  // Move ItemB before ItemA
    items_ll->erase(0);    // Erase ItemB
    delete items_ll;
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 2u);
        expect_all_beta(uploads);
        const auto mv_ins = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(mv_ins[0].opcode(), lattice::wire_v2::instr_opcode::link_list_move);
        const auto& mv = std::get<lattice::wire_v2::instr_link_list_move>(mv_ins[0].payload);
        EXPECT_FALSE(mv.link_id.is_nil());
        EXPECT_FALSE(mv.new_ord.empty());

        const auto er_ins = server_schema.remap_to_local(uploads[1].instructions);
        ASSERT_EQ(er_ins[0].opcode(), lattice::wire_v2::instr_opcode::link_list_erase);
        EXPECT_EQ(std::get<lattice::wire_v2::instr_link_list_erase>(er_ins[0].payload).link_id, mv.link_id);
    }

    // 6. Union update via set_union & GeoList mutations
    sent_cursor = transport->sent_frames.size();
    lattice::union_value note_union;
    note_union.case_name = "note";
    note_union.set_string("_0", "updated-note");
    parent_ref->set_union("payload", note_union);
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u);
        expect_all_beta(uploads);
        const auto ins = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(ins[0].opcode(), lattice::wire_v2::instr_opcode::union_upsert);
        const auto& uu = std::get<lattice::wire_v2::instr_union_upsert>(ins[0].payload);
        EXPECT_EQ(uu.case_tag, "note");
        ASSERT_EQ(uu.fields.size(), 1u);
        EXPECT_EQ(std::get<std::string>(uu.fields[0].value.storage), "updated-note");
    }

    sent_cursor = transport->sent_frames.size();
    auto* geo_ll = parent_ref->get_geo_bounds_list("zones");
    geo_ll->erase(0);
    geo_ll->clear();
    delete geo_ll;
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 2u);
        expect_all_beta(uploads);
        const auto g0 = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(g0[0].opcode(), lattice::wire_v2::instr_opcode::geo_list_replace);
        EXPECT_EQ(std::get<lattice::wire_v2::instr_geo_list_replace>(g0[0].payload).boxes.size(), 1u);
        const auto g1 = server_schema.remap_to_local(uploads[1].instructions);
        ASSERT_EQ(g1[0].opcode(), lattice::wire_v2::instr_opcode::geo_list_replace);
        EXPECT_EQ(std::get<lattice::wire_v2::instr_geo_list_replace>(g1[0].payload).boxes.size(), 0u);
    }

    // 7. remove & delete_where -> EraseObject
    sent_cursor = transport->sent_frames.size();
    ASSERT_TRUE(ref->remove(*bulk1));
    ASSERT_TRUE(ref->delete_where("WireChild", std::string("name = 'Bulk2'"), {}));
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 2u);
        const auto e0 = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(e0[0].opcode(), lattice::wire_v2::instr_opcode::erase_object);
        const auto e1 = server_schema.remap_to_local(uploads[1].instructions);
        ASSERT_EQ(e1[0].opcode(), lattice::wire_v2::instr_opcode::erase_object);
    }

    delete parent_ref;
    delete primary_child;
    delete list_child_a;
    delete list_child_b;
    delete union_leaf;
    delete preserved_child;
    delete bulk1;
    delete bulk2;
    ref->close();
    delete ref;
}

TEST(SyncV2Integration, TransactionBatchingRollbackOfflineCoalescingAndZeroEcho) {
    TempDir tmp("sync_v2_txn_no_echo");
    lattice::configuration cfg(tmp.file("store.db"));
    lattice::lattice_db owner_db(cfg);
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);

    auto schema = make_int_note_schema();
    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();

    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/v2";
    sync_cfg.client_id = "txn-client";
    sync_cfg.initial_scopes = {"scope:work"};

    lattice::synchronizer_v2 sync(owner_db, schema, sync_cfg, std::move(transport_owner));

    // 1. Offline coalescing (before connect): 1 add + 3 streaming title updates -> 1 coalesced outbox row!
    auto offline_note = owner_db.scoped("scope:work").add(IntSyncNote{
        "v0", "body0", pack_floats({1.0f, 0.0f, 0.0f, 0.0f}), {1.0, 2.0, 1.0, 2.0}
    });
    offline_note.title = "v1";
    offline_note.title = "v2";
    offline_note.title = "v3";
    EXPECT_EQ(lattice::outbox_v2::count(owner_db.db(), "scope:work"), 1);
    {
        const auto rows = lattice::outbox_v2::read_all(owner_db.db(), "scope:work");
        ASSERT_EQ(rows.size(), 1u);
        ASSERT_EQ(rows[0].instructions.size(), 1u);
        ASSERT_EQ(rows[0].instructions[0].opcode(), lattice::wire_v2::instr_opcode::insert_object);
        const auto& io = std::get<lattice::wire_v2::instr_insert_object>(rows[0].instructions[0].payload);
        const uint64_t title_cid = schema.local_col_id("IntSyncNote", "title");
        std::string coalesced_title;
        for (const auto& c : io.columns) {
            if (c.col_id == title_cid) coalesced_title = std::get<std::string>(c.value.storage);
        }
        EXPECT_EQ(coalesced_title, "v3");
    }

    // Connect & drain offline outbox; ACK it so outbox drops to 0.
    sync.connect();
    transport->deliver_from_server(make_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1)));
    const auto initial_uploads = collect_upload_txs(*transport, 0);
    ASSERT_EQ(initial_uploads.size(), 1u);
    {
        lattice::wire_v2::frame ack_f;
        ack_f.flags = lattice::wire_v2::kFlagIntern;
        ack_f.message = lattice::wire_v2::msg_ack{
            initial_uploads[0].tx_id, "scope:work", 1, lattice::pack_hlc(1735689600100ULL, 1)};
        transport->deliver_from_server(ack_f);
    }
    ASSERT_EQ(lattice::outbox_v2::count(owner_db.db()), 0);

    // 2. Explicit begin_transaction() / commit() batches multiple writes into ONE outbox tx & ONE UPLOAD_TX!
    size_t sent_cursor = transport->sent_frames.size();
    owner_db.db().begin_transaction();
    auto tx_a = owner_db.scoped("scope:work").add(IntSyncNote{
        "TxA", "a", pack_floats({0.0f, 1.0f, 0.0f, 0.0f}), {2.0, 3.0, 2.0, 3.0}
    });
    auto tx_b = owner_db.scoped("scope:work").add(IntSyncNote{
        "TxB", "b", pack_floats({0.0f, 0.0f, 1.0f, 0.0f}), {3.0, 4.0, 3.0, 4.0}
    });
    tx_a.title = "TxA-updated";
    // Before commit: zero UPLOAD_TX sent!
    EXPECT_TRUE(collect_upload_txs(*transport, sent_cursor).empty());
    owner_db.db().commit();
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u) << "Explicit transaction must emit ONE UPLOAD_TX on commit";
        EXPECT_EQ(uploads[0].instructions.size(), 2u);
        lattice::wire_v2::frame ack_f;
        ack_f.flags = lattice::wire_v2::kFlagIntern;
        ack_f.message = lattice::wire_v2::msg_ack{
            uploads[0].tx_id, "scope:work", 2, lattice::pack_hlc(1735689600200ULL, 1)};
        transport->deliver_from_server(ack_f);
    }
    ASSERT_EQ(lattice::outbox_v2::count(owner_db.db()), 0);

    // 3. Explicit begin_transaction() / rollback() emits ZERO outbox rows and ZERO UPLOAD_TX!
    sent_cursor = transport->sent_frames.size();
    owner_db.db().begin_transaction();
    auto rolled = owner_db.scoped("scope:work").add(IntSyncNote{
        "RolledBack", "nope", pack_floats({1.0f, 1.0f, 0.0f, 0.0f}), {0.0, 1.0, 0.0, 1.0}
    });
    tx_b.title = "RolledBackEdit";
    owner_db.db().rollback();
    EXPECT_EQ(lattice::outbox_v2::count(owner_db.db()), 0);
    EXPECT_TRUE(collect_upload_txs(*transport, sent_cursor).empty());
    EXPECT_EQ(tx_b.title.detach(), "TxB");

    // 4. Remote STREAM_TX, BOOTSTRAP_END, evict_scope, and _SyncControl.disabled == 1 emit ZERO echoes!
    sent_cursor = transport->sent_frames.size();
    {
        const l_uuid remote_gid = l_uuid::generate();
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_stream_tx{
            "scope:work", 3, lattice::pack_hlc(1735689600300ULL, 1), 999u,
            {make_note_insert(schema, remote_gid, lattice::pack_hlc(1735689600300ULL, 1), 999u,
                              "RemoteStream", "streamed", {0.5f, 0.5f, 0.0f, 0.0f}, {4.0, 5.0, 4.0, 5.0})}};
        transport->deliver_from_server(f);
    }
    {
        const l_uuid boot_gid = l_uuid::generate();
        lattice::wire_v2::frame fb, fc, fe;
        fb.flags = fc.flags = fe.flags = lattice::wire_v2::kFlagIntern;
        fb.message = lattice::wire_v2::msg_bootstrap_begin{"scope:boot", 10, lattice::pack_hlc(1735689600400ULL, 1), 1};
        fc.message = lattice::wire_v2::msg_bootstrap_chunk{
            "scope:boot", 0,
            {make_note_insert(schema, boot_gid, lattice::pack_hlc(1735689600400ULL, 1), 888u,
                              "BootNote", "booted", {0.0f, 0.0f, 0.0f, 1.0f}, {6.0, 7.0, 6.0, 7.0})}};
        fe.message = lattice::wire_v2::msg_bootstrap_end{"scope:boot", 10};
        transport->deliver_from_server(fb);
        transport->deliver_from_server(fc);
        transport->deliver_from_server(fe);
    }
    sync.evict_scope("scope:boot");
    // _SyncControl.disabled == 1 must suppress local capture too
    owner_db.db().execute("UPDATE main._SyncControl SET disabled = 1 WHERE id = 1");
    owner_db.scoped("scope:work").add(IntSyncNote{
        "Suppressed", "suppressed", pack_floats({1.0f, 0.0f, 0.0f, 1.0f}), {8.0, 9.0, 8.0, 9.0}
    });
    owner_db.db().execute("UPDATE main._SyncControl SET disabled = 0 WHERE id = 1");

    EXPECT_EQ(lattice::outbox_v2::count(owner_db.db()), 0)
        << "STREAM_TX, BOOTSTRAP_END, evict_scope, and _SyncControl.disabled==1 must never echo into outbox";
    EXPECT_TRUE(collect_upload_txs(*transport, sent_cursor).empty());
}

TEST(SyncV2Integration, ConcurrentUserTransactionNeverLeaksUncommittedUploadsOrDropsInboundFrames) {
    TempDir tmp("sync_v2_mt_isolation");
    lattice::configuration cfg(tmp.file("mt.db"));
    cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    lattice::lattice_db owner_db(cfg);
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);

    auto schema = make_int_note_schema();
    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();
    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/v2";
    sync_cfg.client_id = "mt-client";
    sync_cfg.initial_scopes = {"scope:mt"};
    lattice::synchronizer_v2 sync(owner_db, schema, sync_cfg, std::move(transport_owner));
    std::string sync_err;
    sync.set_on_error([&](const std::string& e) { sync_err = e; });
    sync.connect();
    transport->deliver_from_server(make_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1)));
    ASSERT_TRUE(sync.is_ready());
    ASSERT_EQ(lattice::outbox_v2::count(owner_db.db()), 0);

    const size_t sent_before = transport->sent_frames.size();
    const l_uuid remote_gid = l_uuid::generate();

    // Thread A (user writer): explicit transaction with an uncommitted captured write.
    owner_db.db().begin_transaction();
    owner_db.scoped("scope:mt").add(IntSyncNote{
        "Uncommitted", "never-upload", pack_floats({1.0f, 0.0f, 0.0f, 0.0f}), {1.0, 2.0, 1.0, 2.0}
    });
    ASSERT_EQ(lattice::outbox_v2::count(owner_db.db(), "scope:mt"), 1);  // visible only inside A's txn

    // (A) A direct upload attempt from another thread must NOT claim A's uncommitted row.
    size_t direct_upload_sent = 999;
    std::thread uploader([&] { direct_upload_sent = sync.upload_pending(); });
    uploader.join();
    EXPECT_EQ(direct_upload_sent, 0u);

    // (B) Transport thread delivers ACK (-> upload_pending) and STREAM_TX while A's txn is open:
    // it must wait for A (never write into / fail inside A's txn) and never drop the frame.
    std::atomic<bool> transport_done{false};
    std::thread transport_thread([&] {
        lattice::wire_v2::frame ack_f;
        ack_f.flags = lattice::wire_v2::kFlagIntern;
        ack_f.message = lattice::wire_v2::msg_ack{0, "scope:other", 0, lattice::pack_hlc(1735689600050ULL, 1)};
        transport->deliver_from_server(ack_f);

        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_stream_tx{
            "scope:mt", 1, lattice::pack_hlc(1735689600100ULL, 1), 777u,
            {make_note_insert(schema, remote_gid, lattice::pack_hlc(1735689600100ULL, 1), 777u,
                              "Remote", "streamed", {0.0f, 1.0f, 0.0f, 0.0f}, {3.0, 4.0, 3.0, 4.0})}};
        transport->deliver_from_server(f);
        transport_done.store(true);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    EXPECT_FALSE(transport_done.load()) << "inbound apply must wait for the foreign user transaction";
    EXPECT_EQ(transport->sent_frames.size(), sent_before) << "no UPLOAD_TX may leave while A's txn is open";

    // A rolls back: its outbox row vanishes; transport thread then proceeds.
    owner_db.db().rollback();
    transport_thread.join();

    EXPECT_TRUE(sync_err.empty()) << sync_err;
    EXPECT_TRUE(collect_upload_txs(*transport, sent_before).empty())
        << "rolled-back local write must never be uploaded";
    EXPECT_EQ(lattice::outbox_v2::count(owner_db.db()), 0);
    EXPECT_EQ(owner_db.scoped("scope:mt").count<IntSyncNote>(), 1u);  // remote row applied, not dropped
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM IntSyncNote WHERE title = 'Uncommitted'"), 0);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM IntSyncNote WHERE title = 'Remote'"), 1);
    auto rec = sync.get_scope_record("scope:mt");
    ASSERT_TRUE(rec.has_value());
    EXPECT_EQ(rec->watermark_seq, 1u);

    // A commits a new write: exactly one UPLOAD_TX is sent after commit.
    const size_t sent_before_commit = transport->sent_frames.size();
    owner_db.db().begin_transaction();
    owner_db.scoped("scope:mt").add(IntSyncNote{
        "Committed", "upload-me", pack_floats({0.0f, 0.0f, 1.0f, 0.0f}), {5.0, 6.0, 5.0, 6.0}
    });
    EXPECT_TRUE(collect_upload_txs(*transport, sent_before_commit).empty());
    owner_db.db().commit();
    const auto uploads = collect_upload_txs(*transport, sent_before_commit);
    ASSERT_EQ(uploads.size(), 1u);
    EXPECT_EQ(uploads[0].scope_key, "scope:mt");
}

TEST(SyncV2Integration, ConcurrentPublicApiVsInboundFramesNeverDeadlocks) {
    TempDir tmp("sync_v2_mt_lock_order");
    lattice::configuration cfg(tmp.file("lockorder.db"));
    cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    lattice::lattice_db owner_db(cfg);
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);

    auto schema = make_int_note_schema();
    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();
    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/v2";
    sync_cfg.client_id = "lock-order-client";
    sync_cfg.initial_scopes = {"scope:lo"};
    lattice::synchronizer_v2 sync(owner_db, schema, sync_cfg, std::move(transport_owner));
    std::atomic<int> errors{0};
    sync.set_on_error([&](const std::string&) { errors.fetch_add(1); });
    sync.connect();
    transport->deliver_from_server(make_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1)));
    ASSERT_TRUE(sync.is_ready());

    constexpr int kIters = 60;
    // Thread A: public APIs (subscribe/unsubscribe/refresh_auth/enqueue_local_tx/local writes + explicit txns).
    auto api_future = std::async(std::launch::async, [&] {
        for (int i = 0; i < kIters; ++i) {
            const std::string sk = "scope:burst-" + std::to_string(i % 5);
            sync.subscribe({sk});
            sync.refresh_auth(lattice::wire_v2::auth_mode::bearer, "tok-" + std::to_string(i));
            owner_db.db().begin_transaction();
            owner_db.scoped("scope:lo").add(IntSyncNote{
                "Local-" + std::to_string(i), "b", pack_floats({1.0f, 0.0f, 0.0f, 0.0f}), {1.0, 2.0, 1.0, 2.0}
            });
            if (i % 3 == 0) owner_db.db().rollback(); else owner_db.db().commit();
            sync.enqueue_local_tx("scope:lo", {make_note_insert(
                schema, l_uuid::generate(), lattice::pack_hlc(1735689600000ULL + 10 + i, 1), 1u,
                "Enq", "e", {0.0f, 0.0f, 0.0f, 1.0f}, {1.0, 2.0, 1.0, 2.0})});
            sync.unsubscribe({sk});
        }
    });
    // Thread B: transport delivering SUB_ACK / STREAM_TX / ACK concurrently.
    auto transport_future = std::async(std::launch::async, [&] {
        for (int i = 0; i < kIters; ++i) {
            {
                lattice::wire_v2::frame f;
                f.flags = lattice::wire_v2::kFlagIntern;
                lattice::wire_v2::msg_sub_ack ack;
                ack.scopes.push_back({"scope:burst-" + std::to_string(i % 5),
                                      lattice::wire_v2::sub_status::stream, 0, ""});
                f.message = std::move(ack);
                transport->deliver_from_server(f);
            }
            {
                lattice::wire_v2::frame f;
                f.flags = lattice::wire_v2::kFlagIntern;
                f.message = lattice::wire_v2::msg_stream_tx{
                    "scope:lo", static_cast<uint64_t>(i + 1),
                    lattice::pack_hlc(1735689601000ULL + i, 1), 555u,
                    {make_note_insert(schema, l_uuid::generate(), lattice::pack_hlc(1735689601000ULL + i, 1), 555u,
                                      "Remote", "r", {0.0f, 1.0f, 0.0f, 0.0f}, {3.0, 4.0, 3.0, 4.0})}};
                transport->deliver_from_server(f);
            }
            {
                lattice::wire_v2::frame f;
                f.flags = lattice::wire_v2::kFlagIntern;
                f.message = lattice::wire_v2::msg_ack{
                    static_cast<uint64_t>(i), "scope:lo", 0, lattice::pack_hlc(1735689602000ULL + i, 1)};
                transport->deliver_from_server(f);
            }
        }
    });

    ASSERT_EQ(api_future.wait_for(std::chrono::seconds(60)), std::future_status::ready)
        << "public API thread deadlocked against inbound frames";
    ASSERT_EQ(transport_future.wait_for(std::chrono::seconds(60)), std::future_status::ready)
        << "transport thread deadlocked against public APIs";
    api_future.get();
    transport_future.get();
    EXPECT_EQ(errors.load(), 0);
    EXPECT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM IntSyncNote WHERE title = 'Remote'"), kIters)
        << "every inbound STREAM_TX must apply (none dropped)";
    auto rec = sync.get_scope_record("scope:lo");
    ASSERT_TRUE(rec.has_value());
    EXPECT_EQ(rec->watermark_seq, static_cast<uint64_t>(kIters));
}

TEST(SyncV2Integration, ReservedColIdZeroScopeKeyInBootstrapScopeEnterAndUpdateColumns) {
    TempDir tmp("sync_v2_col0_scopekey");
    lattice::configuration cfg(tmp.file("col0.db"));
    lattice::lattice_db owner_db(cfg);
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);

    auto schema = make_int_note_schema();
    constexpr uint64_t kTidOff = 41;
    constexpr uint64_t kCidOff = 19;
    auto hello_ack = make_offset_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1), kTidOff, kCidOff);

    // 1. Unit-level verification of schema_intern_map reserving col_id == 0 <-> "scopeKey"
    auto mapped_schema = schema;
    mapped_schema.apply_server_map(std::get<lattice::wire_v2::msg_hello_ack>(hello_ack.message).tables);
    const uint64_t local_tid = mapped_schema.local_table_id("IntSyncNote");
    const uint64_t server_tid = mapped_schema.server_table_id_for_local(local_tid);
    ASSERT_EQ(server_tid, local_tid + kTidOff);
    EXPECT_EQ(mapped_schema.server_col_id_for_local(local_tid, 0), 0u);
    EXPECT_EQ(mapped_schema.local_col_id_for_server(server_tid, 0), 0u);
    EXPECT_EQ(mapped_schema.col_name_by_local_id(local_tid, 0), std::optional<std::string>{"scopeKey"});
    EXPECT_EQ(mapped_schema.col_name_by_server_id(server_tid, 0), std::optional<std::string>{"scopeKey"});

    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();
    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/v2";
    sync_cfg.client_id = "col0-client";
    sync_cfg.initial_scopes = {"scope:alpha"};

    lattice::synchronizer_v2 sync(owner_db, schema, sync_cfg, std::move(transport_owner));
    std::string sync_err;
    sync.set_on_error([&](const std::string& e) { sync_err = e; });
    sync.connect();
    transport->deliver_from_server(hello_ack);
    ASSERT_TRUE(sync.is_ready());

    const uint64_t title_scid = mapped_schema.server_col_id_for_local(
        local_tid, mapped_schema.local_col_id("IntSyncNote", "title"));
    const uint64_t body_scid = mapped_schema.server_col_id_for_local(
        local_tid, mapped_schema.local_col_id("IntSyncNote", "body"));
    const uint64_t emb_scid = mapped_schema.server_col_id_for_local(
        local_tid, mapped_schema.local_col_id("IntSyncNote", "embedding"));
    const uint64_t area_scid = mapped_schema.server_col_id_for_local(
        local_tid, mapped_schema.local_col_id("IntSyncNote", "area"));
    ASSERT_NE(title_scid, 0u);
    ASSERT_NE(emb_scid, 0u);

    // 2. BOOTSTRAP_CHUNK InsertObject WITH col_id == 0 ("scopeKey") must apply cleanly (zero duplicate scopeKey SQL error!)
    const l_uuid row1_gid = l_uuid::generate();
    const lattice::hlc_t t1 = lattice::pack_hlc(1735689600100ULL, 1);
    {
        lattice::wire_v2::instr_insert_object ins;
        ins.table_id = server_tid;
        ins.global_id = row1_gid;
        ins.insert_hlc = t1;
        ins.actor_hash = 42u;
        ins.columns = {
            {0u, lattice::wire_v2::wire_value(std::string("scope:alpha")), t1, 42u},
            {title_scid, lattice::wire_v2::wire_value(std::string("BootCol0")), t1, 42u},
            {body_scid, lattice::wire_v2::wire_value(std::string("hello")), t1, 42u},
            {emb_scid, lattice::wire_v2::wire_value(lattice::wire_v2::float32_vec{{1.0f, 0.0f, 0.0f, 0.0f}}), t1, 42u},
            {area_scid, lattice::wire_v2::wire_value(lattice::geo_bounds(1.0, 2.0, 3.0, 4.0)), t1, 42u},
        };
        lattice::wire_v2::frame fb, fc, fe;
        fb.flags = fc.flags = fe.flags = lattice::wire_v2::kFlagIntern;
        fb.message = lattice::wire_v2::msg_bootstrap_begin{"scope:alpha", 1, t1, 1};
        fc.message = lattice::wire_v2::msg_bootstrap_chunk{"scope:alpha", 0, {lattice::wire_v2::instruction{ins}}};
        fe.message = lattice::wire_v2::msg_bootstrap_end{"scope:alpha", 1};
        transport->deliver_from_server(fb);
        transport->deliver_from_server(fc);
        transport->deliver_from_server(fe);
    }
    EXPECT_TRUE(sync_err.empty()) << sync_err;
    EXPECT_EQ(owner_db.scoped("scope:alpha").count<IntSyncNote>(), 1u);

    // 3. ScopeEnter WITH col_id == 0 on BOTH a live row (row1 -> scope:beta) AND a new row (row2 -> scope:beta)
    const l_uuid row2_gid = l_uuid::generate();
    const lattice::hlc_t t2 = lattice::pack_hlc(1735689600200ULL, 1);
    {
        lattice::wire_v2::instr_scope_enter se_live;
        se_live.table_id = server_tid;
        se_live.global_id = row1_gid;
        se_live.enter_hlc = t2;
        se_live.actor_hash = 42u;
        se_live.columns = {
            {0u, lattice::wire_v2::wire_value(std::string("scope:beta")), t2, 42u},
            {title_scid, lattice::wire_v2::wire_value(std::string("MovedLive")), t2, 42u},
        };
        lattice::wire_v2::instr_scope_enter se_new;
        se_new.table_id = server_tid;
        se_new.global_id = row2_gid;
        se_new.enter_hlc = t2;
        se_new.actor_hash = 42u;
        se_new.columns = {
            {0u, lattice::wire_v2::wire_value(std::string("scope:beta")), t2, 42u},
            {title_scid, lattice::wire_v2::wire_value(std::string("EnteredNew")), t2, 42u},
            {body_scid, lattice::wire_v2::wire_value(std::string("world")), t2, 42u},
            {emb_scid, lattice::wire_v2::wire_value(lattice::wire_v2::float32_vec{{0.0f, 1.0f, 0.0f, 0.0f}}), t2, 42u},
            {area_scid, lattice::wire_v2::wire_value(lattice::geo_bounds(5.0, 6.0, 7.0, 8.0)), t2, 42u},
        };
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_stream_tx{
            "scope:beta", 1, t2, 42u,
            {lattice::wire_v2::instruction{se_live}, lattice::wire_v2::instruction{se_new}}};
        transport->deliver_from_server(f);
    }
    EXPECT_TRUE(sync_err.empty()) << sync_err;
    EXPECT_EQ(owner_db.scoped("scope:alpha").count<IntSyncNote>(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:beta").count<IntSyncNote>(), 2u);

    // 4. UpdateColumns with col_id == 0: newer HLC wins, stale HLC is rejected by LWW!
    const lattice::hlc_t t3 = lattice::pack_hlc(1735689600300ULL, 1);
    const lattice::hlc_t t_stale = lattice::pack_hlc(1735689600150ULL, 1);
    {
        lattice::wire_v2::instr_update_columns upd_win;
        upd_win.table_id = server_tid;
        upd_win.global_id = row1_gid;
        upd_win.columns = {{0u, lattice::wire_v2::wire_value(std::string("scope:gamma")), t3, 42u}};

        lattice::wire_v2::instr_update_columns upd_stale;
        upd_stale.table_id = server_tid;
        upd_stale.global_id = row1_gid;
        upd_stale.columns = {{0u, lattice::wire_v2::wire_value(std::string("scope:stale")), t_stale, 42u}};

        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_stream_tx{
            "scope:gamma", 1, t3, 42u,
            {lattice::wire_v2::instruction{upd_win}, lattice::wire_v2::instruction{upd_stale}}};
        transport->deliver_from_server(f);
    }
    EXPECT_TRUE(sync_err.empty()) << sync_err;
    EXPECT_EQ(owner_db.scoped("scope:gamma").count<IntSyncNote>(), 1u);
    EXPECT_EQ(owner_db.scoped("scope:stale").count<IntSyncNote>(), 0u);
    EXPECT_EQ(owner_db.scoped("scope:beta").count<IntSyncNote>(), 1u);
}

TEST(SyncV2Integration, HandleScopeRevokedBridgeCallbackAndLiveObserverInvalidation) {
    TempDir tmp("sync_v2_revoke_live");
    auto factory = std::make_shared<ScopedMockNetworkFactory>();
    factory->install(factory);

    const auto doc_schema = make_bridge_doc_schema();
    lattice::SchemaVector schemas = {doc_schema};

    lattice::swift_configuration owner_cfg;
    owner_cfg.path = tmp.file("revoke_live.db");
    owner_cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    auto* owner_ref = lattice::swift_lattice_ref::create(owner_cfg, schemas);
    ASSERT_NE(owner_ref, nullptr);

    // Distinct peer handle on the same SQLite file to verify header-ring wake row invalidation
    lattice::swift_configuration peer_cfg;
    peer_cfg.path = tmp.sibling_file("revoke_live.db");
    peer_cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    auto* peer_ref = lattice::swift_lattice_ref::create(peer_cfg, schemas);
    ASSERT_NE(peer_ref, nullptr);
    if (auto* notifier = lattice::instance_registry::instance().get_or_create_notifier(peer_cfg.path)) {
        notifier->stop_listening();
    }

    struct RevokedCapture {
        std::string scope_key;
        int32_t reason = -1;
        std::string message;
        int calls = 0;
    } revoked_cap;
    owner_ref->sync_v2_set_on_scope_revoked(
        &revoked_cap,
        [](void* ctx, const char* sk, int32_t reason, const char* msg) {
            auto* c = static_cast<RevokedCapture*>(ctx);
            c->scope_key = sk ? sk : "";
            c->reason = reason;
            c->message = msg ? msg : "";
            ++c->calls;
        },
        nullptr);

    struct ScopeStateCapture {
        std::string scope_key;
        int32_t status = -1;
        uint64_t watermark = 999;
        std::string message;
        int calls = 0;
    } state_cap;
    owner_ref->sync_v2_set_on_scope_state(
        &state_cap,
        [](void* ctx, const char* sk, int32_t st, uint64_t wm, const char* msg) {
            auto* c = static_cast<ScopeStateCapture*>(ctx);
            c->scope_key = sk ? sk : "";
            c->status = st;
            c->watermark = wm;
            c->message = msg ? msg : "";
            ++c->calls;
        },
        nullptr);

    lattice::swift_sync_v2_config v2_cfg;
    v2_cfg.wss_endpoint = "wss://sync.example.test/v2";
    v2_cfg.client_id = "revoke-bridge-client";
    ASSERT_TRUE(owner_ref->enable_sync_v2(v2_cfg));
    auto* transport = factory->last_transport;
    ASSERT_NE(transport, nullptr);
    auto schema = owner_ref->get()->build_sync_v2_schema_map();
    transport->deliver_from_server(make_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1)));
    ASSERT_TRUE(owner_ref->is_sync_v2_connected());

    // Populate scope:revoked and sibling scope:keep
    auto* doc_revoked = make_bridge_doc_ref(doc_schema.properties, "SecretDoc", {1.0f, 0.0f, 0.0f, 0.0f});
    auto* doc_keep = make_bridge_doc_ref(doc_schema.properties, "KeepDoc", {0.0f, 1.0f, 0.0f, 0.0f});
    lattice::cxx_error err;
    owner_ref->add_in_scope(*doc_revoked, "scope:revoked", err);
    ASSERT_TRUE(err.msg.empty()) << err.msg;
    owner_ref->add_in_scope(*doc_keep, "scope:keep", err);
    ASSERT_TRUE(err.msg.empty()) << err.msg;

    // Register scoped table observers on BOTH owner_ref and sibling peer_ref
    std::atomic<int> owner_revoked_obs{0};
    std::atomic<int> owner_keep_obs{0};
    std::atomic<int> peer_revoked_obs{0};
    std::atomic<int> peer_keep_obs{0};

    auto obs_cb = [](void* ctx, const char* const*, const int64_t*, const char* const*, size_t count) {
        if (count > 0) static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_relaxed);
    };
    const uint64_t t1 = owner_ref->add_scoped_table_observer("scope:revoked", "BridgeScopedDoc", &owner_revoked_obs, obs_cb, nullptr);
    const uint64_t t2 = owner_ref->add_scoped_table_observer("scope:keep", "BridgeScopedDoc", &owner_keep_obs, obs_cb, nullptr);
    const uint64_t t3 = peer_ref->add_scoped_table_observer("scope:revoked", "BridgeScopedDoc", &peer_revoked_obs, obs_cb, nullptr);
    const uint64_t t4 = peer_ref->add_scoped_table_observer("scope:keep", "BridgeScopedDoc", &peer_keep_obs, obs_cb, nullptr);

    // Advance peer cursor before revocation so we observe strictly the revocation wake row
    peer_ref->get()->handle_cross_process_notification();
    owner_revoked_obs.store(0);
    owner_keep_obs.store(0);
    peer_revoked_obs.store(0);
    peer_keep_obs.store(0);

    // Server sends live SCOPE_REVOKED for scope:revoked
    {
        lattice::wire_v2::frame f;
        f.flags = lattice::wire_v2::kFlagIntern;
        f.message = lattice::wire_v2::msg_scope_revoked{
            "scope:revoked",
            lattice::wire_v2::scope_revoked_reason::access_revoked,
            "access revoked live"};
        transport->deliver_from_server(f);
    }

    // 1. Bridge callbacks fired with exact payload
    EXPECT_EQ(revoked_cap.calls, 1);
    EXPECT_EQ(revoked_cap.scope_key, "scope:revoked");
    EXPECT_EQ(revoked_cap.reason, static_cast<int32_t>(lattice::wire_v2::scope_revoked_reason::access_revoked));
    EXPECT_EQ(revoked_cap.message, "access revoked live");

    EXPECT_EQ(state_cap.calls, 1);
    EXPECT_EQ(state_cap.scope_key, "scope:revoked");
    EXPECT_EQ(state_cap.status, static_cast<int32_t>(lattice::wire_v2::sub_status::denied_policy));
    EXPECT_EQ(state_cap.watermark, 0u);
    EXPECT_EQ(state_cap.message, "access revoked live");

    // 2. Local data & outbox purged for scope:revoked; scope:keep untouched
    EXPECT_EQ(scalar_int(owner_ref->get()->db(),
                         "SELECT COUNT(*) FROM BridgeScopedDoc WHERE scopeKey='scope:revoked'"), 0);
    EXPECT_EQ(scalar_int(owner_ref->get()->db(),
                         "SELECT COUNT(*) FROM BridgeScopedDoc WHERE scopeKey='scope:keep'"), 1);
    EXPECT_EQ(scalar_int(owner_ref->get()->db(),
                         "SELECT COUNT(*) FROM _lattice_sync_outbox_v2 WHERE scope_key='scope:revoked'"), 0);

    // 3. Same-process scoped observer for the revoked scope woke immediately
    EXPECT_GE(owner_revoked_obs.load(), 1);

    // 4. Compact header-ring wake row emitted in AuditLog and wakes sibling peer's scoped observer!
    EXPECT_GE(scalar_int(owner_ref->get()->db(),
                         "SELECT COUNT(*) FROM AuditLog WHERE tableName='BridgeScopedDoc' "
                         "AND operation='UPDATE' AND rowId=0 AND globalRowId='' AND isFromRemote=1"), 1);
    peer_ref->get()->handle_cross_process_notification();
    EXPECT_GE(peer_revoked_obs.load(), 1);
    EXPECT_EQ(scalar_int(peer_ref->get()->db(),
                         "SELECT COUNT(*) FROM BridgeScopedDoc WHERE scopeKey='scope:revoked'"), 0);

    owner_ref->remove_scoped_table_observer(t1);
    owner_ref->remove_scoped_table_observer(t2);
    peer_ref->remove_scoped_table_observer(t3);
    peer_ref->remove_scoped_table_observer(t4);
    delete doc_revoked;
    delete doc_keep;
    peer_ref->close();
    delete peer_ref;
    owner_ref->close();
    delete owner_ref;
}

TEST(SyncV2Integration, ConcurrentInboundMessagesDuringTeardownNeverRacesOrDeadlocks) {
    // Mirrors Swift WebsocketClient's generic_sync_transport lifecycle (in-flight trigger_on_message
    // gated by destroyed + condition_variable drain inside destroy_fn) while ~synchronizer_v2 runs.
    struct TeardownTransportCtx {
        std::mutex mu;
        std::condition_variable cv;
        bool destroyed = false;
        int in_flight = 0;
        lattice::transport_state st = lattice::transport_state::closed;
        lattice::generic_sync_transport* cxx = nullptr;

        void drain_and_destroy() {
            std::unique_lock<std::mutex> lk(mu);
            destroyed = true;
            st = lattice::transport_state::closed;
            cv.wait(lk, [&] { return in_flight == 0; });
        }

        bool with_cxx(const std::function<void(lattice::generic_sync_transport&)>& fn) {
            lattice::generic_sync_transport* ptr = nullptr;
            {
                std::lock_guard<std::mutex> lk(mu);
                if (destroyed || !cxx) return false;
                ++in_flight;
                ptr = cxx;
            }
            struct Guard {
                TeardownTransportCtx* self;
                ~Guard() {
                    std::lock_guard<std::mutex> lk(self->mu);
                    if (--self->in_flight == 0 && self->destroyed) {
                        self->cv.notify_all();
                    }
                }
            } guard{this};
            fn(*ptr);
            return true;
        }
    };

    TempDir tmp("sync_v2_teardown_race");
    lattice::configuration cfg(tmp.file("teardown.db"));
    cfg.local_history = lattice::local_history_config::bounded_header_ring(64);
    lattice::lattice_db owner_db(cfg);
    owner_db.ensure_vec0_table("IntSyncNote", "embedding", 4);
    auto schema = make_int_note_schema();

    // Pre-encode HELLO_ACK, SUB_ACK, EPHEMERAL_DELTA, and STREAM_TX frames
    lattice::wire_v2::encode_options enc_opts;
    enc_opts.use_intern = true;
    const auto hello_bytes = lattice::wire_v2::encode_frame(
        make_hello_ack(schema, lattice::pack_hlc(1735689600000ULL, 1)), enc_opts);

    std::vector<std::vector<uint8_t>> burst_frames;
    for (int i = 0; i < 16; ++i) {
        lattice::wire_v2::frame sub_f;
        sub_f.flags = lattice::wire_v2::kFlagIntern;
        sub_f.message = lattice::wire_v2::msg_sub_ack{
            {{"scope:burst-" + std::to_string(i), lattice::wire_v2::sub_status::stream, 7, ""}}};
        burst_frames.push_back(lattice::wire_v2::encode_frame(sub_f, enc_opts));

        lattice::wire_v2::frame eph_f;
        eph_f.flags = lattice::wire_v2::kFlagIntern;
        eph_f.message = lattice::wire_v2::msg_ephemeral_delta{
            "scope:burst-0", l_uuid::generate(), static_cast<uint64_t>(i + 1), {0x61, 0x62}};
        burst_frames.push_back(lattice::wire_v2::encode_frame(eph_f, enc_opts));
    }

    std::atomic<int> exceptions_caught{0};
    for (int iter = 0; iter < 30; ++iter) {
        auto ctx = std::make_shared<TeardownTransportCtx>();
        auto raw_ctx = new std::shared_ptr<TeardownTransportCtx>(ctx);
        auto transport = std::make_unique<lattice::generic_sync_transport>(
            raw_ctx,
            [](void* ud, const void*, const void*) {
                auto& c = **static_cast<std::shared_ptr<TeardownTransportCtx>*>(ud);
                std::lock_guard<std::mutex> lk(c.mu);
                c.st = lattice::transport_state::open;
            },
            [](void* ud) {
                auto& c = **static_cast<std::shared_ptr<TeardownTransportCtx>*>(ud);
                std::lock_guard<std::mutex> lk(c.mu);
                c.st = lattice::transport_state::closed;
            },
            [](void* ud) -> lattice::transport_state {
                auto& c = **static_cast<std::shared_ptr<TeardownTransportCtx>*>(ud);
                std::lock_guard<std::mutex> lk(c.mu);
                return c.st;
            },
            [](void*, const void*) {});
        ctx->cxx = transport.get();
        transport->set_destroy_callback([](void* ud) {
            auto* holder = static_cast<std::shared_ptr<TeardownTransportCtx>*>(ud);
            (*holder)->drain_and_destroy();
            delete holder;
        });

        lattice::sync_v2_config sync_cfg;
        sync_cfg.websocket_url = "wss://sync.example.test/v2";
        sync_cfg.client_id = "teardown-race-client";
        sync_cfg.initial_scopes = {"scope:burst-0"};
        auto sync = std::make_unique<lattice::synchronizer_v2>(
            owner_db, schema, sync_cfg, std::move(transport));
        sync->connect();

        // Deliver HELLO_ACK so synchronizer_v2 is ready
        ctx->with_cxx([&](lattice::generic_sync_transport& t) {
            t.trigger_on_open();
            t.trigger_on_message(lattice::transport_message::from_binary(hello_bytes));
        });
        ASSERT_TRUE(sync->is_ready());

        // Pump inbound frames from a background receive thread while main thread tears down sync
        std::atomic<bool> started{false};
        std::thread rx([&] {
            started.store(true, std::memory_order_release);
            try {
                for (int round = 0; round < 64; ++round) {
                    const auto& bytes = burst_frames[static_cast<size_t>(round) % burst_frames.size()];
                    const bool alive = ctx->with_cxx([&](lattice::generic_sync_transport& t) {
                        t.trigger_on_message(lattice::transport_message::from_binary(bytes));
                    });
                    if (!alive) break;
                }
            } catch (...) {
                exceptions_caught.fetch_add(1);
            }
        });

        while (!started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        // Tear down right in the middle of the inbound frame burst!
        sync.reset();
        rx.join();
    }
    EXPECT_EQ(exceptions_caught.load(), 0);
}

TEST(SyncV2Integration, MultiStatementExecuteDoesNotDeadlockWithExclusiveWriter) {
    // Regression test for AB-BA deadlock in database::execute(multi-statement, empty params)
    // vs. concurrent begin_exclusive_writer_transaction() + execute_statement() (e.g.
    // sync_v2_list_scopes -> ensure_sync_v2_tables racing handle_bootstrap_end).
    TempDir tmp("sync_v2_exec_exclusive_writer_race");
    lattice::database db(tmp.file("race.sqlite"));
    db.execute("CREATE TABLE IF NOT EXISTS kv (id INTEGER PRIMARY KEY, val TEXT);");

    std::atomic<bool> stop{false};
    std::atomic<int> errors{0};

    std::thread reader([&] {
        try {
            while (!stop.load(std::memory_order_acquire)) {
                lattice::ensure_sync_v2_tables(db);
            }
        } catch (...) {
            errors.fetch_add(1);
        }
    });

    for (int i = 0; i < 200; ++i) {
        db.begin_exclusive_writer_transaction();
        try {
            db.execute("INSERT OR REPLACE INTO kv (id, val) VALUES (?, ?)",
                       {static_cast<int64_t>(i % 8), std::string("v") + std::to_string(i)});
            db.end_exclusive_writer_transaction(true);
        } catch (...) {
            try { db.end_exclusive_writer_transaction(false); } catch (...) {}
            throw;
        }
    }
    stop.store(true, std::memory_order_release);
    reader.join();
    EXPECT_EQ(errors.load(), 0);
}

TEST(SyncV2Integration, SiblingSamePathHandlesCaptureAndUploadMutations) {
    // Regression test for multi-handle Sync v2 write capture (e.g. Swift
    // `LatticeThreadSafeReference.resolve()` opening a second `lattice_db`
    // on an off-main actor while the main handle owns `synchronizer_v2`).
    // Both pre-opened and post-opened same-path handles MUST adopt the active
    // `sync_v2_capture_bridge`, enqueue into `_lattice_sync_outbox_v2`, and
    // nudge `synchronizer_v2` to upload immediately; disabling Sync v2 must
    // detach every sibling handle cleanly.
    TempDir tmp("sync_v2_sibling_handles");
    const std::string db_path = tmp.file("shared_room.sqlite");

    auto factory = std::make_shared<ScopedMockNetworkFactory>();
    factory->install(factory);

    lattice::SwiftSchema msg_props;
    {
        lattice::property_descriptor body_p;
        body_p.name = "body";
        body_p.column_name = "body";
        body_p.type = lattice::column_type::text;
        body_p.kind = lattice::property_kind::primitive;
        msg_props["body"] = body_p;

        lattice::property_descriptor status_p;
        status_p.name = "status";
        status_p.column_name = "status";
        status_p.type = lattice::column_type::text;
        status_p.kind = lattice::property_kind::primitive;
        msg_props["status"] = status_p;
    }
    lattice::SchemaVector schemas;
    schemas.push_back({"SiblingMsg", msg_props, {}});

    lattice::swift_configuration cfg;
    cfg.path = db_path;

    // 1. Open owner handle + a pre-existing sibling handle BEFORE enable_sync_v2().
    auto* owner = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(owner, nullptr);
    auto* pre_sibling = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(pre_sibling, nullptr);

    lattice::swift_sync_v2_config v2_cfg;
    v2_cfg.wss_endpoint = "wss://sync.example.test/v2";
    v2_cfg.client_id = "sibling-capture-client";
    ASSERT_TRUE(owner->enable_sync_v2(v2_cfg));
    ASSERT_NE(factory->last_transport, nullptr);
    auto* transport = factory->last_transport;

    auto local_schema = owner->get()->build_sync_v2_schema_map();
    auto server_schema = local_schema;
    auto hello_ack = make_offset_hello_ack(local_schema, lattice::pack_hlc(1735689600000ULL, 1), 100, 50);
    server_schema.apply_server_map(std::get<lattice::wire_v2::msg_hello_ack>(hello_ack.message).tables);
    transport->deliver_from_server(hello_ack);
    ASSERT_TRUE(owner->is_sync_v2_connected());

    // 2. Open a post-enable sibling handle AFTER enable_sync_v2() (TurnRunner pattern).
    auto* post_sibling = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(post_sibling, nullptr);
    EXPECT_TRUE(pre_sibling->get()->is_sync_v2_capture_enabled());
    EXPECT_TRUE(post_sibling->get()->is_sync_v2_capture_enabled());

    auto make_msg = [&](const std::string& body, const std::string& status) {
        lattice::swift_dynamic_object sdo;
        sdo.table_name = "SiblingMsg";
        sdo.properties = msg_props;
        sdo.values["body"] = body;
        sdo.values["status"] = status;
        return lattice::dynamic_object_ref::wrap(std::make_shared<lattice::dynamic_object>(sdo));
    };

    // 3. Insert from pre-opened sibling handle -> must upload immediately!
    size_t sent_cursor = transport->sent_frames.size();
    auto* pre_msg = make_msg("hello-from-pre-sibling", "streaming");
    lattice::cxx_error err;
    pre_sibling->add_in_scope(*pre_msg, "room:test-1", err);
    ASSERT_TRUE(err.msg.empty()) << err.msg;
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_EQ(uploads.size(), 1u);
        EXPECT_EQ(uploads[0].scope_key, "room:test-1");
        const auto local_instrs = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(local_instrs.size(), 1u);
        EXPECT_EQ(local_instrs[0].opcode(), lattice::wire_v2::instr_opcode::insert_object);
    }

    // 4. Insert + update from post-opened sibling handle on a background thread -> must upload!
    sent_cursor = transport->sent_frames.size();
    std::string worker_err;
    std::thread worker([&] {
        auto* post_msg = make_msg("hello-from-turn-runner", "streaming");
        lattice::cxx_error werr;
        post_sibling->add_in_scope(*post_msg, "room:test-1", werr);
        if (!werr.msg.empty()) {
            worker_err = werr.msg;
        } else {
            post_msg->set_string("status", "done");
        }
        delete post_msg;
    });
    worker.join();
    ASSERT_TRUE(worker_err.empty()) << worker_err;
    {
        const auto uploads = collect_upload_txs(*transport, sent_cursor);
        ASSERT_GE(uploads.size(), 2u);
        EXPECT_EQ(uploads[0].scope_key, "room:test-1");
        const auto i0 = server_schema.remap_to_local(uploads[0].instructions);
        ASSERT_EQ(i0.size(), 1u);
        EXPECT_EQ(i0[0].opcode(), lattice::wire_v2::instr_opcode::insert_object);

        const auto i1 = server_schema.remap_to_local(uploads[1].instructions);
        ASSERT_EQ(i1.size(), 1u);
        EXPECT_EQ(i1[0].opcode(), lattice::wire_v2::instr_opcode::update_columns);
    }

    // 5. Disable Sync v2 on owner -> both sibling handles detach cleanly.
    owner->disable_sync_v2();
    EXPECT_FALSE(pre_sibling->get()->is_sync_v2_capture_enabled());
    EXPECT_FALSE(post_sibling->get()->is_sync_v2_capture_enabled());

    delete pre_msg;
    delete post_sibling;
    delete pre_sibling;
    delete owner;
}

TEST(SyncV2Integration, PartialSchemaSkipsUnknownServerTablesLinksUnionsAndColumns) {
    // Regression test for partial web observer schemas (e.g. @jsflax/lattice
    // observing only ToolEvent in a room scope while the server streams full
    // room models, link tables like _ChatMessage_ToolEvent_tools and
    // _AgentAction_Agent_agent, @Union tables like _RoutingSignal, geo lists,
    // and forward-compatible extra columns). Unknown server table_ids and
    // col_ids MUST be skipped gracefully when ids_are_server_ids == true so a
    // batch never rolls back, while ids_are_server_ids == false keeps throwing.
    TempDir tmp("sync_v2_partial_schema");
    const std::string db_path = tmp.file("partial_observer.sqlite");

    lattice::SwiftSchema tool_event_props;
    {
        lattice::property_descriptor name_p;
        name_p.name = "name";
        name_p.column_name = "name";
        name_p.type = lattice::column_type::text;
        name_p.kind = lattice::property_kind::primitive;
        tool_event_props["name"] = name_p;

        lattice::property_descriptor status_p;
        status_p.name = "status";
        status_p.column_name = "status";
        status_p.type = lattice::column_type::text;
        status_p.kind = lattice::property_kind::primitive;
        tool_event_props["status"] = status_p;
    }
    lattice::SchemaVector schemas;
    schemas.push_back({"ToolEvent", tool_event_props, {}});

    lattice::swift_configuration cfg;
    cfg.path = db_path;
    cfg.local_history = lattice::local_history_config::none();

    auto* owner = lattice::swift_lattice_ref::create(cfg, schemas);
    ASSERT_NE(owner, nullptr);

    // Also create a registered virtual link table to test unknown server rhs_type_id.
    owner->get()->db().execute(
        "CREATE TABLE IF NOT EXISTS \"_ToolEvent_vlink\" ("
        "globalId TEXT NOT NULL DEFAULT (lower(hex(randomblob(16)))), "
        "lhs TEXT NOT NULL, "
        "rhs TEXT NOT NULL, "
        "rhs_type TEXT NOT NULL, "
        "ord TEXT DEFAULT '', "
        "scopeKey TEXT NOT NULL DEFAULT '', "
        "PRIMARY KEY(lhs, rhs_type, rhs))");

    auto local_schema = owner->get()->build_sync_v2_schema_map();
    {
        lattice::sync_v2_table_schema vlink;
        vlink.name = "_ToolEvent_vlink";
        vlink.kind = lattice::wire_v2::table_kind::link_list;
        vlink.lhs_table = "ToolEvent";
        vlink.is_virtual = true;
        local_schema.register_table(std::move(vlink));
    }

    auto transport_owner = std::make_unique<MockSyncV2Transport>();
    auto* transport = transport_owner.get();

    lattice::sync_v2_config sync_cfg;
    sync_cfg.websocket_url = "wss://sync.example.test/embed/sync/v2";
    sync_cfg.client_id = "partial-web-observer";
    sync_cfg.initial_scopes = {"room:copilot-42"};

    lattice::synchronizer_v2 sync(*owner->get(), local_schema, sync_cfg, std::move(transport_owner));

    std::vector<std::string> errors;
    sync.set_on_error([&](const std::string& err) { errors.push_back(err); });

    bool bootstrap_done = false;
    uint64_t bootstrap_wm = 0;
    size_t bootstrap_applied = 0;
    sync.set_on_bootstrap_complete([&](const std::string& sk, uint64_t wm, size_t cnt) {
        if (sk == "room:copilot-42") {
            bootstrap_done = true;
            bootstrap_wm = wm;
            bootstrap_applied = cnt;
        }
    });

    std::vector<std::pair<uint64_t, size_t>> stream_events;
    sync.set_on_stream_tx([&](const std::string& sk, uint64_t seq, size_t cnt) {
        if (sk == "room:copilot-42") {
            stream_events.emplace_back(seq, cnt);
        }
    });

    sync.connect();

    // Server HELLO_ACK publishes a superset schema with server-assigned IDs.
    constexpr uint64_t kSrvToolEvent = 10;
    constexpr uint64_t kSrvColName = 101;
    constexpr uint64_t kSrvColStatus = 102;
    constexpr uint64_t kSrvColExtraKnownToServer = 199;
    constexpr uint64_t kSrvColUnlisted = 777;
    constexpr uint64_t kSrvVLink = 15;
    constexpr uint64_t kSrvUnknownModel = 20;
    constexpr uint64_t kSrvLinkList = 30;      // _ChatMessage_ToolEvent_tools
    constexpr uint64_t kSrvLinkToOne = 31;     // _AgentAction_Agent_agent
    constexpr uint64_t kSrvUnionTable = 40;    // _RoutingSignal
    constexpr uint64_t kSrvGeoTable = 50;      // _UnknownGeo
    constexpr uint64_t kSrvTotallyUnmapped = 999;

    const lattice::hlc_t base_hlc = lattice::pack_hlc(1735689600000ULL, 1);
    const uint32_t srv_actor = 0x11223344u;

    {
        using namespace lattice::wire_v2;
        msg_hello_ack ack;
        ack.server_hlc = base_hlc;
        ack.negotiated_flags = kCapIntern | kCapEphemeral;
        ack.max_frame_bytes = static_cast<uint32_t>(kMaxUncompressedFrameBytes);
        ack.tables = {
            {kSrvToolEvent, "ToolEvent", table_kind::model, {
                {kSrvColName, "name"},
                {kSrvColStatus, "status"},
                {kSrvColExtraKnownToServer, "serverOnlyPayload"},
            }},
            {kSrvVLink, "_ToolEvent_vlink", table_kind::link_list, {}},
            {kSrvUnknownModel, "RoomSecretAudit", table_kind::model, {
                {1, "secret"},
            }},
            {kSrvLinkList, "_ChatMessage_ToolEvent_tools", table_kind::link_list, {}},
            {kSrvLinkToOne, "_AgentAction_Agent_agent", table_kind::link_to_one, {}},
            {kSrvUnionTable, "_RoutingSignal", table_kind::union_table, {
                {1, "reason"},
            }},
            {kSrvGeoTable, "_UnknownGeo", table_kind::geo_list, {}},
        };
        frame f;
        f.flags = kFlagIntern;
        f.req_id = 1;
        f.message = std::move(ack);
        transport->deliver_from_server(f);
    }
    ASSERT_TRUE(sync.is_ready());
    ASSERT_TRUE(errors.empty());

    const l_uuid te1_gid = l_uuid::generate();
    const l_uuid te2_gid = l_uuid::generate();
    const l_uuid te3_gid = l_uuid::generate();
    const l_uuid unknown_obj_gid = l_uuid::generate();
    const l_uuid link_row_gid = l_uuid::generate();
    const l_uuid union_row_gid = l_uuid::generate();

    // 1. BOOTSTRAP_BEGIN + BOOTSTRAP_CHUNK + BOOTSTRAP_END mixing unknown
    //    models, link tables, union tables, geo lists, unknown rhs_type_id,
    //    and unknown columns alongside registered ToolEvent inserts.
    {
        using namespace lattice::wire_v2;
        frame f;
        f.flags = kFlagIntern;
        f.message = msg_bootstrap_begin{"room:copilot-42", 5, base_hlc + 10, 15};
        transport->deliver_from_server(f);
    }
    {
        using namespace lattice::wire_v2;
        msg_bootstrap_chunk chunk;
        chunk.scope_key = "room:copilot-42";
        chunk.chunk_index = 0;

        // Unregistered model insert / update / erase / scope_exit
        chunk.instructions.push_back(instruction{instr_insert_object{
            kSrvUnknownModel, unknown_obj_gid, base_hlc + 11, srv_actor,
            {{1, wire_value(std::string("server-secret")), base_hlc + 11, srv_actor}}
        }});
        chunk.instructions.push_back(instruction{instr_update_columns{
            kSrvUnknownModel, unknown_obj_gid,
            {{1, wire_value(std::string("updated-secret")), base_hlc + 12, srv_actor}}
        }});
        chunk.instructions.push_back(instruction{instr_erase_object{
            kSrvUnknownModel, unknown_obj_gid, base_hlc + 13, srv_actor
        }});
        chunk.instructions.push_back(instruction{instr_scope_exit{
            kSrvUnknownModel, unknown_obj_gid, "", base_hlc + 14, srv_actor
        }});

        // Unregistered link tables: set_link, link_list_insert, link_list_move, link_list_erase
        chunk.instructions.push_back(instruction{instr_set_link{
            kSrvLinkToOne, unknown_obj_gid, te1_gid, kSrvUnknownModel, base_hlc + 15, srv_actor
        }});
        chunk.instructions.push_back(instruction{instr_link_list_insert{
            kSrvLinkList, link_row_gid, unknown_obj_gid, te1_gid, 0, "a0", base_hlc + 16, srv_actor
        }});
        chunk.instructions.push_back(instruction{instr_link_list_move{
            kSrvLinkList, link_row_gid, unknown_obj_gid, "a1", base_hlc + 17, srv_actor
        }});
        chunk.instructions.push_back(instruction{instr_link_list_erase{
            kSrvLinkList, link_row_gid, unknown_obj_gid, base_hlc + 18, srv_actor
        }});

        // Registered virtual link table pointing at an UNREGISTERED server rhs_type_id
        // (both link_list_insert and set_link must skip cleanly without violating rhs_type NOT NULL)
        chunk.instructions.push_back(instruction{instr_link_list_insert{
            kSrvVLink, l_uuid::generate(), te1_gid, unknown_obj_gid, kSrvUnknownModel, "b0", base_hlc + 19, srv_actor
        }});
        chunk.instructions.push_back(instruction{instr_set_link{
            kSrvVLink, te1_gid, unknown_obj_gid, kSrvUnknownModel, base_hlc + 19, srv_actor
        }});

        // Unregistered @Union table & geo list & totally unmapped table_id
        chunk.instructions.push_back(instruction{instr_union_upsert{
            kSrvUnionTable, union_row_gid, "handoff",
            base_hlc + 20, srv_actor,
            {{1, wire_value(std::string("route-to-worker")), base_hlc + 20, srv_actor}}
        }});
        chunk.instructions.push_back(instruction{instr_geo_list_replace{
            kSrvGeoTable, unknown_obj_gid, base_hlc + 21, srv_actor,
            {lattice::geo_bounds(1.0, 2.0, 3.0, 4.0)}
        }});
        chunk.instructions.push_back(instruction{instr_insert_object{
            kSrvTotallyUnmapped, l_uuid::generate(), base_hlc + 22, srv_actor, {}
        }});

        // Registered ToolEvent #1 with known cols + unknown server columns
        chunk.instructions.push_back(instruction{instr_insert_object{
            kSrvToolEvent, te1_gid, base_hlc + 23, srv_actor,
            {
                {kSrvColName, wire_value(std::string("read_settings")), base_hlc + 23, srv_actor},
                {kSrvColStatus, wire_value(std::string("running")), base_hlc + 23, srv_actor},
                {kSrvColExtraKnownToServer, wire_value(std::string("drop-me")), base_hlc + 23, srv_actor},
                {kSrvColUnlisted, wire_value(int64_t{42}), base_hlc + 23, srv_actor},
            }
        }});

        // Registered ToolEvent #2 via scope_enter carrying unknown server col + unregistered link sub-instruction
        instr_scope_enter te2_enter;
        te2_enter.table_id = kSrvToolEvent;
        te2_enter.global_id = te2_gid;
        te2_enter.enter_hlc = base_hlc + 24;
        te2_enter.actor_hash = srv_actor;
        te2_enter.columns = {
            {kSrvColName, wire_value(std::string("prepare_settings_change")), base_hlc + 24, srv_actor},
            {kSrvColStatus, wire_value(std::string("pending")), base_hlc + 24, srv_actor},
            {kSrvColExtraKnownToServer, wire_value(std::string("extra-ignored")), base_hlc + 24, srv_actor},
        };
        te2_enter.sub_instructions.push_back(instruction{instr_link_list_insert{
            kSrvLinkList, l_uuid::generate(), unknown_obj_gid, te2_gid, 0, "a2", base_hlc + 24, srv_actor
        }});
        chunk.instructions.push_back(instruction{std::move(te2_enter)});

        // Unregistered parent scope_enter whose sub_instructions carry an unregistered union
        instr_scope_enter unknown_enter;
        unknown_enter.table_id = kSrvUnknownModel;
        unknown_enter.global_id = l_uuid::generate();
        unknown_enter.enter_hlc = base_hlc + 25;
        unknown_enter.actor_hash = srv_actor;
        unknown_enter.sub_instructions.push_back(instruction{instr_union_upsert{
            kSrvUnionTable, l_uuid::generate(), "done", base_hlc + 25, srv_actor, {}
        }});
        chunk.instructions.push_back(instruction{std::move(unknown_enter)});

        frame f;
        f.flags = kFlagIntern;
        f.message = std::move(chunk);
        transport->deliver_from_server(f);
    }
    {
        using namespace lattice::wire_v2;
        frame f;
        f.flags = kFlagIntern;
        f.message = msg_bootstrap_end{"room:copilot-42", 5};
        transport->deliver_from_server(f);
    }

    EXPECT_TRUE(errors.empty()) << (errors.empty() ? "" : errors[0]);
    EXPECT_TRUE(bootstrap_done);
    EXPECT_EQ(bootstrap_wm, 5u);
    EXPECT_EQ(bootstrap_applied, 2u);
    {
        auto rec = sync.get_scope_record("room:copilot-42");
        ASSERT_TRUE(rec.has_value());
        EXPECT_EQ(rec->state, lattice::scope_state::active);
        EXPECT_EQ(rec->watermark_seq, 5u);
    }
    EXPECT_EQ(scalar_int(owner->get()->db(), "SELECT COUNT(*) FROM ToolEvent WHERE scopeKey = 'room:copilot-42'"), 2);
    EXPECT_EQ(scalar_int(owner->get()->db(), "SELECT COUNT(*) FROM \"_ToolEvent_vlink\""), 0);
    {
        auto rows = owner->get()->db().query(
            "SELECT name, status FROM ToolEvent WHERE globalId = ?", {te1_gid.to_string()});
        ASSERT_EQ(rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(rows[0].at("name")), "read_settings");
        EXPECT_EQ(std::get<std::string>(rows[0].at("status")), "running");
    }

    // 2. STREAM_TX (seq=6) mixing unknown tables/links/unions/columns with
    //    ToolEvent update + new ToolEvent insert.
    {
        using namespace lattice::wire_v2;
        msg_stream_tx stx;
        stx.scope_key = "room:copilot-42";
        stx.scope_seq = 6;
        stx.tx_hlc = base_hlc + 100;
        stx.origin_actor = srv_actor;
        stx.instructions = {
            instruction{instr_insert_object{
                kSrvUnknownModel, l_uuid::generate(), base_hlc + 101, srv_actor, {}
            }},
            instruction{instr_set_link{
                kSrvLinkToOne, unknown_obj_gid, te1_gid, 0, base_hlc + 102, srv_actor
            }},
            instruction{instr_link_list_insert{
                kSrvLinkList, l_uuid::generate(), unknown_obj_gid, te3_gid, 0, "z0", base_hlc + 103, srv_actor
            }},
            instruction{instr_union_upsert{
                kSrvUnionTable, l_uuid::generate(), "consult",
                base_hlc + 104, srv_actor,
                {{1, wire_value(std::string("ping")), base_hlc + 104, srv_actor}}
            }},
            instruction{instr_update_columns{
                kSrvToolEvent, te1_gid,
                {
                    {kSrvColExtraKnownToServer, wire_value(std::string("ignored-update")), base_hlc + 105, srv_actor},
                    {kSrvColStatus, wire_value(std::string("ok")), base_hlc + 105, srv_actor},
                }
            }},
            // Live-row LWW merge via insert_object with unknown + known column
            instruction{instr_insert_object{
                kSrvToolEvent, te2_gid, base_hlc + 106, srv_actor,
                {
                    {kSrvColUnlisted, wire_value(std::string("skip-live-merge")), base_hlc + 106, srv_actor},
                    {kSrvColStatus, wire_value(std::string("ok")), base_hlc + 106, srv_actor},
                }
            }},
            // Fresh ToolEvent #3 insert with unknown column
            instruction{instr_insert_object{
                kSrvToolEvent, te3_gid, base_hlc + 107, srv_actor,
                {
                    {kSrvColName, wire_value(std::string("complete_settings_turn")), base_hlc + 107, srv_actor},
                    {kSrvColStatus, wire_value(std::string("ok")), base_hlc + 107, srv_actor},
                    {kSrvColExtraKnownToServer, wire_value(std::string("ignored-new")), base_hlc + 107, srv_actor},
                }
            }},
        };
        frame f;
        f.flags = kFlagIntern;
        f.message = std::move(stx);
        transport->deliver_from_server(f);
    }

    EXPECT_TRUE(errors.empty()) << (errors.empty() ? "" : errors[0]);
    ASSERT_EQ(stream_events.size(), 1u);
    EXPECT_EQ(stream_events[0].first, 6u);
    EXPECT_EQ(stream_events[0].second, 3u);
    {
        auto rec = sync.get_scope_record("room:copilot-42");
        ASSERT_TRUE(rec.has_value());
        EXPECT_EQ(rec->watermark_seq, 6u);
    }
    EXPECT_EQ(scalar_int(owner->get()->db(), "SELECT COUNT(*) FROM ToolEvent WHERE scopeKey = 'room:copilot-42'"), 3);
    EXPECT_EQ(scalar_int(owner->get()->db(), "SELECT COUNT(*) FROM ToolEvent WHERE status = 'ok'"), 3);

    // 3. STREAM_TX (seq=7) containing ONLY an unknown-column update on a known row:
    //    must succeed cleanly as a 0-change no-op and advance watermark.
    {
        using namespace lattice::wire_v2;
        msg_stream_tx stx;
        stx.scope_key = "room:copilot-42";
        stx.scope_seq = 7;
        stx.tx_hlc = base_hlc + 200;
        stx.origin_actor = srv_actor;
        stx.instructions = {
            instruction{instr_update_columns{
                kSrvToolEvent, te1_gid,
                {{kSrvColExtraKnownToServer, wire_value(std::string("only-unknown")), base_hlc + 201, srv_actor}}
            }},
        };
        frame f;
        f.flags = kFlagIntern;
        f.message = std::move(stx);
        transport->deliver_from_server(f);
    }
    EXPECT_TRUE(errors.empty()) << (errors.empty() ? "" : errors[0]);
    ASSERT_EQ(stream_events.size(), 2u);
    EXPECT_EQ(stream_events[1].first, 7u);
    EXPECT_EQ(stream_events[1].second, 0u);
    EXPECT_EQ(sync.get_scope_record("room:copilot-42")->watermark_seq, 7u);

    // 4. Local-ID apply (ids_are_server_ids == false) MUST still fail loudly with wire_error.
    {
        using namespace lattice::wire_v2;
        const instruction bad_local_table{instr_insert_object{
            999999u, l_uuid::generate(), base_hlc + 300, srv_actor, {}
        }};
        EXPECT_THROW(
            lattice::sync_v2_applier::apply_instruction(
                owner->get()->db(), local_schema, "room:copilot-42", bad_local_table, false),
            wire_error);

        const uint64_t local_te_tid = local_schema.local_table_id("ToolEvent");
        const instruction bad_local_col{instr_insert_object{
            local_te_tid, l_uuid::generate(), base_hlc + 301, srv_actor,
            {{999999u, wire_value(std::string("nope")), base_hlc + 301, srv_actor}}
        }};
        EXPECT_THROW(
            lattice::sync_v2_applier::apply_instruction(
                owner->get()->db(), local_schema, "room:copilot-42", bad_local_col, false),
            wire_error);
    }

    delete owner;
}

}  // namespace
