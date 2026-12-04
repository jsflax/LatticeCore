#include <gtest/gtest.h>

#include <LatticeCore.hpp>
#include <lattice.hpp>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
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
    // Queue a pending outbox row for scope:secret (by disconnecting briefly or direct outbox enqueue)
    lattice::outbox_v2::enqueue(
        owner_db.db(), "scope:secret", lattice::pack_hlc(1735689600500ULL, 1),
        {make_note_insert(schema, l_uuid::generate(), lattice::pack_hlc(1735689600500ULL, 1),
                          1u, "Queued", "queued_secret", {1.0f, 0.0f, 0.0f, 0.0f}, {1.0, 2.0, 1.0, 2.0})});
    ASSERT_EQ(scalar_int(owner_db.db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2 WHERE scope_key='scope:secret'"), 1);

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

}  // namespace
