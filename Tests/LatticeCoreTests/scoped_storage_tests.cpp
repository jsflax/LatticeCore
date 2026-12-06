#ifndef SQLITE_CORE
#define SQLITE_CORE 1
#endif

#include "TestHelpers.hpp"
#include <lattice.hpp>
#include <error.hpp>
#include <lattice/sync_storage.hpp>
#include <algorithm>
#include <cstring>
#include <type_traits>

// ============================================================================
// Models for Epoch 10 Scoped Storage Tests
// ============================================================================

struct ScopedDoc {
    std::string doc_key;
    std::string title;
    std::string body;
    std::vector<uint8_t> embedding;
    lattice::geo_bounds location;
    std::vector<lattice::geo_bounds> zones;
};
LATTICE_SCHEMA(ScopedDoc, doc_key, title, body, embedding, location, zones);

struct ScopedChild {
    std::string label;
};
LATTICE_SCHEMA(ScopedChild, label);

struct ScopedParent {
    std::string name;
    ScopedChild* favorite;
    std::vector<ScopedChild*> children;
};
LATTICE_SCHEMA(ScopedParent, name, favorite, children);

namespace {

struct ScopedUniqueAgentTag {};

lattice::model_schema make_scoped_unique_agent_schema() {
    lattice::model_schema schema;
    schema.table_name = "ScopedUniqueAgent";

    lattice::property_descriptor agent_id;
    agent_id.name = "agentId";
    agent_id.type = lattice::column_type::text;
    agent_id.kind = lattice::property_kind::primitive;
    agent_id.nullable = false;
    agent_id.is_unique = true;

    lattice::property_descriptor display_name;
    display_name.name = "displayName";
    display_name.type = lattice::column_type::text;
    display_name.kind = lattice::property_kind::primitive;
    display_name.nullable = false;

    schema.properties = {agent_id, display_name};
    return schema;
}

void ensure_scoped_unique_agent_registered() {
    static bool registered = []() {
        lattice::schema_registry::instance().register_model(
            typeid(ScopedUniqueAgentTag), make_scoped_unique_agent_schema());
        return true;
    }();
    (void)registered;
}

std::vector<std::string> index_columns(lattice::database& db, const std::string& index_name) {
    auto rows = db.query("PRAGMA main.index_info(\"" + index_name + "\")");
    std::vector<std::string> cols;
    cols.reserve(rows.size());
    for (const auto& r : rows) {
        auto it = r.find("name");
        if (it != r.end() && std::holds_alternative<std::string>(it->second)) {
            cols.push_back(std::get<std::string>(it->second));
        }
    }
    return cols;
}

int64_t scalar_count(lattice::database& db, const std::string& sql,
                     const std::vector<lattice::column_value_t>& params = {}) {
    auto rows = db.query(sql, params);
    if (rows.empty() || rows[0].empty()) return 0;
    return std::get<int64_t>(rows[0].begin()->second);
}

// Helper to install literal Epoch 9 writer guard triggers on a raw SQLite DB
// to faithfully simulate a LatticeCore 3.1.3 store prior to Epoch 10 upgrade.
void install_epoch9_guards(lattice::database& raw, const std::vector<std::string>& tables) {
    for (const auto& table : tables) {
        for (const std::string op : {"INSERT", "UPDATE", "DELETE"}) {
            const std::string name = "_lattice_writer_v9_" + table + "_" + op;
            raw.execute(
                "CREATE TRIGGER " + lattice::detail::sync_storage_quote(name) +
                " BEFORE " + op + " ON " + lattice::detail::sync_storage_quote(table) +
                " BEGIN SELECT CASE WHEN lattice_storage_writer_epoch() != 9 "
                "THEN RAISE(ABORT,'Lattice writer storage epoch mismatch') END; END");
        }
    }
}

void register_epoch_function(sqlite3* handle, int epoch) {
    ASSERT_EQ(sqlite3_create_function_v2(
        handle, "lattice_storage_writer_epoch", 0,
        SQLITE_UTF8 | SQLITE_DETERMINISTIC | SQLITE_INNOCUOUS,
        reinterpret_cast<void*>(static_cast<intptr_t>(epoch)),
        [](sqlite3_context* ctx, int, sqlite3_value**) {
            const int value = static_cast<int>(reinterpret_cast<intptr_t>(sqlite3_user_data(ctx)));
            sqlite3_result_int(ctx, value);
        }, nullptr, nullptr, nullptr), SQLITE_OK);
}

void register_sync_disabled_zero(sqlite3* handle) {
    ASSERT_EQ(sqlite3_create_function(
        handle, "sync_disabled", 0, SQLITE_UTF8, nullptr,
        [](sqlite3_context* ctx, int, sqlite3_value**) {
            sqlite3_result_int(ctx, 0);
        }, nullptr, nullptr), SQLITE_OK);
}

}  // namespace

// ============================================================================
// 1. Storage Epoch 10, Capability Guards & Sync v2 Metadata Tables
// ============================================================================

TEST(ScopedStorage, Epoch10GuardsAndV2MetadataTables) {
    ensure_scoped_unique_agent_registered();
    EXPECT_EQ(lattice::lattice_db::schema_format_epoch(), 10);
    EXPECT_EQ(lattice::detail::sync_storage_writer_epoch, 10);

    TempDB tmp{"epoch10_meta"};
    lattice::lattice_db db{lattice::configuration(tmp.str())};

    // Sync v2 metadata tables exist with exact column contracts
    auto scopes_cols = db.db().get_table_info("_lattice_scopes");
    EXPECT_TRUE(scopes_cols.contains("scope_key"));
    EXPECT_TRUE(scopes_cols.contains("watermark_seq"));
    EXPECT_TRUE(scopes_cols.contains("state"));
    EXPECT_TRUE(scopes_cols.contains("last_accessed_at"));
    EXPECT_TRUE(scopes_cols.contains("pinned"));

    auto hlc_cols = db.db().get_table_info("_lattice_hlc_meta");
    EXPECT_TRUE(hlc_cols.contains("table_name"));
    EXPECT_TRUE(hlc_cols.contains("global_id"));
    EXPECT_TRUE(hlc_cols.contains("deleted_hlc"));
    EXPECT_TRUE(hlc_cols.contains("col_hlcs"));
    auto hlc_sql = db.db().query(
        "SELECT sql FROM main.sqlite_schema WHERE type='table' AND name='_lattice_hlc_meta'");
    ASSERT_EQ(hlc_sql.size(), 1u);
    EXPECT_NE(std::get<std::string>(hlc_sql[0].at("sql")).find("WITHOUT ROWID"), std::string::npos);

    auto outbox_cols = db.db().get_table_info("_lattice_sync_outbox_v2");
    EXPECT_TRUE(outbox_cols.contains("tx_id"));
    EXPECT_TRUE(outbox_cols.contains("scope_key"));
    EXPECT_TRUE(outbox_cols.contains("hlc"));
    EXPECT_TRUE(outbox_cols.contains("instructions_blob"));
    EXPECT_TRUE(outbox_cols.contains("in_flight"));

    // _lattice_writer_v10_* guards exist on model, metadata, and control tables
    for (const std::string tbl : {"ScopedDoc", "ScopedUniqueAgent", "_SyncControl",
                                  "_lattice_scopes", "_lattice_hlc_meta", "_lattice_sync_outbox_v2"}) {
        EXPECT_EQ(scalar_count(db.db(),
            "SELECT COUNT(*) FROM main.sqlite_schema WHERE type='trigger' "
            "AND tbl_name=? AND name GLOB '_lattice_writer_v10_*'", {tbl}), 3)
            << "missing v10 guards on " << tbl;
    }
    EXPECT_EQ(scalar_count(db.db(),
        "SELECT COUNT(*) FROM main.sqlite_schema WHERE type='trigger' AND name GLOB '_lattice_writer_v9_*'"), 0);

    // An Epoch 9 writer handle must be rejected by _lattice_writer_v10_* triggers
    lattice::database epoch9_writer(tmp.str());
    register_epoch_function(epoch9_writer.handle(), 9);
    register_sync_disabled_zero(epoch9_writer.handle());
    for (const char* sql : {
        "INSERT INTO ScopedUniqueAgent(globalId, agentId, displayName) VALUES('e9-1','a1','Old')",
        "INSERT INTO _lattice_scopes(scope_key) VALUES('room:old')",
        "INSERT INTO _lattice_hlc_meta(table_name, global_id, deleted_hlc, col_hlcs) VALUES('T', X'01', 0, X'')",
        "INSERT INTO _lattice_sync_outbox_v2(scope_key, hlc, instructions_blob) VALUES('s', 1, X'00')",
        "UPDATE _SyncControl SET disabled = 1 WHERE id = 1"}) {
        try {
            epoch9_writer.execute(sql);
            FAIL() << "Epoch 9 writer unexpectedly succeeded on: " << sql;
        } catch (const lattice::db_error& err) {
            EXPECT_NE(std::string(err.what()).find("Lattice writer storage epoch mismatch"), std::string::npos);
        }
    }
}

// ============================================================================
// 2. Epoch 9 -> Epoch 10 Migration (Guards, scopeKey, Scoped @Unique, ord Backfill)
// ============================================================================

TEST(ScopedStorage, Epoch9ToEpoch10MigrationBackfillsOrdScopeKeyAndUpgradesUnique) {
    ensure_scoped_unique_agent_registered();
    TempDB tmp{"epoch9_to_10"};

    // Seed a literal Epoch 9 SQLite database without scopeKey or ord,
    // guarded by _lattice_writer_v9_* triggers.
    {
        lattice::database raw(tmp.str());
        register_epoch_function(raw.handle(), 9);
        register_sync_disabled_zero(raw.handle());

        raw.execute("CREATE TABLE _SyncControl (id INTEGER PRIMARY KEY CHECK(id=1), disabled INTEGER NOT NULL DEFAULT 0)");
        raw.execute("INSERT INTO _SyncControl(id, disabled) VALUES(1, 0)");
        raw.execute("CREATE TABLE _lattice_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
        raw.execute("INSERT INTO _lattice_meta(key, value) VALUES('schema_version', '1')");
        raw.execute(R"(
            CREATE TABLE AuditLog(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                globalId TEXT UNIQUE COLLATE NOCASE,
                tableName TEXT, operation TEXT, rowId INTEGER, globalRowId TEXT,
                changedFields TEXT, changedFieldsNames TEXT,
                isFromRemote INTEGER DEFAULT 0, isSynchronized INTEGER DEFAULT 0,
                timestamp REAL DEFAULT 0, synthesized INTEGER DEFAULT 0
            )
        )");

        // Epoch 9 model table WITHOUT scopeKey and with unscoped UNIQUE(agentId)
        raw.execute(R"(
            CREATE TABLE ScopedUniqueAgent(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                globalId TEXT UNIQUE COLLATE NOCASE,
                agentId TEXT NOT NULL,
                displayName TEXT NOT NULL
            )
        )");
        raw.execute("CREATE UNIQUE INDEX unique_ScopedUniqueAgent_0 ON ScopedUniqueAgent(agentId)");
        raw.execute("INSERT INTO ScopedUniqueAgent(globalId, agentId, displayName) VALUES('ag-1', 'claude-1', 'Legacy')");

        // Epoch 9 ScopedParent, ScopedChild, and to-many link table WITHOUT scopeKey or ord
        raw.execute(R"(
            CREATE TABLE ScopedParent(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                globalId TEXT UNIQUE COLLATE NOCASE,
                name TEXT NOT NULL
            )
        )");
        raw.execute(R"(
            CREATE TABLE ScopedChild(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                globalId TEXT UNIQUE COLLATE NOCASE,
                label TEXT NOT NULL
            )
        )");
        raw.execute(R"(
            CREATE TABLE _ScopedParent_ScopedChild_children(
                lhs TEXT NOT NULL,
                rhs TEXT NOT NULL,
                globalId TEXT UNIQUE COLLATE NOCASE,
                PRIMARY KEY(lhs, rhs)
            )
        )");
        raw.execute(R"(
            CREATE TABLE _ScopedParent_mixed(
                lhs TEXT NOT NULL,
                rhs TEXT NOT NULL,
                rhs_type TEXT NOT NULL,
                globalId TEXT UNIQUE COLLATE NOCASE,
                PRIMARY KEY(lhs, rhs_type, rhs)
            )
        )");
        raw.execute(R"(
            CREATE TABLE _ScopedUnion(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                globalId TEXT UNIQUE COLLATE NOCASE,
                "case" TEXT NOT NULL,
                textVal TEXT
            )
        )");
        raw.execute(R"(
            CREATE TABLE _ScopedDoc_zones(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                parent_id TEXT NOT NULL,
                minLat REAL NOT NULL, maxLat REAL NOT NULL,
                minLon REAL NOT NULL, maxLon REAL NOT NULL,
                globalId TEXT UNIQUE COLLATE NOCASE
            )
        )");

        // Insert 2 parents and 12 link rows whose insertion (rowid) order is
        // deliberately OPPOSITE to alphabetical rhs order so ord backfill is proven.
        raw.execute("INSERT INTO ScopedParent(globalId, name) VALUES('p-1', 'Parent1'), ('p-2', 'Parent2')");
        const std::vector<std::string> p1_rhs = {
            "z-01", "y-02", "x-03", "w-04", "v-05", "u-06",
            "t-07", "s-08", "r-09", "q-10", "p-11", "a-12"
        };
        for (size_t i = 0; i < p1_rhs.size(); ++i) {
            raw.execute("INSERT INTO ScopedChild(globalId, label) VALUES(?, ?)",
                        {p1_rhs[i], "child-" + std::to_string(i + 1)});
            raw.execute("INSERT INTO _ScopedParent_ScopedChild_children(lhs, rhs, globalId) VALUES('p-1', ?, ?)",
                        {p1_rhs[i], "lnk-p1-" + std::to_string(i + 1)});
        }
        raw.execute("INSERT INTO ScopedChild(globalId, label) VALUES('zz-1', 'p2-first'), ('aa-2', 'p2-second')");
        raw.execute("INSERT INTO _ScopedParent_ScopedChild_children(lhs, rhs, globalId) VALUES('p-2', 'zz-1', 'lnk-p2-1')");
        raw.execute("INSERT INTO _ScopedParent_ScopedChild_children(lhs, rhs, globalId) VALUES('p-2', 'aa-2', 'lnk-p2-2')");
        raw.execute("INSERT INTO _ScopedParent_mixed(lhs, rhs, rhs_type, globalId) VALUES('p-1', 'zz-1', 'ScopedChild', 'vlnk-1')");
        raw.execute("INSERT INTO _ScopedParent_mixed(lhs, rhs, rhs_type, globalId) VALUES('p-1', 'aa-2', 'ScopedChild', 'vlnk-2')");
        raw.execute("INSERT INTO _ScopedUnion(globalId, \"case\", textVal) VALUES('u-1', 'textVal', 'hello')");
        raw.execute("INSERT INTO _ScopedDoc_zones(parent_id, minLat, maxLat, minLon, maxLon, globalId) "
                    "VALUES('doc-1', 1.0, 2.0, 3.0, 4.0, 'geo-1')");

        install_epoch9_guards(raw, {
            "_SyncControl", "_lattice_meta", "AuditLog",
            "ScopedUniqueAgent", "ScopedParent", "ScopedChild",
            "_ScopedParent_ScopedChild_children", "_ScopedParent_mixed",
            "_ScopedUnion", "_ScopedDoc_zones"
        });
    }

    // Reopen with Epoch 10 LatticeCore
    {
        lattice::lattice_db db{lattice::configuration(tmp.str())};

        // Ensure virtual link, union, and geo-list tables migrate cleanly too
        db.ensure_virtual_link_table("_ScopedParent_mixed", "ScopedParent", /*is_list=*/true);
        lattice::union_descriptor udesc{"_ScopedUnion", {{"textVal", {{"", lattice::column_type::text}}}}};
        db.ensure_union_table("_ScopedUnion", udesc, "ScopedParent", "payload");
        db.ensure_geo_bounds_list_table("ScopedDoc", "zones");
        // Ensure link table for ScopedParent.children is migrated (in case target_table wasn't set by LATTICE_SCHEMA)
        db.ensure_link_table("_ScopedParent_ScopedChild_children", "ScopedParent", "ScopedChild", /*is_list=*/true);

        // 1. Guards upgraded from v9 -> v10
        EXPECT_EQ(scalar_count(db.db(),
            "SELECT COUNT(*) FROM main.sqlite_schema WHERE type='trigger' AND name GLOB '_lattice_writer_v9_*'"), 0);
        EXPECT_GT(scalar_count(db.db(),
            "SELECT COUNT(*) FROM main.sqlite_schema WHERE type='trigger' AND name GLOB '_lattice_writer_v10_*'"), 0);

        // 2. ScopedUniqueAgent gained scopeKey='default' and upgraded UNIQUE(scopeKey, agentId)
        auto agent_rows = db.db().query("SELECT scopeKey, agentId FROM ScopedUniqueAgent");
        ASSERT_EQ(agent_rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(agent_rows[0].at("scopeKey")), "default");
        EXPECT_EQ(index_columns(db.db(), "unique_ScopedUniqueAgent_0"),
                  (std::vector<std::string>{"scopeKey", "agentId"}));

        // 3. Link table fractional `ord` backfilled from ROW_NUMBER() OVER (PARTITION BY lhs ORDER BY rowid)
        auto p1_rows = db.db().query(
            "SELECT rhs, ord, scopeKey FROM _ScopedParent_ScopedChild_children "
            "WHERE lhs = 'p-1' ORDER BY ord ASC, rhs ASC");
        ASSERT_EQ(p1_rows.size(), 12u);
        const std::vector<std::string> expected_p1 = {
            "z-01", "y-02", "x-03", "w-04", "v-05", "u-06",
            "t-07", "s-08", "r-09", "q-10", "p-11", "a-12"
        };
        auto is_canonical_fractional_key = [](const std::string& key) {
            if (key.empty() || key.back() == '0') return false;
            for (char c : key) {
                const bool ok = (c >= '0' && c <= '9') ||
                                (c >= 'A' && c <= 'Z') ||
                                (c >= 'a' && c <= 'z');
                if (!ok) return false;
            }
            return true;
        };

        for (size_t i = 0; i < expected_p1.size(); ++i) {
            const auto ord = std::get<std::string>(p1_rows[i].at("ord"));
            EXPECT_EQ(std::get<std::string>(p1_rows[i].at("rhs")), expected_p1[i]);
            EXPECT_EQ(ord, lattice::format_backfill_ord(static_cast<int64_t>(i + 1)));
            EXPECT_TRUE(is_canonical_fractional_key(ord))
                << "Backfilled ord at rank " << (i + 1) << " must not end in '0': " << ord;
            if (i > 0) {
                EXPECT_LT(std::get<std::string>(p1_rows[i - 1].at("ord")), ord);
            }
            EXPECT_EQ(std::get<std::string>(p1_rows[i].at("scopeKey")), "default");
        }
        EXPECT_EQ(std::get<std::string>(p1_rows[9].at("ord")), "a0000000010V");

        // Partitioned independently per lhs: p-2 starts at rank 1 again
        auto p2_rows = db.db().query(
            "SELECT rhs, ord FROM _ScopedParent_ScopedChild_children "
            "WHERE lhs = 'p-2' ORDER BY ord ASC, rhs ASC");
        ASSERT_EQ(p2_rows.size(), 2u);
        EXPECT_EQ(std::get<std::string>(p2_rows[0].at("rhs")), "zz-1");
        EXPECT_EQ(std::get<std::string>(p2_rows[0].at("ord")), "a0000000001V");
        EXPECT_EQ(std::get<std::string>(p2_rows[1].at("rhs")), "aa-2");
        EXPECT_EQ(std::get<std::string>(p2_rows[1].at("ord")), "a0000000002V");

        // Verify next_ord_key never emits trailing '0' across ranks 1..25 or fallback keys
        std::string cur = std::get<std::string>(p1_rows.back().at("ord"));
        for (int rank = 13; rank <= 25; ++rank) {
            const std::string nxt = lattice::next_ord_key(cur);
            EXPECT_LT(cur, nxt);
            EXPECT_TRUE(is_canonical_fractional_key(nxt)) << "rank " << rank << ": " << nxt;
            cur = nxt;
        }
        EXPECT_EQ(lattice::format_backfill_ord(20), "a0000000020V");
        for (const std::string& probe : {"V", "z", "zz", "a0", "9", "Z"}) {
            const std::string nxt = lattice::next_ord_key(probe);
            EXPECT_LT(probe, nxt);
            EXPECT_TRUE(is_canonical_fractional_key(nxt)) << "probe=" << probe << " nxt=" << nxt;
        }

        // Virtual link table also backfilled `ord` & `scopeKey`
        auto vrows = db.db().query(
            "SELECT rhs, ord, scopeKey FROM _ScopedParent_mixed WHERE lhs = 'p-1' ORDER BY ord ASC, rhs ASC");
        ASSERT_EQ(vrows.size(), 2u);
        EXPECT_EQ(std::get<std::string>(vrows[0].at("rhs")), "zz-1");
        EXPECT_EQ(std::get<std::string>(vrows[1].at("rhs")), "aa-2");
        EXPECT_EQ(std::get<std::string>(vrows[0].at("scopeKey")), "default");

        // Union & geo-list tables gained `scopeKey`
        EXPECT_TRUE(db.db().get_table_info("_ScopedUnion").contains("scopeKey"));
        EXPECT_TRUE(db.db().get_table_info("_ScopedDoc_zones").contains("scopeKey"));

        // Migration minted zero bogus AuditLog rows
        EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM AuditLog"), 0);

        // Managed list reads in (ord ASC, rhs ASC) order and appends after backfilled tail!
        auto p2 = db.find_by_global_id<ScopedParent>("p-2");
        ASSERT_TRUE(p2.has_value());
        ASSERT_EQ(p2->children.size(), 2u);
        EXPECT_EQ(p2->children[0]->label.detach(), "p2-first");
        EXPECT_EQ(p2->children[1]->label.detach(), "p2-second");

        p2->children.push_back(ScopedChild{"p2-third"});
        auto p2_reloaded = db.find_by_global_id<ScopedParent>("p-2");
        ASSERT_TRUE(p2_reloaded.has_value());
        ASSERT_EQ(p2_reloaded->children.size(), 3u);
        EXPECT_EQ(p2_reloaded->children[0]->label.detach(), "p2-first");
        EXPECT_EQ(p2_reloaded->children[1]->label.detach(), "p2-second");
        EXPECT_EQ(p2_reloaded->children[2]->label.detach(), "p2-third");
    }

    // Settle post-dynamic-table fingerprint and any one-time `PRAGMA optimize`
    // (`sqlite_stat1` creation on close under SQLite 3.45+), then verify a
    // subsequent reopen hits the true write-free fast path (schema cookie unchanged).
    int64_t settled_cookie = 0;
    {
        lattice::lattice_db db{lattice::configuration(tmp.str())};
        settled_cookie = scalar_count(db.db(), "PRAGMA schema_version");
    }

    // Reopening again hits the write-free fast path (schema cookie unchanged)
    {
        lattice::lattice_db db{lattice::configuration(tmp.str())};
        EXPECT_EQ(scalar_count(db.db(), "PRAGMA schema_version"), settled_cookie);
    }
}

// ============================================================================
// 3. Scoped @Unique Across Rooms & Deterministic UUIDv5 Seeds
// ============================================================================

TEST(ScopedStorage, UuidV5MatchesRfc4122AndScopedUniqueIsolatesRooms) {
    // Verify RFC 4122 UUIDv5 vector: uuid5(DNS, "python.org")
    const auto dns_ns = lattice::uuid_t::from_string("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
    EXPECT_EQ(lattice::uuid_t::v5(dns_ns, "python.org").to_string(),
              "886313e1-3b8a-5372-9b90-0c9aee199e5d");

    // Deterministic upsert UUIDv5 seeds:
    // - "default" and "" produce identical legacy-compatible UUIDs
    // - distinct rooms produce distinct deterministic UUIDs
    // - column order in unique_tuple is canonicalized
    const auto id_default = lattice::deterministic_upsert_global_id(
        "default", "Agent", {{"agentId", std::string("claude-1")}, {"slot", int64_t{7}}});
    const auto id_empty = lattice::deterministic_upsert_global_id(
        "", "Agent", {{"slot", int64_t{7}}, {"agentId", std::string("claude-1")}});
    const auto id_room_a = lattice::deterministic_upsert_global_id(
        "room:alpha", "Agent", {{"agentId", std::string("claude-1")}, {"slot", int64_t{7}}});
    const auto id_room_a_again = lattice::deterministic_upsert_global_id(
        "room:alpha", "Agent", {{"slot", int64_t{7}}, {"agentId", std::string("claude-1")}});
    const auto id_room_b = lattice::deterministic_upsert_global_id(
        "room:beta", "Agent", {{"agentId", std::string("claude-1")}, {"slot", int64_t{7}}});

    EXPECT_EQ(id_default, id_empty);
    EXPECT_EQ(id_room_a, id_room_a_again);
    EXPECT_NE(id_room_a, id_default);
    EXPECT_NE(id_room_a, id_room_b);
    EXPECT_NE(id_room_b, id_default);

    // End-to-end scoped @Unique isolation & upsert across rooms via swift_lattice
    TempDB tmp{"scoped_unique_rooms"};
    lattice::property_descriptor agent_id_prop;
    agent_id_prop.name = "agentId";
    agent_id_prop.type = lattice::column_type::text;
    agent_id_prop.kind = lattice::property_kind::primitive;
    agent_id_prop.is_unique = true;

    lattice::property_descriptor role_prop;
    role_prop.name = "role";
    role_prop.type = lattice::column_type::text;
    role_prop.kind = lattice::property_kind::primitive;

    lattice::swift_schema_entry entry;
    entry.table_name = "RoomAgent";
    entry.properties["agentId"] = agent_id_prop;
    entry.properties["role"] = role_prop;
    entry.constraints.push_back(lattice::swift_constraint({"agentId"}, /*allows_upsert=*/true));

    lattice::swift_lattice db{lattice::swift_configuration(tmp.str()), {entry}};
    EXPECT_EQ(index_columns(db.db(), "unique_RoomAgent_0"),
              (std::vector<std::string>{"scopeKey", "agentId"}));

    lattice::model_schema core_schema;
    core_schema.table_name = "RoomAgent";
    core_schema.properties = {agent_id_prop, role_prop};

    auto room_a = db.scoped("room:alpha");
    auto room_b = db.scoped("room:beta");

    // Insert same agentId in two different rooms using upsert conflict columns
    auto make_agent = [&](const std::string& aid, const std::string& role) {
        lattice::swift_dynamic_object sdo;
        sdo.table_name = "RoomAgent";
        sdo.properties = entry.properties;
        sdo.values["agentId"] = aid;
        sdo.values["role"] = role;
        return sdo;
    };

    auto a1 = room_a.add(make_agent("claude-1", "architect"), core_schema, {"agentId"});
    auto b1 = room_b.add(make_agent("claude-1", "reviewer"), core_schema, {"agentId"});
    EXPECT_NE(a1.global_id(), b1.global_id());
    EXPECT_EQ(a1.global_id(), lattice::deterministic_upsert_global_id(
        "room:alpha", "RoomAgent", {{"agentId", std::string("claude-1")}}));
    EXPECT_EQ(b1.global_id(), lattice::deterministic_upsert_global_id(
        "room:beta", "RoomAgent", {{"agentId", std::string("claude-1")}}));
    EXPECT_EQ(room_a.count("RoomAgent"), 1u);
    EXPECT_EQ(room_b.count("RoomAgent"), 1u);

    // Duplicate without conflict_columns inside room:alpha fails UNIQUE(scopeKey, agentId)
    EXPECT_THROW(room_a.add(make_agent("claude-1", "dup"), core_schema), lattice::db_error);

    // Upsert inside room:alpha updates ONLY room:alpha, keeping its globalId and leaving room:beta intact
    auto a1_updated = room_a.add(make_agent("claude-1", "lead"), core_schema, {"agentId"});
    EXPECT_EQ(a1_updated.global_id(), a1.global_id());
    EXPECT_EQ(room_a.count("RoomAgent"), 1u);
    EXPECT_EQ(room_b.count("RoomAgent"), 1u);
    auto a_rows = room_a.query_rows("RoomAgent");
    auto b_rows = room_b.query_rows("RoomAgent");
    ASSERT_EQ(a_rows.size(), 1u);
    ASSERT_EQ(b_rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(a_rows[0].at("role")), "lead");
    EXPECT_EQ(std::get<std::string>(b_rows[0].at("role")), "reviewer");
}

// ============================================================================
// 4. ScopedLattice View: add, objects, count, fts5, vec0, rtree & observers
// ============================================================================

TEST(ScopedStorage, ScopedLatticeViewIsolatesReadsIndexesAndObservers) {
    TempDB tmp{"scoped_view"};
    lattice::lattice_db db{lattice::configuration(tmp.str())};

    // Enable FTS5 on ScopedDoc.body and vec0 on ScopedDoc.embedding (4-d)
    db.ensure_fts5_table("ScopedDoc", "body");
    db.ensure_vec0_table("ScopedDoc", "embedding", 4);

    auto room_a = db.scoped("room:alpha");
    auto room_b = db.scoped("room:beta");

    // Register scoped observers BEFORE writes
    int alpha_events = 0;
    int beta_events = 0;
    std::vector<std::string> alpha_ops;
    auto tok_a = room_a.add_table_observer("ScopedDoc", [&](const auto& batch) {
        ++alpha_events;
        for (const auto& ev : batch) alpha_ops.push_back(std::get<1>(ev));
    });
    auto tok_b = room_b.add_table_observer("ScopedDoc", [&](const auto&) {
        ++beta_events;
    });

    const auto vec_match = pack_floats({1.0f, 0.0f, 0.0f, 0.0f});
    const auto vec_near = pack_floats({0.9f, 0.1f, 0.0f, 0.0f});
    const lattice::geo_bounds sf_box(37.7, 37.8, -122.5, -122.4);

    // Insert identical search terms, closer vector, and same bbox into room:beta first
    auto doc_b = room_b.add(ScopedDoc{
        "k1", "Beta Note", "orbital sync engine quantum", vec_match, sf_box, {sf_box}
    });
    EXPECT_EQ(doc_b.scope_key(), "room:beta");
    EXPECT_EQ(alpha_events, 0) << "room:beta insert must not wake room:alpha observer";
    EXPECT_EQ(beta_events, 1);

    // Insert into room:alpha
    auto doc_a = room_a.add(ScopedDoc{
        "k1", "Alpha Note", "orbital sync engine quantum", vec_near, sf_box, {sf_box}
    });
    EXPECT_EQ(doc_a.scope_key(), "room:alpha");
    EXPECT_EQ(alpha_events, 1);
    EXPECT_EQ(beta_events, 1) << "room:alpha insert must not wake room:beta observer";

    // Scoped objects() and query() — including OR precedence defense
    auto a_objs = room_a.objects<ScopedDoc>().where("title = 'Alpha Note' OR title = 'Beta Note'");
    ASSERT_EQ(a_objs.size(), 1u);
    EXPECT_EQ(a_objs[0].global_id(), doc_a.global_id());

    auto a_q = room_a.query<ScopedDoc>().where("title = 'Alpha Note' OR title = 'Beta Note'").execute();
    ASSERT_EQ(a_q.size(), 1u);
    EXPECT_EQ(a_q[0].global_id(), doc_a.global_id());

    EXPECT_EQ(room_a.count<ScopedDoc>("title = 'Alpha Note' OR title = 'Beta Note'"), 1u);
    EXPECT_EQ(room_b.count<ScopedDoc>(), 1u);

    // Scoped FTS5 returns only room:alpha even though room:beta has identical text
    auto fts_a = room_a.fts5_query("ScopedDoc", "body", "quantum", 10);
    ASSERT_EQ(fts_a.size(), 1u);
    EXPECT_EQ(fts_a[0].global_id, doc_a.global_id());
    auto fts_a_typed = room_a.fts5_search<ScopedDoc>("body", "quantum", 10);
    ASSERT_EQ(fts_a_typed.size(), 1u);
    EXPECT_EQ(fts_a_typed[0].title.detach(), "Alpha Note");

    // Scoped vec0 KNN returns only room:alpha even though room:beta has distance 0
    auto knn_a = room_a.knn_query("ScopedDoc", "embedding", vec_match, 5);
    ASSERT_EQ(knn_a.size(), 1u);
    EXPECT_EQ(knn_a[0].global_id, doc_a.global_id());

    // Scoped R*Tree (single geo_bounds + geo_bounds list) returns only room:alpha
    const lattice::geo_bounds query_box(37.6, 37.9, -122.6, -122.3);
    auto rtree_single = room_a.query<ScopedDoc>().within_bbox("location", query_box).execute();
    ASSERT_EQ(rtree_single.size(), 1u);
    EXPECT_EQ(rtree_single[0].global_id(), doc_a.global_id());
    EXPECT_EQ(room_a.query<ScopedDoc>().within_bbox("location", query_box).count(), 1u);

    auto rtree_list = room_a.query<ScopedDoc>().within_bbox("zones", query_box).execute();
    ASSERT_EQ(rtree_list.size(), 1u);
    EXPECT_EQ(rtree_list[0].global_id(), doc_a.global_id());
    EXPECT_EQ(room_a.query<ScopedDoc>().within_bbox("zones", query_box).count(), 1u);

    auto rtree_raw = room_a.rtree_query("ScopedDoc", "location", query_box);
    ASSERT_EQ(rtree_raw.size(), 1u);
    EXPECT_EQ(std::get<std::string>(rtree_raw[0].at("globalId")), doc_a.global_id());

    // Mutating & deleting in room:beta must NEVER wake room:alpha observer
    doc_b.title = "Beta Edited";
    EXPECT_EQ(alpha_events, 1);
    EXPECT_EQ(beta_events, 2);

    db.remove(doc_b);
    EXPECT_EQ(alpha_events, 1) << "room:beta delete must not wake room:alpha observer";
    EXPECT_EQ(beta_events, 3);

    // Mutating & deleting in room:alpha DOES wake room:alpha observer
    doc_a.title = "Alpha Edited";
    EXPECT_EQ(alpha_events, 2);
    db.remove(doc_a);
    EXPECT_EQ(alpha_events, 3);
    ASSERT_EQ(alpha_ops, (std::vector<std::string>{"INSERT", "UPDATE", "DELETE"}));
}

// ============================================================================
// 5. LocalHistoryMode (none + bounded_header_ring) & xproc Delivery
// ============================================================================

TEST(ScopedStorage, LocalHistoryNoneDisablesAuditTriggers) {
    TempDB tmp{"local_history_none"};
    lattice::configuration cfg(tmp.str());
    cfg.local_history = lattice::local_history_config::none();
    lattice::lattice_db db(cfg);

    auto p = db.add(TestPerson{"Alice", 30, std::nullopt});
    p.age = 31;
    db.remove(p);

    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM AuditLog"), 0);
    EXPECT_EQ(scalar_count(db.db(),
        "SELECT COUNT(*) FROM main.sqlite_schema WHERE type='trigger' AND tbl_name='TestPerson' AND name LIKE 'Audit%'"), 0);
}

TEST(ScopedStorage, BoundedHeaderRingPrunesAndDeliversXproc) {
    ASSERT_EQ(std::getenv("LATTICE_DISABLE_XPROC"), nullptr);
    TempDB tmp{"bounded_header_ring_xproc"};
    lattice::configuration cfg(tmp.str());
    cfg.local_history = lattice::local_history_config::bounded_header_ring(16);
    lattice::lattice_db owner(cfg);

    // Stop background OS notifier listener so we drive handle_cross_process_notification deterministically
    if (auto* notifier = lattice::instance_registry::instance().get_or_create_notifier(tmp.str())) {
        notifier->stop_listening();
    }

    // Write 40 rows: AuditLog must stay bounded at <= 16 rows with changedFields == '{}'
    for (int i = 1; i <= 40; ++i) {
        owner.add(TestPerson{"User-" + std::to_string(i), i, std::nullopt});
    }
    EXPECT_EQ(scalar_count(owner.db(), "SELECT COUNT(*) FROM AuditLog"), 16);
    const int64_t max_id = scalar_count(owner.db(), "SELECT MAX(id) FROM AuditLog");
    const int64_t min_id = scalar_count(owner.db(), "SELECT MIN(id) FROM AuditLog");
    EXPECT_EQ(max_id, 40);
    EXPECT_EQ(min_id, 25);  // 40 - 16 + 1

    // Every single row in the bounded header ring has changedFields == '{}'
    EXPECT_EQ(scalar_count(owner.db(), "SELECT COUNT(*) FROM AuditLog WHERE changedFields != '{}'"), 0);

    // Cross-process notification over the bounded header ring:
    // register both a regular observer and a scoped observer on `owner`.
    std::vector<std::tuple<std::string, int64_t, std::string>> xproc_events;
    auto tok = owner.add_table_observer("TestPerson", [&](const auto& batch) {
        for (const auto& ev : batch) {
            xproc_events.emplace_back(std::get<1>(ev), std::get<2>(ev), std::get<4>(ev));
        }
    });
    int scoped_xproc_hits = 0;
    auto scoped_tok = owner.scoped("room:xproc").add_table_observer("TestPerson", [&](const auto& batch) {
        scoped_xproc_hits += static_cast<int>(batch.size());
    });

    // External writer connection (simulating another process) inserts + updates a row in room:xproc
    {
        sqlite3* raw = nullptr;
        ASSERT_EQ(sqlite3_open_v2(tmp.str().c_str(), &raw,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_FULLMUTEX, nullptr), SQLITE_OK);
        std::unique_ptr<sqlite3, decltype(&sqlite3_close)> remote(raw, sqlite3_close);
        ASSERT_EQ(sqlite3_busy_timeout(remote.get(), 2000), SQLITE_OK);
        register_epoch_function(remote.get(), lattice::detail::sync_storage_writer_epoch);
        register_sync_disabled_zero(remote.get());

        ASSERT_EQ(sqlite3_exec(remote.get(),
            "INSERT INTO TestPerson(globalId, scopeKey, name, age, email) "
            "VALUES('ext-xproc-1', 'room:xproc', 'RemoteBob', 42, NULL)",
            nullptr, nullptr, nullptr), SQLITE_OK) << sqlite3_errmsg(remote.get());
        ASSERT_EQ(sqlite3_exec(remote.get(),
            "UPDATE TestPerson SET age = 43 WHERE globalId = 'ext-xproc-1'",
            nullptr, nullptr, nullptr), SQLITE_OK) << sqlite3_errmsg(remote.get());
    }

    // Ring stayed strictly bounded at 16 rows after external writes too
    EXPECT_EQ(scalar_count(owner.db(), "SELECT COUNT(*) FROM AuditLog"), 16);
    EXPECT_EQ(scalar_count(owner.db(), "SELECT COUNT(*) FROM AuditLog WHERE changedFields != '{}'"), 0);

    owner.handle_cross_process_notification();

    ASSERT_EQ(xproc_events.size(), 2u);
    EXPECT_EQ(std::get<0>(xproc_events[0]), "INSERT");
    EXPECT_EQ(std::get<0>(xproc_events[1]), "UPDATE");
    EXPECT_NE(std::get<2>(xproc_events[1]).find("age"), std::string::npos)
        << "changedFieldsNames must still carry updated column name in header ring mode";
    EXPECT_EQ(scoped_xproc_hits, 2);

    owner.remove_table_observer("TestPerson", tok);
}

// ============================================================================
// 6. Outbox-Suppressed evict_scope: Zero Orphans Across All Tables
// ============================================================================

TEST(ScopedStorage, EvictScopeLeavesZeroOrphansAndSuppressesOutboxAndAudit) {
    TempDB tmp{"evict_scope_zero_orphans"};
    lattice::lattice_db db{lattice::configuration(tmp.str())};

    // Setup FTS5, vec0, union table, virtual link table
    db.ensure_fts5_table("ScopedDoc", "body");
    db.ensure_vec0_table("ScopedDoc", "embedding", 4);
    db.ensure_virtual_link_table("_ScopedParent_mixed", "ScopedParent", /*is_list=*/true);
    lattice::union_descriptor udesc{"_ScopedEvictUnion", {{"note", {{"", lattice::column_type::text}}}}};
    db.ensure_union_table("_ScopedEvictUnion", udesc, "ScopedParent", "payload");

    auto evict_view = db.scoped("room:evict");
    auto keep_view = db.scoped("room:keep");

    const auto v1 = pack_floats({1.0f, 0.0f, 0.0f, 0.0f});
    const auto v2 = pack_floats({0.0f, 1.0f, 0.0f, 0.0f});
    const lattice::geo_bounds box_evict(10.0, 11.0, 20.0, 21.0);
    const lattice::geo_bounds box_keep(30.0, 31.0, 40.0, 41.0);

    // Populate room:evict across model, fts5, vec0, single-rtree, geo-list+rtree, links, vlinks, union, hlc_meta, scopes
    auto ev_doc = evict_view.add(ScopedDoc{
        "ev-1", "EvictDoc", "ephemeral_token_evict", v1, box_evict, {box_evict}
    });
    auto ev_parent = evict_view.add(ScopedParent{"EvictParent", nullptr, {}});
    auto ev_child_a = evict_view.add(ScopedChild{"EvictChildA"});
    auto ev_child_b = evict_view.add(ScopedChild{"EvictChildB"});
    ev_parent.favorite = &ev_child_a;
    ev_parent.children.push_back(&ev_child_a);
    ev_parent.children.push_back(&ev_child_b);
    db.db().execute(
        "INSERT INTO _ScopedParent_mixed(lhs, rhs, rhs_type, scopeKey, ord) VALUES(?, ?, 'ScopedChild', 'room:evict', 'a0000000001V')",
        {ev_parent.global_id(), ev_child_a.global_id()});
    db.db().execute(
        "INSERT INTO _ScopedEvictUnion(globalId, scopeKey, \"case\", note) VALUES('un-evict', 'room:evict', 'note', 'bye')");
    const auto ev_uuid = lattice::uuid_t::from_string(ev_doc.global_id());
    std::vector<uint8_t> ev_uuid_blob(ev_uuid.bytes.begin(), ev_uuid.bytes.end());
    db.db().execute(
        "INSERT INTO _lattice_hlc_meta(table_name, global_id, deleted_hlc, col_hlcs) VALUES('ScopedDoc', ?, 0, X'01')",
        {ev_uuid_blob});
    db.db().execute(
        "INSERT INTO _lattice_scopes(scope_key, watermark_seq, state, last_accessed_at, pinned) "
        "VALUES('room:evict', 912, 2, 100.0, 0)");

    // Populate room:keep across the exact same tables
    auto kp_doc = keep_view.add(ScopedDoc{
        "kp-1", "KeepDoc", "durable_token_keep", v2, box_keep, {box_keep}
    });
    auto kp_parent = keep_view.add(ScopedParent{"KeepParent", nullptr, {}});
    auto kp_child = keep_view.add(ScopedChild{"KeepChild"});
    kp_parent.favorite = &kp_child;
    kp_parent.children.push_back(&kp_child);
    db.db().execute(
        "INSERT INTO _ScopedParent_mixed(lhs, rhs, rhs_type, scopeKey, ord) VALUES(?, ?, 'ScopedChild', 'room:keep', 'a0000000001V')",
        {kp_parent.global_id(), kp_child.global_id()});
    db.db().execute(
        "INSERT INTO _ScopedEvictUnion(globalId, scopeKey, \"case\", note) VALUES('un-keep', 'room:keep', 'note', 'stay')");
    const auto kp_uuid = lattice::uuid_t::from_string(kp_doc.global_id());
    std::vector<uint8_t> kp_uuid_blob(kp_uuid.bytes.begin(), kp_uuid.bytes.end());
    db.db().execute(
        "INSERT INTO _lattice_hlc_meta(table_name, global_id, deleted_hlc, col_hlcs) VALUES('ScopedDoc', ?, 0, X'02')",
        {kp_uuid_blob});
    db.db().execute(
        "INSERT INTO _lattice_scopes(scope_key, watermark_seq, state, last_accessed_at, pinned) "
        "VALUES('room:keep', 50, 2, 100.0, 0)");

    const int64_t audit_before = scalar_count(db.db(), "SELECT COUNT(*) FROM AuditLog");
    const int64_t outbox_before = scalar_count(db.db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2");

    // Evict room:evict!
    const auto evicted = db.evict_scope("room:evict");
    EXPECT_EQ(evicted.model_rows_deleted, 4);     // 1 ScopedDoc + 1 ScopedParent + 2 ScopedChild
    EXPECT_EQ(evicted.link_rows_deleted, 4);      // 1 favorite + 2 children + 1 virtual link
    EXPECT_EQ(evicted.union_rows_deleted, 1);     // 1 _ScopedEvictUnion
    EXPECT_EQ(evicted.geo_list_rows_deleted, 1);  // 1 _ScopedDoc_zones
    EXPECT_EQ(evicted.vec_rows_deleted, 1);       // 1 _ScopedDoc_embedding_vec
    EXPECT_EQ(evicted.hlc_rows_deleted, 1);       // 1 _lattice_hlc_meta

    // Outbox & AuditLog completely untouched (EVICT != DELETE)
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM AuditLog"), audit_before);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _lattice_sync_outbox_v2"), outbox_before);

    // Zero orphans for room:evict across EVERY table (model, link, vlink, union, geo, rtree, fts5, vec0, hlc)
    EXPECT_EQ(evict_view.count<ScopedDoc>(), 0u);
    EXPECT_EQ(evict_view.count<ScopedParent>(), 0u);
    EXPECT_EQ(evict_view.count<ScopedChild>(), 0u);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_ScopedChild_favorite WHERE scopeKey = 'room:evict'"), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_ScopedChild_children WHERE scopeKey = 'room:evict'"), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_mixed WHERE scopeKey = 'room:evict'"), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedEvictUnion WHERE scopeKey = 'room:evict'"), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedDoc_zones WHERE scopeKey = 'room:evict'"), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedDoc_location_rtree"), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedDoc_zones_rtree"), 1);
    EXPECT_TRUE(db.fts5_query("ScopedDoc", "body", "ephemeral_token_evict", 10).empty());
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedDoc_embedding_vec WHERE global_id = ?", {ev_doc.global_id()}), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _lattice_hlc_meta WHERE global_id = ?", {ev_uuid_blob}), 0);

    // _lattice_scopes reset to watermark_seq = 0, state = 0
    auto scope_row = db.db().query("SELECT watermark_seq, state FROM _lattice_scopes WHERE scope_key = 'room:evict'");
    ASSERT_EQ(scope_row.size(), 1u);
    EXPECT_EQ(std::get<int64_t>(scope_row[0].at("watermark_seq")), 0);
    EXPECT_EQ(std::get<int64_t>(scope_row[0].at("state")), 0);

    // room:keep is 100% intact across EVERY table!
    EXPECT_EQ(keep_view.count<ScopedDoc>(), 1u);
    EXPECT_EQ(keep_view.count<ScopedParent>(), 1u);
    EXPECT_EQ(keep_view.count<ScopedChild>(), 1u);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_ScopedChild_favorite WHERE scopeKey = 'room:keep'"), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_ScopedChild_children WHERE scopeKey = 'room:keep'"), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_mixed WHERE scopeKey = 'room:keep'"), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedEvictUnion WHERE scopeKey = 'room:keep'"), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedDoc_zones WHERE scopeKey = 'room:keep'"), 1);
    EXPECT_EQ(db.fts5_query("ScopedDoc", "body", "durable_token_keep", 10).size(), 1u);
    EXPECT_EQ(db.knn_query("ScopedDoc", "embedding", v2, 5).size(), 1u);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _lattice_hlc_meta WHERE global_id = ?", {kp_uuid_blob}), 1);
    auto keep_scope_row = db.db().query("SELECT watermark_seq, state FROM _lattice_scopes WHERE scope_key = 'room:keep'");
    ASSERT_EQ(keep_scope_row.size(), 1u);
    EXPECT_EQ(std::get<int64_t>(keep_scope_row[0].at("watermark_seq")), 50);
}

// ============================================================================
// 7. cxx_error Default Constructibility (Linux release Swift C++ interop fix)
// ============================================================================

TEST(ScopedStorage, BoundedHeaderRingOverrunRefreshesOmittedObservedTables) {
    TempDB tmp{"bounded_header_ring_overrun"};

    constexpr int64_t kRingCap = 12;
    lattice::configuration owner_cfg(tmp.str());
    owner_cfg.local_history = lattice::local_history_config::bounded_header_ring(kRingCap);
    lattice::lattice_db owner(owner_cfg);

    // Stop background OS notifier listener so we drive handle_cross_process_notification deterministically
    if (auto* notifier = lattice::instance_registry::instance().get_or_create_notifier(tmp.str())) {
        notifier->stop_listening();
    }

    // Seed an initial row so both tables exist and cursor starts past setup
    owner.scoped("room:overrun").add(TestPerson{"Seed", 1, std::nullopt});
    owner.scoped("room:keep").add(ScopedChild{"SeedChild"});

    // Observe TestPerson (unscoped, active scope room:overrun, and empty scope room:idle)
    std::atomic<int> unscoped_table_a_fires{0};
    std::atomic<int> scoped_overrun_fires{0};
    std::atomic<int> scoped_idle_fires{0};
    auto tok_all = owner.add_table_observer("TestPerson", [&](const auto&) {
        ++unscoped_table_a_fires;
    });
    auto tok_overrun = owner.scoped("room:overrun").add_table_observer("TestPerson", [&](const auto&) {
        ++scoped_overrun_fires;
    });
    auto tok_idle = owner.scoped("room:idle").add_table_observer("TestPerson", [&](const auto&) {
        ++scoped_idle_fires;
    });

    // Simulate a second process writing 2 TestPerson rows, then overflowing the
    // ring (> kRingCap) with ScopedChild rows so every TestPerson AuditLog row
    // is pruned before Process A wakes up.
    {
        lattice::database peer(tmp.str());
        lattice::detail::register_sync_storage_writer(peer);
        ASSERT_EQ(sqlite3_create_function_v2(
            peer.handle(), "sync_disabled", 0, SQLITE_UTF8, nullptr,
            [](sqlite3_context* ctx, int, sqlite3_value**) { sqlite3_result_int(ctx, 0); },
            nullptr, nullptr, nullptr), SQLITE_OK);
        peer.execute("INSERT INTO TestPerson(globalId, scopeKey, name, age) VALUES('overrun-p1', 'room:overrun', 'Alice', 31)");
        peer.execute("INSERT INTO TestPerson(globalId, scopeKey, name, age) VALUES('overrun-p2', 'room:overrun', 'Bob', 32)");
        for (int i = 0; i < kRingCap + 8; ++i) {
            peer.execute("INSERT INTO ScopedChild(globalId, scopeKey, label) VALUES(?, 'room:keep', ?)",
                         {"overflow-c-" + std::to_string(i), "child-" + std::to_string(i)});
        }
    }

    // Confirm TestPerson rows really were pruned out of the surviving ring window!
    EXPECT_EQ(scalar_count(owner.db(), "SELECT COUNT(*) FROM AuditLog WHERE tableName = 'TestPerson'"), 0);
    EXPECT_LE(scalar_count(owner.db(), "SELECT COUNT(*) FROM AuditLog"), kRingCap);

    // Trigger xproc delivery: ring overrun MUST still wake TestPerson observers!
    owner.handle_cross_process_notification();
    EXPECT_GE(unscoped_table_a_fires.load(), 1);
    EXPECT_GE(scoped_overrun_fires.load(), 1);
    EXPECT_EQ(scoped_idle_fires.load(), 0) << "Empty unaffected scope must not spuriously fire";

    owner.remove_table_observer("TestPerson", tok_all);
}

TEST(ScopedStorage, EvictScopePreservesCrossScopeLinksAndCleansCascadeUnionHlc) {
    TempDB tmp{"evict_cross_scope_and_cascade_union"};
    lattice::lattice_db db{lattice::configuration(tmp.str())};

    // Create a union table + BEFORE DELETE cascade trigger on a custom model table
    // matching Swift @Union cascade semantics.
    db.db().execute(R"(
        CREATE TABLE CascadeHolder (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            globalId TEXT UNIQUE NOT NULL,
            scopeKey TEXT NOT NULL DEFAULT 'default',
            payload TEXT
        )
    )");
    lattice::union_descriptor udesc{"_CascadeUnion", {{"note", {{"", lattice::column_type::text}}}}};
    db.ensure_union_table("_CascadeUnion", udesc, "CascadeHolder", "payload");
    db.create_union_cascade_trigger("CascadeHolder", "payload", "_CascadeUnion");
    db.ensure_virtual_link_table("_ScopedParent_mixed", "ScopedParent", /*is_list=*/true);

    // Populate room:evict and room:keep with cross-scope links (room:keep -> room:evict rhs)
    auto ev_parent = db.scoped("room:evict").add(ScopedParent{"EvP", nullptr, {}});
    auto ev_child = db.scoped("room:evict").add(ScopedChild{"EvC"});
    auto kp_parent = db.scoped("room:keep").add(ScopedParent{"KpP", nullptr, {}});
    kp_parent.favorite = &ev_child;
    kp_parent.children.push_back(&ev_child);
    db.db().execute(
        "INSERT INTO _ScopedParent_mixed(lhs, rhs, rhs_type, scopeKey, ord) VALUES(?, ?, 'ScopedChild', 'room:keep', 'a0000000001V')",
        {kp_parent.global_id(), ev_child.global_id()});

    // Insert CascadeHolder + _CascadeUnion rows and HLC meta for both scopes
    const std::string ev_u_gid = "11111111-2222-4333-8444-555555555555";
    const std::string kp_u_gid = "66666666-7777-4888-8999-aaaaaaaaaaaa";
    db.db().execute("INSERT INTO _CascadeUnion(globalId, scopeKey, \"case\", note) VALUES(?, 'room:evict', 'note', 'ev')", {ev_u_gid});
    db.db().execute("INSERT INTO _CascadeUnion(globalId, scopeKey, \"case\", note) VALUES(?, 'room:keep', 'note', 'kp')", {kp_u_gid});
    db.db().execute("INSERT INTO CascadeHolder(globalId, scopeKey, payload) VALUES('h-ev', 'room:evict', ?)", {ev_u_gid});
    db.db().execute("INSERT INTO CascadeHolder(globalId, scopeKey, payload) VALUES('h-kp', 'room:keep', ?)", {kp_u_gid});

    const auto ev_u_uuid = lattice::uuid_t::from_string(ev_u_gid);
    const auto kp_u_uuid = lattice::uuid_t::from_string(kp_u_gid);
    std::vector<uint8_t> ev_u_blob(ev_u_uuid.bytes.begin(), ev_u_uuid.bytes.end());
    std::vector<uint8_t> kp_u_blob(kp_u_uuid.bytes.begin(), kp_u_uuid.bytes.end());
    db.db().execute(
        "INSERT INTO _lattice_hlc_meta(table_name, global_id, deleted_hlc, col_hlcs) VALUES('_CascadeUnion', ?, 0, X'01')",
        {ev_u_blob});
    db.db().execute(
        "INSERT INTO _lattice_hlc_meta(table_name, global_id, deleted_hlc, col_hlcs) VALUES('_CascadeUnion', ?, 0, X'02')",
        {kp_u_blob});

    const auto res = db.evict_scope("room:evict");
    EXPECT_GE(res.union_rows_deleted, 1);

    // 1. Cross-scope link rows owned by room:keep MUST survive untouched!
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_ScopedChild_favorite WHERE scopeKey = 'room:keep' AND lhs = ?",
                           {kp_parent.global_id()}), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_ScopedChild_children WHERE scopeKey = 'room:keep' AND lhs = ?",
                           {kp_parent.global_id()}), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _ScopedParent_mixed WHERE scopeKey = 'room:keep' AND lhs = ?",
                           {kp_parent.global_id()}), 1);

    // 2. Cascade-deleted union row AND its _lattice_hlc_meta entry MUST be 100% gone (0 orphans),
    //    while room:keep's union row & HLC meta stay intact!
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _CascadeUnion WHERE globalId = ?", {ev_u_gid}), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _lattice_hlc_meta WHERE table_name = '_CascadeUnion' AND global_id = ?", {ev_u_blob}), 0);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _CascadeUnion WHERE globalId = ?", {kp_u_gid}), 1);
    EXPECT_EQ(scalar_count(db.db(), "SELECT COUNT(*) FROM _lattice_hlc_meta WHERE table_name = '_CascadeUnion' AND global_id = ?", {kp_u_blob}), 1);
}

TEST(ScopedStorage, CreateTableScopedUniqueAndSwiftBridgeScopePropagation) {
    TempDB tmp{"create_table_and_swift_scope"};

    // 1. database::create_table with is_unique=true compiles UNIQUE(scopeKey, col), not unscoped inline UNIQUE
    {
        lattice::database raw(tmp.str());
        raw.create_table({
            "RawScopedUnique",
            {
                {"slug", lattice::column_type::text, false, false, /*is_unique=*/true, std::nullopt, std::nullopt}
            },
            /*is_link_table=*/false
        });
        // Same slug in two different scopes MUST succeed
        raw.execute("INSERT INTO RawScopedUnique(globalId, scopeKey, slug) VALUES('g1', 'room:a', 'shared-slug')");
        raw.execute("INSERT INTO RawScopedUnique(globalId, scopeKey, slug) VALUES('g2', 'room:b', 'shared-slug')");
        // Duplicate slug within same scope MUST fail
        EXPECT_THROW(
            raw.execute("INSERT INTO RawScopedUnique(globalId, scopeKey, slug) VALUES('g3', 'room:a', 'shared-slug')"),
            lattice::db_error);
    }

    // 2. swift_lattice::add_in_scope & link_list::push_back propagate parent scopeKey to unmanaged children
    {
        TempDB swift_tmp{"swift_bridge_scope"};
        lattice::swift_schema_entry child_entry;
        child_entry.table_name = "SwiftChild";
        child_entry.properties["label"] = lattice::property_descriptor{
            "label", lattice::column_type::text, lattice::property_kind::primitive, "", "", false, false, false, false, false
        };
        lattice::swift_schema_entry parent_entry;
        parent_entry.table_name = "SwiftParent";
        parent_entry.properties["name"] = lattice::property_descriptor{
            "name", lattice::column_type::text, lattice::property_kind::primitive, "", "", false, false, false, false, false
        };
        parent_entry.properties["items"] = lattice::property_descriptor{
            "items", lattice::column_type::text, lattice::property_kind::list, "SwiftChild", "_SwiftParent_SwiftChild_items", true, false, false, false, false
        };
        lattice::SchemaVector schemas = {child_entry, parent_entry};

        lattice::swift_configuration cfg(swift_tmp.str());
        std::unique_ptr<lattice::swift_lattice_ref> lref(lattice::swift_lattice_ref::create(cfg, schemas));
        auto& sl = *lref->get();

        lattice::swift_dynamic_object parent_sdo;
        parent_sdo.table_name = "SwiftParent";
        parent_sdo.properties = parent_entry.properties;
        parent_sdo.values["name"] = std::string("RoomParent");
        lattice::dynamic_object parent(parent_sdo);
        sl.add_in_scope(parent, "room:swift");
        auto parent_rows = sl.db().query("SELECT scopeKey FROM SwiftParent");
        ASSERT_EQ(parent_rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(parent_rows[0].at("scopeKey")), "room:swift");

        // Push an UNMANAGED child onto the managed parent's link_list
        lattice::swift_dynamic_object child_sdo;
        child_sdo.table_name = "SwiftChild";
        child_sdo.properties = child_entry.properties;
        child_sdo.values["label"] = std::string("AutoScopedChild");
        lattice::dynamic_object_ref unmanaged_child_ref(child_sdo);
        auto list = parent.get_link_list("items");
#if LATTICE_HAS_FRT
        list->push_back(unmanaged_child_ref);
        releaseLinkListRef(list);
#else
        list.push_back(unmanaged_child_ref);
#endif

        auto child_rows = sl.db().query("SELECT scopeKey, label FROM SwiftChild");
        ASSERT_EQ(child_rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(child_rows[0].at("scopeKey")), "room:swift");
        auto link_rows = sl.db().query("SELECT scopeKey, ord FROM _SwiftParent_SwiftChild_items");
        ASSERT_EQ(link_rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(link_rows[0].at("scopeKey")), "room:swift");
        const auto ord = std::get<std::string>(link_rows[0].at("ord"));
        EXPECT_FALSE(ord.empty());
        EXPECT_NE(ord.back(), '0');
    }
}

TEST(ScopedStorage, CxxErrorIsDefaultConstructible) {
    static_assert(std::is_default_constructible_v<lattice::cxx_error>,
                  "cxx_error must be default-constructible for Swift C++ interop");
    lattice::cxx_error err;
    EXPECT_TRUE(err.name.empty());
    EXPECT_TRUE(err.msg.empty());
}
