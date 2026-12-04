#include <gtest/gtest.h>
#include "lattice/db.hpp"
#include "lattice/hlc.hpp"
#include "lattice/network.hpp"
#include "lattice/sync_v2.hpp"
#include "lattice/wire_v2.hpp"

#include <algorithm>
#include <array>
#include <numeric>
#include <string>
#include <vector>

namespace {

using namespace lattice;
using namespace lattice::wire_v2;
using l_uuid = lattice::uuid_t;

schema_intern_map make_test_schema() {
    schema_intern_map m;

    sync_v2_table_schema room;
    room.name = "Room";
    room.kind = table_kind::model;
    room.columns = {
        {"title", column_type::text, true, false, false, false, false},
        {"summary", column_type::text, true, false, false, false, false},
        {"count", column_type::integer, true, false, false, false, false},
        {"embedding", column_type::blob, true, true, false, false, false},
        {"updatedAt", column_type::real, true, false, false, true, false},
    };
    m.register_table(room);

    sync_v2_table_schema parent_link;
    parent_link.name = "_Node_Node_parent";
    parent_link.kind = table_kind::link_to_one;
    m.register_table(parent_link);

    sync_v2_table_schema list_link;
    list_link.name = "_Room_Message_messages";
    list_link.kind = table_kind::link_list;
    m.register_table(list_link);

    sync_v2_table_schema union_tbl;
    union_tbl.name = "_SignalUnion";
    union_tbl.kind = table_kind::union_table;
    union_tbl.columns = {
        {"text__body", column_type::text, true, false, false, false, false},
        {"code__num", column_type::integer, true, false, false, false, false},
    };
    m.register_table(union_tbl);

    sync_v2_table_schema geo_tbl;
    geo_tbl.name = "_Room_regions";
    geo_tbl.kind = table_kind::geo_list;
    m.register_table(geo_tbl);

    return m;
}

void create_test_tables(database& db) {
    ensure_sync_v2_tables(db);
    db.execute(
        "CREATE TABLE Room ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "globalId TEXT UNIQUE NOT NULL, "
        "scopeKey TEXT NOT NULL DEFAULT 'default', "
        "title TEXT, "
        "summary TEXT, "
        "count INTEGER, "
        "embedding BLOB, "
        "updatedAt REAL"
        ")");
    db.execute(
        "CREATE TABLE _Node_Node_parent ("
        "lhs TEXT NOT NULL, "
        "rhs TEXT NOT NULL, "
        "scopeKey TEXT NOT NULL DEFAULT 'default', "
        "PRIMARY KEY (lhs)"
        ")");
    db.execute(
        "CREATE TABLE _Room_Message_messages ("
        "globalId TEXT UNIQUE NOT NULL, "
        "lhs TEXT NOT NULL, "
        "rhs TEXT NOT NULL, "
        "ord TEXT COLLATE BINARY NOT NULL DEFAULT '', "
        "scopeKey TEXT NOT NULL DEFAULT 'default'"
        ")");
    db.execute(
        "CREATE TABLE _SignalUnion ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "globalId TEXT UNIQUE NOT NULL, "
        "scopeKey TEXT NOT NULL DEFAULT 'default', "
        "\"case\" TEXT NOT NULL, "
        "text__body TEXT, "
        "code__num INTEGER"
        ")");
    db.execute(
        "CREATE TABLE _Room_regions ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "parent_id TEXT NOT NULL, "
        "minLat REAL NOT NULL, "
        "maxLat REAL NOT NULL, "
        "minLon REAL NOT NULL, "
        "maxLon REAL NOT NULL, "
        "scopeKey TEXT NOT NULL DEFAULT 'default'"
        ")");
}

struct room_snapshot {
    bool exists = false;
    std::string title;
    std::string summary;
    int64_t count = 0;
    std::vector<uint8_t> embedding;
    double updated_at = 0.0;
    std::vector<uint8_t> meta_blob;
    int64_t deleted_hlc = 0;

    bool operator==(const room_snapshot& o) const {
        return exists == o.exists && title == o.title && summary == o.summary &&
               count == o.count && embedding == o.embedding &&
               updated_at == o.updated_at && meta_blob == o.meta_blob &&
               deleted_hlc == o.deleted_hlc;
    }
};

room_snapshot read_room(database& db, const l_uuid& gid) {
    room_snapshot snap;
    const auto rows = db.query(
        "SELECT title, summary, count, embedding, updatedAt FROM Room WHERE globalId = ?",
        {gid.to_string()});
    if (!rows.empty()) {
        snap.exists = true;
        if (auto* s = std::get_if<std::string>(&rows[0].at("title"))) snap.title = *s;
        if (auto* s = std::get_if<std::string>(&rows[0].at("summary"))) snap.summary = *s;
        if (auto* v = std::get_if<int64_t>(&rows[0].at("count"))) snap.count = *v;
        if (auto* b = std::get_if<std::vector<uint8_t>>(&rows[0].at("embedding"))) snap.embedding = *b;
        if (auto* d = std::get_if<double>(&rows[0].at("updatedAt"))) snap.updated_at = *d;
    }
    const auto meta_rows = db.query(
        "SELECT deleted_hlc, col_hlcs FROM _lattice_hlc_meta WHERE table_name = 'Room' AND global_id = ?",
        {std::vector<uint8_t>(gid.bytes.begin(), gid.bytes.end())});
    if (!meta_rows.empty()) {
        snap.deleted_hlc = std::get<int64_t>(meta_rows[0].at("deleted_hlc"));
        snap.meta_blob = std::get<std::vector<uint8_t>>(meta_rows[0].at("col_hlcs"));
    }
    return snap;
}

TEST(SyncV2ConvergenceTests, SixPermutationThreePeerHLCPerColumnConvergence) {
    const auto schema = make_test_schema();
    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const uint64_t cid_summary = schema.local_col_id("Room", "summary");
    const uint64_t cid_count = schema.local_col_id("Room", "count");
    const uint64_t cid_emb = schema.local_col_id("Room", "embedding");
    const uint64_t cid_upd = schema.local_col_id("Room", "updatedAt");

    const l_uuid gid = l_uuid::from_string("11111111-2222-3333-4444-555555555555");
    const hlc_t h_base = pack_hlc(1'700'000'000'000ULL, 0);
    const hlc_t h_tie = pack_hlc(1'700'000'001'000ULL, 0);
    const hlc_t h_newer = pack_hlc(1'700'000'002'000ULL, 0);

    const uint32_t actor_a = 0x10000001u;
    const uint32_t actor_b = 0x20000002u;  // Wins exact HLC tie on title against actor_a!
    const uint32_t actor_c = 0x05000005u;  // Lower actor_hash, higher HLC on summary & embedding

    const instruction base_insert{instr_insert_object{
        tid, gid, h_base, actor_a,
        {
            {cid_title, wire_value{std::string("init")}, h_base, actor_a},
            {cid_summary, wire_value{std::string("init")}, h_base, actor_a},
            {cid_count, wire_value{int64_t{0}}, h_base, actor_a},
            {cid_emb, wire_value{float32_vec{{0.0f, 0.0f}}}, h_base, actor_a},
            {cid_upd, wire_value{timestamp_f64{1000.0}}, h_base, actor_a},
        }
    }};

    const std::array<instruction, 3> peer_ops = {
        instruction{instr_update_columns{tid, gid, {
            {cid_title, wire_value{std::string("title-A")}, h_tie, actor_a},
            {cid_count, wire_value{int64_t{42}}, h_tie, actor_a},
        }}},
        instruction{instr_update_columns{tid, gid, {
            {cid_title, wire_value{std::string("title-B-wins-tie")}, h_tie, actor_b},
            {cid_summary, wire_value{std::string("summary-B")}, h_tie, actor_b},
        }}},
        instruction{instr_update_columns{tid, gid, {
            {cid_summary, wire_value{std::string("summary-C-wins-hlc")}, h_newer, actor_c},
            {cid_emb, wire_value{float32_vec{{0.5f, -0.25f}}}, h_newer, actor_c},
            {cid_upd, wire_value{timestamp_f64{2000.25}}, h_newer, actor_c},
        }}},
    };

    std::array<int, 3> perm = {0, 1, 2};
    std::optional<room_snapshot> reference;
    int perm_count = 0;

    do {
        database db(":memory:");
        create_test_tables(db);
        sync_v2_applier::apply_instruction(db, schema, "room:inc-42", base_insert);
        for (int idx : perm) {
            sync_v2_applier::apply_instruction(db, schema, "room:inc-42", peer_ops[static_cast<size_t>(idx)]);
        }

        const room_snapshot snap = read_room(db, gid);
        ASSERT_TRUE(snap.exists);
        EXPECT_EQ(snap.title, "title-B-wins-tie");
        EXPECT_EQ(snap.summary, "summary-C-wins-hlc");
        EXPECT_EQ(snap.count, 42);
        EXPECT_EQ(snap.updated_at, 2000.25);
        EXPECT_EQ(snap.embedding.size(), 8u);

        if (!reference.has_value()) {
            reference = snap;
        } else {
            EXPECT_EQ(snap, *reference) << "Divergence on permutation #" << perm_count;
        }
        ++perm_count;
    } while (std::next_permutation(perm.begin(), perm.end()));

    EXPECT_EQ(perm_count, 6);
}

TEST(SyncV2ConvergenceTests, DeleteWinsOverPartialUpdateAndFullInsertResurrectionAllPermutations) {
    const auto schema = make_test_schema();
    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const uint64_t cid_summary = schema.local_col_id("Room", "summary");
    const uint64_t cid_count = schema.local_col_id("Room", "count");
    const l_uuid gid = l_uuid::from_string("aaaaaaaa-0000-1111-2222-333333333333");

    const hlc_t h_create = pack_hlc(1'700'000'000'100ULL, 0);
    const hlc_t h_del = pack_hlc(1'700'000'000'105ULL, 0);
    const hlc_t h_upd1 = pack_hlc(1'700'000'000'110ULL, 0);  // Even higher HLC than delete!
    const hlc_t h_upd2 = pack_hlc(1'700'000'000'120ULL, 0);
    const hlc_t h_resurrect = pack_hlc(1'700'000'000'200ULL, 0);

    const instruction base_ins{instr_insert_object{
        tid, gid, h_create, 1u,
        {
            {cid_title, wire_value{std::string("v1")}, h_create, 1u},
            {cid_summary, wire_value{std::string("s1")}, h_create, 1u},
            {cid_count, wire_value{int64_t{1}}, h_create, 1u},
        }
    }};

    // Part 1: 6 permutations of {Update1(110), Erase(105), Update2(120)} after base Insert(100)
    // Delete-Wins guarantees ALL 6 permutations end up DELETED (zero half-populated zombies!).
    const std::array<instruction, 3> del_race = {
        instruction{instr_update_columns{tid, gid, {{cid_title, wire_value{std::string("zombie-A")}, h_upd1, 2u}}}},
        instruction{instr_erase_object{tid, gid, h_del, 3u}},
        instruction{instr_update_columns{tid, gid, {{cid_summary, wire_value{std::string("zombie-B")}, h_upd2, 4u}}}},
    };

    std::array<int, 3> perm = {0, 1, 2};
    std::optional<room_snapshot> del_ref;
    do {
        database db(":memory:");
        create_test_tables(db);
        sync_v2_applier::apply_instruction(db, schema, "room:1", base_ins);
        for (int i : perm) {
            sync_v2_applier::apply_instruction(db, schema, "room:1", del_race[static_cast<size_t>(i)]);
        }
        const room_snapshot snap = read_room(db, gid);
        EXPECT_FALSE(snap.exists) << "Delete-Wins violated: partial UpdateColumns resurrected tombstoned row!";
        EXPECT_EQ(snap.deleted_hlc, static_cast<int64_t>(h_del));
        if (!del_ref) del_ref = snap;
        else EXPECT_EQ(snap, *del_ref);
    } while (std::next_permutation(perm.begin(), perm.end()));

    // Part 2: 6 permutations of {Insert(100), Erase(105), FullResurrectInsert(200)}
    // Only full InsertObject with hlc > deleted_hlc resurrects; ALL 6 converge to LIVE!
    const std::array<instruction, 3> resurrect_race = {
        base_ins,
        instruction{instr_erase_object{tid, gid, h_del, 3u}},
        instruction{instr_insert_object{
            tid, gid, h_resurrect, 5u,
            {
                {cid_title, wire_value{std::string("reborn")}, h_resurrect, 5u},
                {cid_summary, wire_value{std::string("clean")}, h_resurrect, 5u},
                {cid_count, wire_value{int64_t{99}}, h_resurrect, 5u},
            }
        }},
    };

    perm = {0, 1, 2};
    std::optional<room_snapshot> res_ref;
    do {
        database db(":memory:");
        create_test_tables(db);
        for (int i : perm) {
            sync_v2_applier::apply_instruction(db, schema, "room:1", resurrect_race[static_cast<size_t>(i)]);
        }
        const room_snapshot snap = read_room(db, gid);
        ASSERT_TRUE(snap.exists);
        EXPECT_EQ(snap.title, "reborn");
        EXPECT_EQ(snap.summary, "clean");
        EXPECT_EQ(snap.count, 99);
        if (!res_ref) res_ref = snap;
        else EXPECT_EQ(snap, *res_ref);
    } while (std::next_permutation(perm.begin(), perm.end()));
}

TEST(SyncV2ConvergenceTests, SetLinkSingleParentLWWVsLinkListFractionalOrd) {
    const auto schema = make_test_schema();
    const uint64_t set_link_tid = schema.local_table_id("_Node_Node_parent");
    const uint64_t list_link_tid = schema.local_table_id("_Room_Message_messages");

    // --- SetLink: 3 peers concurrently reparent the same child node ---
    const l_uuid child = l_uuid::from_string("00000000-0000-0000-0000-000000000001");
    const l_uuid parent_a = l_uuid::from_string("00000000-0000-0000-0000-00000000000a");
    const l_uuid parent_b = l_uuid::from_string("00000000-0000-0000-0000-00000000000b");
    const l_uuid parent_c = l_uuid::from_string("00000000-0000-0000-0000-00000000000c");

    const hlc_t h1 = pack_hlc(1'700'000'001'000ULL, 0);
    const hlc_t h2 = pack_hlc(1'700'000'002'000ULL, 0);

    const std::array<instruction, 3> reparents = {
        instruction{instr_set_link{set_link_tid, child, parent_a, 0, h1, 10u}},
        instruction{instr_set_link{set_link_tid, child, parent_b, 0, h2, 20u}},
        instruction{instr_set_link{set_link_tid, child, parent_c, 0, h2, 30u}},  // Wins tie (h2, 30 > 20)
    };

    std::array<int, 3> perm = {0, 1, 2};
    do {
        database db(":memory:");
        create_test_tables(db);
        for (int i : perm) {
            sync_v2_applier::apply_instruction(db, schema, "room:tree", reparents[static_cast<size_t>(i)]);
        }
        const auto rows = db.query("SELECT rhs FROM _Node_Node_parent WHERE lhs = ?", {child.to_string()});
        // Single-parent invariant: strictly 1 row, never multi-parent corruption!
        ASSERT_EQ(rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(rows[0].at("rhs")), parent_c.to_string());

        // Clear with higher HLC deletes link cleanly
        const instruction clear_link{instr_set_link{set_link_tid, child, std::nullopt, 0, pack_hlc(1'700'000'003'000ULL, 0), 1u}};
        sync_v2_applier::apply_instruction(db, schema, "room:tree", clear_link);
        EXPECT_TRUE(db.query("SELECT rhs FROM _Node_Node_parent WHERE lhs = ?", {child.to_string()}).empty());
    } while (std::next_permutation(perm.begin(), perm.end()));

    // --- LinkList: 3 peers concurrently insert between "V" and "V1" + move + erase ---
    const l_uuid room_id = l_uuid::from_string("10000000-0000-0000-0000-000000000001");
    const l_uuid l_base1 = l_uuid::from_string("20000000-0000-0000-0000-000000000001");
    const l_uuid l_base2 = l_uuid::from_string("20000000-0000-0000-0000-000000000002");
    const l_uuid l_p1 = l_uuid::from_string("20000000-0000-0000-0000-000000000011");
    const l_uuid l_p2 = l_uuid::from_string("20000000-0000-0000-0000-000000000012");
    const l_uuid l_p3 = l_uuid::from_string("20000000-0000-0000-0000-000000000013");

    const l_uuid m_base1 = l_uuid::from_string("30000000-0000-0000-0000-000000000001");
    const l_uuid m_base2 = l_uuid::from_string("30000000-0000-0000-0000-000000000002");
    const l_uuid m_p1 = l_uuid::from_string("30000000-0000-0000-0000-000000000011");
    const l_uuid m_p2 = l_uuid::from_string("30000000-0000-0000-0000-000000000012");
    const l_uuid m_p3 = l_uuid::from_string("30000000-0000-0000-0000-000000000013");

    const std::string ord_p1 = fractional_index::midpoint_for_actor("V", "V1", hlc_actor_hash("peer-1"));
    const std::string ord_p2 = fractional_index::midpoint_for_actor("V", "V1", hlc_actor_hash("peer-2"));
    const std::string ord_p3 = fractional_index::midpoint_for_actor("V", "V1", hlc_actor_hash("peer-3"));

    const std::array<instruction, 3> list_ops = {
        instruction{instr_link_list_insert{list_link_tid, l_p1, room_id, m_p1, 0, ord_p1, h1, 1u}},
        instruction{instr_link_list_insert{list_link_tid, l_p2, room_id, m_p2, 0, ord_p2, h1, 2u}},
        instruction{instr_link_list_insert{list_link_tid, l_p3, room_id, m_p3, 0, ord_p3, h1, 3u}},
    };

    perm = {0, 1, 2};
    std::vector<std::string> expected_order;
    do {
        database db(":memory:");
        create_test_tables(db);
        sync_v2_applier::apply_instruction(db, schema, "room:1",
            instruction{instr_link_list_insert{list_link_tid, l_base1, room_id, m_base1, 0, "V", pack_hlc(1000, 0), 1u}});
        sync_v2_applier::apply_instruction(db, schema, "room:1",
            instruction{instr_link_list_insert{list_link_tid, l_base2, room_id, m_base2, 0, "V1", pack_hlc(1000, 1), 1u}});
        for (int i : perm) {
            sync_v2_applier::apply_instruction(db, schema, "room:1", list_ops[static_cast<size_t>(i)]);
        }

        const auto rows = db.query(
            "SELECT rhs, ord FROM _Room_Message_messages WHERE lhs = ? ORDER BY ord COLLATE BINARY ASC, rhs ASC",
            {room_id.to_string()});
        ASSERT_EQ(rows.size(), 5u);
        EXPECT_EQ(std::get<std::string>(rows.front().at("rhs")), m_base1.to_string());
        EXPECT_EQ(std::get<std::string>(rows.back().at("rhs")), m_base2.to_string());

        std::vector<std::string> order;
        for (const auto& r : rows) order.push_back(std::get<std::string>(r.at("rhs")));
        if (expected_order.empty()) expected_order = order;
        else EXPECT_EQ(order, expected_order);

        // Move l_base2 before l_base1, and erase l_p2
        const std::string before_v = fractional_index::midpoint("", "V");
        sync_v2_applier::apply_instruction(db, schema, "room:1",
            instruction{instr_link_list_move{list_link_tid, l_base2, room_id, before_v, h2, 1u}});
        sync_v2_applier::apply_instruction(db, schema, "room:1",
            instruction{instr_link_list_erase{list_link_tid, l_p2, room_id, h2, 2u}});

        const auto after_rows = db.query(
            "SELECT rhs FROM _Room_Message_messages WHERE lhs = ? ORDER BY ord COLLATE BINARY ASC, rhs ASC",
            {room_id.to_string()});
        ASSERT_EQ(after_rows.size(), 4u);
        EXPECT_EQ(std::get<std::string>(after_rows.front().at("rhs")), m_base2.to_string());
    } while (std::next_permutation(perm.begin(), perm.end()));
}

TEST(SyncV2ConvergenceTests, OutboxV2CoalescingAndZeroRowAckTruncation) {
    database db(":memory:");
    create_test_tables(db);

    const auto schema = make_test_schema();
    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const uint64_t cid_summary = schema.local_col_id("Room", "summary");
    const l_uuid gid = l_uuid::from_string("44444444-5555-6666-7777-888888888888");

    // 50 rapid streaming edits to the same (table, global_id) while in_flight == 0 -> coalesce into 1 row!
    int64_t first_tx = 0;
    for (int i = 1; i <= 50; ++i) {
        const hlc_t h = pack_hlc(1'700'000'000'000ULL + static_cast<uint64_t>(i), 0);
        const int64_t tx_id = outbox_v2::enqueue(
            db, "room:stream", h,
            {instruction{instr_update_columns{
                tid, gid,
                {{cid_title, wire_value{std::string("token-" + std::to_string(i))}, h, 1u}}
            }}});
        if (i == 1) first_tx = tx_id;
        EXPECT_EQ(tx_id, first_tx) << "Expected coalescing into single pending row at edit " << i;
    }

    EXPECT_EQ(outbox_v2::count(db, "room:stream"), 1);
    auto rows = outbox_v2::read_all(db, "room:stream");
    ASSERT_EQ(rows.size(), 1u);
    ASSERT_EQ(rows[0].instructions.size(), 1u);
    const auto& coalesced_upd = std::get<instr_update_columns>(rows[0].instructions[0].payload);
    ASSERT_EQ(coalesced_upd.columns.size(), 1u);
    EXPECT_EQ(std::get<std::string>(coalesced_upd.columns[0].value.storage), "token-50");

    // Claim row 1 (marks in_flight = 1)
    auto claimed = outbox_v2::claim_pending(db);
    ASSERT_EQ(claimed.size(), 1u);
    EXPECT_EQ(claimed[0].tx_id, first_tx);

    // Subsequent edits while row 1 is in_flight MUST create a NEW row (never mutate in-flight row!)
    const hlc_t h51 = pack_hlc(1'700'000'000'051ULL, 0);
    const int64_t second_tx = outbox_v2::enqueue(
        db, "room:stream", h51,
        {instruction{instr_update_columns{
            tid, gid,
            {{cid_summary, wire_value{std::string("after-inflight")}, h51, 1u}}
        }}});
    EXPECT_GT(second_tx, first_tx);
    EXPECT_EQ(outbox_v2::count(db, "room:stream"), 2);

    // Enqueue a separate scope row and verify scoped ACK does not clobber it
    const int64_t other_tx = outbox_v2::enqueue(
        db, "room:other", pack_hlc(1'700'000'000'052ULL, 0),
        {instruction{instr_update_columns{
            tid, gid,
            {{cid_title, wire_value{std::string("other-scope")}, pack_hlc(1'700'000'000'052ULL, 0), 1u}}
        }}});
    EXPECT_GT(other_tx, second_tx);

    // AssertCondition transaction MUST NOT coalesce with pending row
    const int64_t cas_tx = outbox_v2::enqueue(
        db, "room:stream", pack_hlc(1'700'000'000'053ULL, 0),
        {
            instruction{instr_assert_condition{tid, gid, cid_title, wire_value{std::string("token-50")}}},
            instruction{instr_update_columns{tid, gid, {{cid_title, wire_value{std::string("cas-win")}, pack_hlc(1'700'000'000'053ULL, 0), 1u}}}},
        });
    EXPECT_GT(cas_tx, other_tx);
    EXPECT_EQ(outbox_v2::count(db, "room:stream"), 3);

    // ACK row 1 of room:stream -> deletes row 1 only; row 2, cas_tx, and room:other remain
    EXPECT_EQ(outbox_v2::ack_through(db, "room:stream", first_tx), 1);
    EXPECT_EQ(outbox_v2::count(db, "room:stream"), 2);
    EXPECT_EQ(outbox_v2::count(db, "room:other"), 1);

    // ACK through cas_tx for room:stream and other_tx for room:other -> 0 rows at rest!
    EXPECT_EQ(outbox_v2::ack_through(db, "room:stream", cas_tx), 2);
    EXPECT_EQ(outbox_v2::ack_through(db, "room:other", other_tx), 1);
    EXPECT_EQ(outbox_v2::count(db), 0);
}

TEST(SyncV2ConvergenceTests, SynchronizerV2EndToEndBootstrapEphemeralAndEvict) {
    database db(":memory:");
    create_test_tables(db);
    auto schema = make_test_schema();

    int64_t fake_now_ms = 1'700'000'000'000LL;
    auto transport = std::make_unique<mock_sync_transport>();
    mock_sync_transport* mock = transport.get();

    sync_v2_config cfg;
    cfg.websocket_url = "wss://sync.example.com/sync/v2";
    cfg.auth_mode = auth_mode::transport_managed;
    cfg.auth_token = "must-not-be-sent-in-transport-managed";
    cfg.client_id = "mac-unit-test";
    cfg.initial_scopes = {"room:cold"};
    cfg.wall_clock = [&]() { return fake_now_ms; };

    synchronizer_v2 sync(db, schema, cfg, std::move(transport));

    // Seed a stale local row in room:cold AND an unrelated row in room:other
    const l_uuid stale_id = l_uuid::from_string("99999999-0000-0000-0000-000000000001");
    const l_uuid keep_id = l_uuid::from_string("99999999-0000-0000-0000-000000000002");
    const l_uuid fresh_id = l_uuid::from_string("99999999-0000-0000-0000-000000000003");
    const l_uuid local_pending_id = l_uuid::from_string("99999999-0000-0000-0000-000000000004");
    const uint64_t local_room_tid = schema.local_table_id("Room");
    const uint64_t local_title_cid = schema.local_col_id("Room", "title");
    const uint64_t local_count_cid = schema.local_col_id("Room", "count");

    db.execute("INSERT INTO Room (globalId, scopeKey, title, count) VALUES (?, 'room:cold', 'stale', 1)", {stale_id.to_string()});
    db.execute("INSERT INTO Room (globalId, scopeKey, title, count) VALUES (?, 'room:other', 'untouched', 7)", {keep_id.to_string()});

    // Queue an offline local mutation in room:cold BEFORE connecting
    const hlc_t h_offline = sync.clock().tick_local().raw;
    const int64_t offline_tx = sync.enqueue_local_tx(
        "room:cold",
        {instruction{instr_insert_object{
            local_room_tid, local_pending_id, h_offline, sync.clock().actor_hash(),
            {{local_title_cid, wire_value{std::string("offline-draft")}, h_offline, sync.clock().actor_hash()}}
        }}},
        true);
    EXPECT_GT(offline_tx, 0);

    // Track callbacks
    size_t bootstrap_completed = 0;
    uint64_t bootstrap_wm = 0;
    std::vector<msg_ephemeral_delta> received_ephemerals;
    std::vector<msg_nack> received_nacks;
    std::vector<msg_scope_revoked> received_revocations;
    sync.set_on_bootstrap_complete([&](const std::string&, uint64_t wm, size_t) {
        ++bootstrap_completed;
        bootstrap_wm = wm;
    });
    sync.set_on_ephemeral_delta([&](const msg_ephemeral_delta& d) { received_ephemerals.push_back(d); });
    sync.set_on_nack([&](const msg_nack& n) { received_nacks.push_back(n); });
    sync.set_on_scope_revoked([&](const msg_scope_revoked& r) { received_revocations.push_back(r); });

    // 1. Connect -> verify HELLO(transport_managed) omits bearer token
    sync.connect();
    EXPECT_EQ(sync.state(), sync_v2_state::awaiting_hello_ack);
    auto sent = mock->get_sent_messages();
    ASSERT_EQ(sent.size(), 1u);
    const frame hello_f = decode_frame(sent[0].data);
    ASSERT_EQ(hello_f.opcode(), frame_opcode::hello);
    const auto& hello_msg = std::get<msg_hello>(hello_f.message);
    EXPECT_EQ(hello_msg.mode, auth_mode::transport_managed);
    EXPECT_TRUE(hello_msg.auth_token.empty());
    mock->clear_sent_messages();

    // 2. Server sends HELLO_ACK with REMAPPED server intern IDs (Room=100, title=201, count=202)
    //    AND a maliciously far-future HLC (+10 min) to verify +300s drift clamp!
    const hlc_t srv_far_hlc = pack_hlc(static_cast<uint64_t>(fake_now_ms + 600'000), 0);
    msg_hello_ack hack;
    hack.server_hlc = srv_far_hlc;
    hack.server_actor_hash = 0x5E000001u;
    hack.negotiated_flags = kCapIntern | kCapEphemeral;
    hack.max_frame_bytes = kMaxUncompressedFrameBytes;
    hack.tables = {
        {100, "Room", table_kind::model, {{201, "title"}, {202, "count"}, {203, "summary"}}},
        {101, "_Node_Node_parent", table_kind::link_to_one, {}},
        {102, "_Room_Message_messages", table_kind::link_list, {}},
        {103, "_SignalUnion", table_kind::union_table, {{301, "text__body"}, {302, "code__num"}}},
        {104, "_Room_regions", table_kind::geo_list, {}},
    };
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{kFlagIntern, 1, hack})));

    EXPECT_TRUE(sync.is_ready());
    // Verify clock clamped at fake_now_ms + 300,000 ms!
    EXPECT_EQ(hlc_physical_ms(sync.clock().now_raw()), static_cast<uint64_t>(fake_now_ms + kHlcMaxFutureDriftMs));

    // Verify SUBSCRIBE and remapped UPLOAD_TX were sent!
    sent = mock->get_sent_messages();
    ASSERT_EQ(sent.size(), 2u);
    const frame sub_f = decode_frame(sent[0].data);
    ASSERT_EQ(sub_f.opcode(), frame_opcode::subscribe);
    const frame up_f = decode_frame(sent[1].data);
    ASSERT_EQ(up_f.opcode(), frame_opcode::upload_tx);
    const auto& up_msg = std::get<msg_upload_tx>(up_f.message);
    EXPECT_EQ(up_msg.tx_id, static_cast<uint64_t>(offline_tx));
    // Verify table_id and col_id were remapped to server IDs 100 / 201!
    const auto& up_ins = std::get<instr_insert_object>(up_msg.instructions[0].payload);
    EXPECT_EQ(up_ins.table_id, 100u);
    EXPECT_EQ(up_ins.columns[0].col_id, 201u);
    mock->clear_sent_messages();

    // 3. Server sends SUB_ACK(BOOTSTRAP) + BOOTSTRAP_BEGIN..CHUNK..END(watermark=500)
    const hlc_t snap_hlc = pack_hlc(static_cast<uint64_t>(fake_now_ms + 1000), 0);
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 1, msg_sub_ack{{{"room:cold", sub_status::bootstrap, 500, ""}}}
    })));
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_bootstrap_begin{"room:cold", 500, snap_hlc, 1}
    })));
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_bootstrap_chunk{
            "room:cold", 0,
            {instruction{instr_insert_object{
                100, fresh_id, snap_hlc, 0x5E000001u,
                {
                    {201, wire_value{std::string("bootstrapped-row")}, snap_hlc, 0x5E000001u},
                    {202, wire_value{int64_t{77}}, snap_hlc, 0x5E000001u},
                }
            }}}
        }
    })));
    // Mid-bootstrap: stale row is STILL intact (atomic replacement only on BOOTSTRAP_END!)
    EXPECT_TRUE(read_room(db, stale_id).exists);
    EXPECT_FALSE(read_room(db, fresh_id).exists);

    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_bootstrap_end{"room:cold", 500}
    })));

    // Post-bootstrap: atomic replacement completed!
    EXPECT_EQ(bootstrap_completed, 1u);
    EXPECT_EQ(bootstrap_wm, 500u);
    EXPECT_FALSE(read_room(db, stale_id).exists);           // stale row evicted
    EXPECT_TRUE(read_room(db, fresh_id).exists);            // fresh snapshot row materialized
    EXPECT_EQ(read_room(db, fresh_id).title, "bootstrapped-row");
    EXPECT_TRUE(read_room(db, local_pending_id).exists);    // pending un-ACKed local edit preserved!
    EXPECT_TRUE(read_room(db, keep_id).exists);             // other scope untouched!
    auto scope_rec = sync.get_scope_record("room:cold");
    ASSERT_TRUE(scope_rec.has_value());
    EXPECT_EQ(scope_rec->watermark_seq, 500u);
    EXPECT_EQ(scope_rec->state, scope_state::active);

    // 4. Server ACKs offline_tx -> outbox truncates to 0 rows!
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 2, msg_ack{static_cast<uint64_t>(offline_tx), "room:cold", 501, snap_hlc}
    })));
    EXPECT_EQ(outbox_v2::count(db), 0);
    EXPECT_EQ(sync.get_scope_record("room:cold")->watermark_seq, 501u);

    // 5. Ephemeral 20Hz token streaming: ZERO SQLite statements executed on send or receive!
    const uint64_t stmts_before = database::thread_statement_count();
    const l_uuid stream_id = l_uuid::from_string("eeeeeeee-1111-2222-3333-444444444444");
    EXPECT_TRUE(sync.send_ephemeral_delta("room:cold", stream_id, 1, {'t', 'o', 'k'}));
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_ephemeral_delta{"room:cold", stream_id, 2, {'o', 'u', 't'}}
    })));
    EXPECT_EQ(database::thread_statement_count(), stmts_before);
    EXPECT_EQ(outbox_v2::count(db), 0);
    ASSERT_EQ(received_ephemerals.size(), 1u);
    EXPECT_EQ(received_ephemerals[0].seq, 2u);
    EXPECT_EQ(received_ephemerals[0].payload, (std::vector<uint8_t>{'o', 'u', 't'}));
    mock->clear_sent_messages();

    // 6. AssertCondition evaluation + NACK(CAS_CONFLICT) handling
    EXPECT_TRUE(sync_v2_applier::evaluate_assert_condition(
        db, sync.schema(), instr_assert_condition{100, fresh_id, 202, wire_value{int64_t{77}}}, true));
    EXPECT_FALSE(sync_v2_applier::evaluate_assert_condition(
        db, sync.schema(), instr_assert_condition{100, fresh_id, 202, wire_value{int64_t{999}}}, true));

    const int64_t cas_tx = sync.enqueue_local_tx(
        "room:cold",
        {instruction{instr_assert_condition{local_room_tid, fresh_id, local_count_cid, wire_value{int64_t{999}}}}},
        false);
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 3, msg_nack{static_cast<uint64_t>(cas_tx), "room:cold", nack_code::cas_conflict, "stale count", 0}
    })));
    ASSERT_EQ(received_nacks.size(), 1u);
    EXPECT_EQ(received_nacks[0].code, nack_code::cas_conflict);
    EXPECT_EQ(outbox_v2::count(db), 0);  // Dropped permanent CAS failure

    // 7. ScopeExit evicts locally without deleting upstream or leaving permanent tombstone
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_stream_tx{
            "room:cold", 502, pack_hlc(static_cast<uint64_t>(fake_now_ms + 2000), 0), 0x5E000001u,
            {instruction{instr_scope_exit{100, fresh_id, "local:private", pack_hlc(static_cast<uint64_t>(fake_now_ms + 2000), 0), 0x5E000001u}}}
        }
    })));
    EXPECT_FALSE(read_room(db, fresh_id).exists);
    EXPECT_EQ(read_room(db, fresh_id).deleted_hlc, 0);  // NOT tombstoned!
    EXPECT_EQ(outbox_v2::count(db), 0);

    // 8. Cold-scope evict_scope: outbox-suppressed local delete + watermark=0 + UNSUBSCRIBE sent
    mock->clear_sent_messages();
    sync.evict_scope("room:cold");
    EXPECT_FALSE(read_room(db, local_pending_id).exists);
    EXPECT_TRUE(read_room(db, keep_id).exists);  // Other scope still intact!
    EXPECT_EQ(sync.get_scope_record("room:cold")->watermark_seq, 0u);
    EXPECT_EQ(outbox_v2::count(db), 0);  // EVICT != DELETE: zero outbox rows created!

    const auto evict_sent = mock->get_sent_messages();
    ASSERT_EQ(evict_sent.size(), 1u);
    EXPECT_EQ(decode_frame(evict_sent[0].data).opcode(), frame_opcode::unsubscribe);

    // 9. AUTH_REFRESH + SCOPE_REVOKED
    mock->clear_sent_messages();
    EXPECT_TRUE(sync.refresh_auth(auth_mode::bearer, "new-jwt-token"));
    ASSERT_EQ(mock->get_sent_messages().size(), 1u);
    EXPECT_EQ(decode_frame(mock->get_sent_messages()[0].data).opcode(), frame_opcode::auth_refresh);

    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_scope_revoked{"room:other", scope_revoked_reason::access_revoked, "kicked"}
    })));
    ASSERT_EQ(received_revocations.size(), 1u);
    EXPECT_FALSE(read_room(db, keep_id).exists);
}

TEST(SyncV2ConvergenceTests, UnionGeoScopeEnterSubInstructionsAndZeroOrphanEvict) {
    database db(":memory:");
    create_test_tables(db);
    const auto schema = make_test_schema();

    const uint64_t room_tid = schema.local_table_id("Room");
    const uint64_t title_cid = schema.local_col_id("Room", "title");
    const uint64_t link1_tid = schema.local_table_id("_Node_Node_parent");
    const uint64_t linkn_tid = schema.local_table_id("_Room_Message_messages");
    const uint64_t union_tid = schema.local_table_id("_SignalUnion");
    const uint64_t body_cid = schema.local_col_id("_SignalUnion", "text__body");
    const uint64_t num_cid = schema.local_col_id("_SignalUnion", "code__num");
    const uint64_t geo_tid = schema.local_table_id("_Room_regions");

    const l_uuid u_room = l_uuid::from_string("70000000-0000-0000-0000-000000000001");
    const l_uuid u_parent = l_uuid::from_string("70000000-0000-0000-0000-000000000002");
    const l_uuid u_msg = l_uuid::from_string("70000000-0000-0000-0000-000000000003");
    const l_uuid u_link = l_uuid::from_string("70000000-0000-0000-0000-000000000004");
    const l_uuid u_union = l_uuid::from_string("70000000-0000-0000-0000-000000000005");
    const l_uuid u_other_room = l_uuid::from_string("70000000-0000-0000-0000-000000000099");

    const hlc_t h1 = pack_hlc(1'700'000'100'000ULL, 0);
    const hlc_t h2 = pack_hlc(1'700'000'200'000ULL, 0);

    // Seed an unrelated scope row to verify eviction never touches sibling scopes
    sync_v2_applier::apply_instruction(
        db, schema, "graph:keep",
        instruction{instr_insert_object{
            room_tid, u_other_room, h1, 1u,
            {{title_cid, wire_value{std::string("keep-me")}, h1, 1u}}
        }});

    // ScopeEnter with ALL 4 allowed sub-instructions (SetLink, LinkListInsert, UnionUpsert, GeoListReplace)
    instr_scope_enter enter;
    enter.table_id = room_tid;
    enter.global_id = u_room;
    enter.from_scope_key = "local:private";
    enter.enter_hlc = h1;
    enter.actor_hash = 1u;
    enter.columns = {{title_cid, wire_value{std::string("SharedGraph")}, h1, 1u}};
    enter.sub_instructions.push_back(instruction{instr_set_link{link1_tid, u_room, u_parent, 0, h1, 1u}});
    enter.sub_instructions.push_back(instruction{instr_link_list_insert{linkn_tid, u_link, u_room, u_msg, 0, "V", h1, 1u}});
    enter.sub_instructions.push_back(instruction{instr_union_upsert{
        union_tid, u_union, "text", h1, 1u, {{body_cid, wire_value{std::string("alpha")}, h1, 1u}}
    }});
    enter.sub_instructions.push_back(instruction{instr_geo_list_replace{
        geo_tid, u_room, h1, 1u, {geo_bounds{37.0, 38.0, -123.0, -122.0}, geo_bounds::point(40.7, -74.0)}
    }});

    EXPECT_TRUE(sync_v2_applier::apply_instruction(db, schema, "graph:shared", instruction{enter}));

    // Verify all 5 tables populated
    EXPECT_EQ(db.query("SELECT 1 FROM Room WHERE scopeKey = 'graph:shared'").size(), 1u);
    EXPECT_EQ(db.query("SELECT 1 FROM _Node_Node_parent WHERE scopeKey = 'graph:shared'").size(), 1u);
    EXPECT_EQ(db.query("SELECT 1 FROM _Room_Message_messages WHERE scopeKey = 'graph:shared'").size(), 1u);
    EXPECT_EQ(db.query("SELECT 1 FROM _SignalUnion WHERE scopeKey = 'graph:shared'").size(), 1u);
    EXPECT_EQ(db.query("SELECT 1 FROM _Room_regions WHERE scopeKey = 'graph:shared'").size(), 2u);

    // Whole-union LWW switches case cleanly from "text" -> "code" (no stale fields mixed from prior case)
    EXPECT_TRUE(sync_v2_applier::apply_instruction(
        db, schema, "graph:shared",
        instruction{instr_union_upsert{
            union_tid, u_union, "code", h2, 2u, {{num_cid, wire_value{int64_t{404}}, h2, 2u}}
        }}));
    const auto u_rows = db.query("SELECT \"case\", text__body, code__num FROM _SignalUnion WHERE globalId = ?",
                                 {u_union.to_string()});
    ASSERT_EQ(u_rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(u_rows[0].at("case")), "code");
    EXPECT_TRUE(std::holds_alternative<std::nullptr_t>(u_rows[0].at("text__body")));
    EXPECT_EQ(std::get<int64_t>(u_rows[0].at("code__num")), 404);

    // Older GeoListReplace loses; newer replaces list cleanly
    EXPECT_FALSE(sync_v2_applier::apply_instruction(
        db, schema, "graph:shared",
        instruction{instr_geo_list_replace{geo_tid, u_room, pack_hlc(1000, 0), 1u, {}}}));
    EXPECT_EQ(db.query("SELECT 1 FROM _Room_regions WHERE scopeKey = 'graph:shared'").size(), 2u);

    EXPECT_TRUE(sync_v2_applier::apply_instruction(
        db, schema, "graph:shared",
        instruction{instr_geo_list_replace{geo_tid, u_room, h2, 2u, {geo_bounds::point(51.5, -0.1)}}}));
    EXPECT_EQ(db.query("SELECT 1 FROM _Room_regions WHERE scopeKey = 'graph:shared'").size(), 1u);

    // Evict "graph:shared" -> ZERO orphans across ALL 5 tables AND its _lattice_hlc_meta rows;
    // "graph:keep" remains completely untouched!
    sync_v2_applier::evict_scope_local(db, schema, "graph:shared");
    EXPECT_TRUE(db.query("SELECT 1 FROM Room WHERE scopeKey = 'graph:shared'").empty());
    EXPECT_TRUE(db.query("SELECT 1 FROM _Node_Node_parent WHERE scopeKey = 'graph:shared'").empty());
    EXPECT_TRUE(db.query("SELECT 1 FROM _Room_Message_messages WHERE scopeKey = 'graph:shared'").empty());
    EXPECT_TRUE(db.query("SELECT 1 FROM _SignalUnion WHERE scopeKey = 'graph:shared'").empty());
    EXPECT_TRUE(db.query("SELECT 1 FROM _Room_regions WHERE scopeKey = 'graph:shared'").empty());
    // Only u_other_room's HLC meta remains
    EXPECT_EQ(db.query("SELECT table_name FROM _lattice_hlc_meta").size(), 1u);
    EXPECT_EQ(db.query("SELECT 1 FROM Room WHERE scopeKey = 'graph:keep'").size(), 1u);
    EXPECT_EQ(outbox_v2::count(db), 0);
}

TEST(SyncV2ConvergenceTests, AckNonContiguousWatermarkDoesNotSkipPeerCommits) {
    database db(":memory:");
    create_test_tables(db);
    auto schema = make_test_schema();
    auto transport = std::make_unique<mock_sync_transport>();
    mock_sync_transport* mock = transport.get();

    sync_v2_config cfg;
    cfg.websocket_url = "wss://sync.example.com/sync/v2";
    cfg.client_id = "peer-a";
    cfg.initial_scopes = {"room:gap"};
    synchronizer_v2 sync(db, schema, cfg, std::move(transport));

    // Seed local watermark at 50
    upsert_scope_record(db, scope_record{"room:gap", 50, scope_state::active, 0.0, false});
    sync.connect();
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 1, msg_hello_ack{pack_hlc(1000, 0), 1u, kCapIntern, kMaxUncompressedFrameBytes, {}}
    })));

    // Branch 2 SUB_ACK reports head_seq=52 before STREAM_TX(51,52) arrive -> watermark MUST stay 50!
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 2, msg_sub_ack{{{"room:gap", sub_status::stream, 52, ""}}}
    })));
    EXPECT_EQ(sync.get_scope_record("room:gap")->watermark_seq, 50u);

    // Client uploads local tx; server commits at scope_seq=53 (after peer commits 51, 52)
    // and ACKs 53 before STREAM_TX(51, 52) arrive. Watermark MUST stay 50 (no jump to 53!).
    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const l_uuid u_local = l_uuid::from_string("81000000-0000-0000-0000-000000000001");
    const l_uuid u_peer1 = l_uuid::from_string("81000000-0000-0000-0000-000000000002");
    const l_uuid u_peer2 = l_uuid::from_string("81000000-0000-0000-0000-000000000003");
    const int64_t tx1 = sync.enqueue_local_tx(
        "room:gap",
        {instruction{instr_insert_object{tid, u_local, pack_hlc(1010, 0), 1u,
                                         {{cid_title, wire_value{std::string("mine")}, pack_hlc(1010, 0), 1u}}}}},
        true);
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 3, msg_ack{static_cast<uint64_t>(tx1), "room:gap", 53, pack_hlc(1011, 0)}
    })));
    EXPECT_EQ(outbox_v2::count(db), 0);
    EXPECT_EQ(sync.get_scope_record("room:gap")->watermark_seq, 50u);

    // Contiguous peer STREAM_TX(51), STREAM_TX(52), STREAM_TX(53) advance watermark cleanly
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_stream_tx{"room:gap", 51, pack_hlc(1005, 0), 2u,
            {instruction{instr_insert_object{tid, u_peer1, pack_hlc(1005, 0), 2u,
                                             {{cid_title, wire_value{std::string("p1")}, pack_hlc(1005, 0), 2u}}}}}}
    })));
    EXPECT_EQ(sync.get_scope_record("room:gap")->watermark_seq, 51u);

    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_stream_tx{"room:gap", 52, pack_hlc(1006, 0), 2u,
            {instruction{instr_insert_object{tid, u_peer2, pack_hlc(1006, 0), 2u,
                                             {{cid_title, wire_value{std::string("p2")}, pack_hlc(1006, 0), 2u}}}}}}
    })));
    EXPECT_EQ(sync.get_scope_record("room:gap")->watermark_seq, 52u);

    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_stream_tx{"room:gap", 53, pack_hlc(1010, 0), 1u, {}}
    })));
    EXPECT_EQ(sync.get_scope_record("room:gap")->watermark_seq, 53u);

    // Contiguous ACK(54) when watermark == 53 DOES advance watermark to 54
    const int64_t tx2 = sync.enqueue_local_tx(
        "room:gap",
        {instruction{instr_update_columns{tid, u_local, {{cid_title, wire_value{std::string("mine2")}, pack_hlc(1020, 0), 1u}}}}},
        true);
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 4, msg_ack{static_cast<uint64_t>(tx2), "room:gap", 54, pack_hlc(1021, 0)}
    })));
    EXPECT_EQ(sync.get_scope_record("room:gap")->watermark_seq, 54u);
}

TEST(SyncV2ConvergenceTests, StreamTxDuringActiveBootstrapIsBufferedAndReplayedAtomically) {
    database db(":memory:");
    create_test_tables(db);
    auto schema = make_test_schema();
    auto transport = std::make_unique<mock_sync_transport>();
    mock_sync_transport* mock = transport.get();

    sync_v2_config cfg;
    cfg.websocket_url = "wss://sync.example.com/sync/v2";
    cfg.client_id = "boot-race-client";
    synchronizer_v2 sync(db, schema, cfg, std::move(transport));

    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const l_uuid u_snap = l_uuid::from_string("82000000-0000-0000-0000-000000000001");
    const l_uuid u_old = l_uuid::from_string("82000000-0000-0000-0000-000000000002");
    const l_uuid u_live = l_uuid::from_string("82000000-0000-0000-0000-000000000003");

    size_t stream_cb_count = 0;
    sync.set_on_stream_tx([&](const std::string&, uint64_t, size_t) { ++stream_cb_count; });

    sync.connect();
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 1, msg_hello_ack{pack_hlc(2000, 0), 1u, kCapIntern, kMaxUncompressedFrameBytes, {}}
    })));

    // Begin bootstrap at watermark 912
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_bootstrap_begin{"room:cold", 912, pack_hlc(2000, 0), 1}
    })));
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_bootstrap_chunk{"room:cold", 0,
            {instruction{instr_insert_object{tid, u_snap, pack_hlc(2000, 0), 1u,
                                             {{cid_title, wire_value{std::string("snap")}, pack_hlc(2000, 0), 1u}}}}}}
    })));

    // Mid-bootstrap: stale STREAM_TX(911) (<= 912) and live STREAM_TX(913) (> 912) arrive!
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_stream_tx{"room:cold", 911, pack_hlc(1999, 0), 2u,
            {instruction{instr_insert_object{tid, u_old, pack_hlc(1999, 0), 2u,
                                             {{cid_title, wire_value{std::string("pre-snap")}, pack_hlc(1999, 0), 2u}}}}}}
    })));
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_stream_tx{"room:cold", 913, pack_hlc(2005, 0), 2u,
            {instruction{instr_insert_object{tid, u_live, pack_hlc(2005, 0), 2u,
                                             {{cid_title, wire_value{std::string("live-during-boot")}, pack_hlc(2005, 0), 2u}}}}}}
    })));

    // Neither snapshot nor buffered 913 is visible before BOOTSTRAP_END
    EXPECT_FALSE(read_room(db, u_snap).exists);
    EXPECT_FALSE(read_room(db, u_live).exists);
    EXPECT_EQ(stream_cb_count, 0u);

    // BOOTSTRAP_END atomically installs snapshot + replays buffered 913 -> watermark 913!
    mock->simulate_message(transport_message::from_binary(encode_frame(frame{
        kFlagIntern, 0, msg_bootstrap_end{"room:cold", 912}
    })));

    EXPECT_TRUE(read_room(db, u_snap).exists);
    EXPECT_FALSE(read_room(db, u_old).exists);   // seq 911 <= 912 dropped
    EXPECT_TRUE(read_room(db, u_live).exists);   // seq 913 replayed cleanly!
    EXPECT_EQ(read_room(db, u_live).title, "live-during-boot");
    EXPECT_EQ(sync.get_scope_record("room:cold")->watermark_seq, 913u);
    EXPECT_EQ(stream_cb_count, 1u);
}

TEST(SyncV2ConvergenceTests, ScopeExitAfterScopeEnterPreservesMovedRowAndHlcMeta) {
    database db(":memory:");
    create_test_tables(db);
    const auto schema = make_test_schema();
    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const l_uuid gid = l_uuid::from_string("83000000-0000-0000-0000-000000000001");

    const hlc_t h_init = pack_hlc(1000, 0);
    const hlc_t h_stale = pack_hlc(1040, 0);
    const hlc_t h_move = pack_hlc(1050, 0);

    // Row initially lives in scopeA
    sync_v2_applier::apply_instruction(
        db, schema, "scopeA",
        instruction{instr_insert_object{tid, gid, h_init, 1u,
                                        {{cid_title, wire_value{std::string("initial")}, h_init, 1u}}}});

    // Client subscribed to both scopeA and scopeB receives ScopeEnter(scopeB, h_move) FIRST,
    // then ScopeExit(scopeA, h_move) SECOND.
    sync_v2_applier::apply_instruction(
        db, schema, "scopeB",
        instruction{instr_scope_enter{tid, gid, "scopeA", h_move, 1u,
                                      {{cid_title, wire_value{std::string("moved-to-B")}, h_move, 1u}}, {}}});
    EXPECT_FALSE(sync_v2_applier::apply_instruction(
        db, schema, "scopeA",
        instruction{instr_scope_exit{tid, gid, "scopeB", h_move, 1u}}));

    // Row MUST still exist in scopeB AND its _lattice_hlc_meta MUST be preserved!
    const auto rows = db.query("SELECT scopeKey, title FROM Room WHERE globalId = ?", {gid.to_string()});
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(rows[0].at("scopeKey")), "scopeB");
    EXPECT_EQ(std::get<std::string>(rows[0].at("title")), "moved-to-B");

    // Stale UpdateColumns (h_stale < h_move) MUST be rejected because HLC meta survived!
    EXPECT_FALSE(sync_v2_applier::apply_instruction(
        db, schema, "scopeB",
        instruction{instr_update_columns{tid, gid, {{cid_title, wire_value{std::string("stale-overwrite")}, h_stale, 2u}}}}));
    EXPECT_EQ(read_room(db, gid).title, "moved-to-B");
}

TEST(SyncV2ConvergenceTests, HandleHelloAckRespectsCallbackUnsubscribeAndDisconnect) {
    // Sub-case 1: on_state_change(ready) unsubscribes one initial scope -> SUBSCRIBE omits it
    {
        database db(":memory:");
        create_test_tables(db);
        auto schema = make_test_schema();
        auto transport = std::make_unique<mock_sync_transport>();
        mock_sync_transport* mock = transport.get();

        sync_v2_config cfg;
        cfg.websocket_url = "wss://sync.example.com/sync/v2";
        cfg.initial_scopes = {"room:drop", "room:keep"};
        synchronizer_v2 sync(db, schema, cfg, std::move(transport));
        sync.set_on_state_change([&](sync_v2_state st) {
            if (st == sync_v2_state::ready) {
                sync.unsubscribe({"room:drop"});
            }
        });

        sync.connect();
        mock->clear_sent_messages();
        mock->simulate_message(transport_message::from_binary(encode_frame(frame{
            kFlagIntern, 1, msg_hello_ack{pack_hlc(3000, 0), 1u, kCapIntern, kMaxUncompressedFrameBytes, {}}
        })));

        bool saw_subscribe = false;
        for (const auto& m : mock->get_sent_messages()) {
            const frame f = decode_frame(m.data);
            if (f.opcode() == frame_opcode::subscribe) {
                saw_subscribe = true;
                const auto& sub = std::get<msg_subscribe>(f.message);
                ASSERT_EQ(sub.scopes.size(), 1u);
                EXPECT_EQ(sub.scopes[0].scope_key, "room:keep");
            }
        }
        EXPECT_TRUE(saw_subscribe);
    }

    // Sub-case 2: on_state_change(ready) disconnects -> ZERO SUBSCRIBE frames sent
    {
        database db(":memory:");
        create_test_tables(db);
        auto schema = make_test_schema();
        auto transport = std::make_unique<mock_sync_transport>();
        mock_sync_transport* mock = transport.get();

        sync_v2_config cfg;
        cfg.websocket_url = "wss://sync.example.com/sync/v2";
        cfg.initial_scopes = {"room:keep"};
        synchronizer_v2 sync(db, schema, cfg, std::move(transport));
        sync.set_on_state_change([&](sync_v2_state st) {
            if (st == sync_v2_state::ready) {
                sync.disconnect();
            }
        });

        sync.connect();
        mock->clear_sent_messages();
        mock->simulate_message(transport_message::from_binary(encode_frame(frame{
            kFlagIntern, 1, msg_hello_ack{pack_hlc(3000, 0), 1u, kCapIntern, kMaxUncompressedFrameBytes, {}}
        })));
        EXPECT_TRUE(mock->get_sent_messages().empty());
    }
}

TEST(SyncV2ConvergenceTests, OutboxV2CoalescerDoesNotReorderAcrossScopeEnter) {
    database db(":memory:");
    create_test_tables(db);
    const auto schema = make_test_schema();
    const uint64_t tid = schema.local_table_id("Room");
    const uint64_t cid_title = schema.local_col_id("Room", "title");
    const l_uuid gid = l_uuid::from_string("84000000-0000-0000-0000-000000000001");

    const hlc_t h1 = pack_hlc(4001, 0);
    const hlc_t h2 = pack_hlc(4002, 0);
    const hlc_t h3 = pack_hlc(4003, 0);

    outbox_v2::enqueue(db, "room:move", h2, {
        instruction{instr_update_columns{tid, gid, {{cid_title, wire_value{std::string("v1")}, h1, 1u}}}},
        instruction{instr_scope_enter{tid, gid, "priv", h2, 1u,
                                      {{cid_title, wire_value{std::string("v2")}, h2, 1u}}, {}}},
    });
    outbox_v2::enqueue(db, "room:move", h3, {
        instruction{instr_update_columns{tid, gid, {{cid_title, wire_value{std::string("v3")}, h3, 1u}}}},
    });

    const auto rows = outbox_v2::read_all(db, "room:move");
    ASSERT_EQ(rows.size(), 1u);
    ASSERT_EQ(rows[0].instructions.size(), 2u);
    // Index 0 (pre-ScopeEnter UpdateColumns) must stay "v1"; Index 1 (ScopeEnter) receives "v3"!
    const auto& pre_upd = std::get<instr_update_columns>(rows[0].instructions[0].payload);
    EXPECT_EQ(std::get<std::string>(pre_upd.columns[0].value.storage), "v1");
    const auto& enter = std::get<instr_scope_enter>(rows[0].instructions[1].payload);
    ASSERT_EQ(enter.columns.size(), 1u);
    EXPECT_EQ(std::get<std::string>(enter.columns[0].value.storage), "v3");
}

}  // namespace
