#include "lattice/sync_v2.hpp"
#include "lattice/lattice.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <set>
#include <sstream>
#include <stdexcept>

namespace lattice {

namespace {

constexpr size_t kMaxCoalescedOutboxBytes = 2 * 1024 * 1024;  // Leave headroom below 4 MiB frame cap

std::string quote_ident(const std::string& name) {
    std::string out;
    out.reserve(name.size() + 2);
    out.push_back('"');
    for (char c : name) {
        if (c == '"') out.push_back('"');
        out.push_back(c);
    }
    out.push_back('"');
    return out;
}

double now_unix_seconds() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return std::chrono::duration<double>(now).count();
}

std::vector<uint8_t> uuid_to_blob(const uuid_t& id) {
    return std::vector<uint8_t>(id.bytes.begin(), id.bytes.end());
}

void append_u32_le(std::vector<uint8_t>& out, uint32_t v) {
    out.push_back(static_cast<uint8_t>(v & 0xFFu));
    out.push_back(static_cast<uint8_t>((v >> 8) & 0xFFu));
    out.push_back(static_cast<uint8_t>((v >> 16) & 0xFFu));
    out.push_back(static_cast<uint8_t>((v >> 24) & 0xFFu));
}

void append_u64_le(std::vector<uint8_t>& out, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        out.push_back(static_cast<uint8_t>((v >> (i * 8)) & 0xFFu));
    }
}

uint32_t read_u32_le(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) |
           (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) |
           (static_cast<uint32_t>(p[3]) << 24);
}

uint64_t read_u64_le(const uint8_t* p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(p[i]) << (i * 8);
    }
    return v;
}

wire_v2::instruction remap_single_instruction(
    const wire_v2::instruction& instr,
    const std::function<uint64_t(uint64_t)>& map_tid,
    const std::function<uint64_t(uint64_t, uint64_t)>& map_cid) {
    using namespace wire_v2;
    auto remap_cols = [&](uint64_t src_tid, const std::vector<col_mutation>& cols) {
        std::vector<col_mutation> out = cols;
        for (auto& c : out) {
            c.col_id = map_cid(src_tid, c.col_id);
        }
        return out;
    };

    switch (instr.opcode()) {
        case instr_opcode::insert_object: {
            auto v = std::get<instr_insert_object>(instr.payload);
            const uint64_t src_tid = v.table_id;
            v.table_id = map_tid(src_tid);
            v.columns = remap_cols(src_tid, v.columns);
            return instruction{std::move(v)};
        }
        case instr_opcode::update_columns: {
            auto v = std::get<instr_update_columns>(instr.payload);
            const uint64_t src_tid = v.table_id;
            v.table_id = map_tid(src_tid);
            v.columns = remap_cols(src_tid, v.columns);
            return instruction{std::move(v)};
        }
        case instr_opcode::erase_object: {
            auto v = std::get<instr_erase_object>(instr.payload);
            v.table_id = map_tid(v.table_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::set_link: {
            auto v = std::get<instr_set_link>(instr.payload);
            v.link_table_id = map_tid(v.link_table_id);
            if (v.rhs_type_id != 0) v.rhs_type_id = map_tid(v.rhs_type_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::link_list_insert: {
            auto v = std::get<instr_link_list_insert>(instr.payload);
            v.link_table_id = map_tid(v.link_table_id);
            if (v.rhs_type_id != 0) v.rhs_type_id = map_tid(v.rhs_type_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::link_list_move: {
            auto v = std::get<instr_link_list_move>(instr.payload);
            v.link_table_id = map_tid(v.link_table_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::link_list_erase: {
            auto v = std::get<instr_link_list_erase>(instr.payload);
            v.link_table_id = map_tid(v.link_table_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::union_upsert: {
            auto v = std::get<instr_union_upsert>(instr.payload);
            const uint64_t src_tid = v.union_table_id;
            v.union_table_id = map_tid(src_tid);
            v.fields = remap_cols(src_tid, v.fields);
            return instruction{std::move(v)};
        }
        case instr_opcode::geo_list_replace: {
            auto v = std::get<instr_geo_list_replace>(instr.payload);
            v.geo_table_id = map_tid(v.geo_table_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::scope_enter: {
            auto v = std::get<instr_scope_enter>(instr.payload);
            const uint64_t src_tid = v.table_id;
            v.table_id = map_tid(src_tid);
            v.columns = remap_cols(src_tid, v.columns);
            for (auto& sub : v.sub_instructions) {
                sub = remap_single_instruction(sub, map_tid, map_cid);
            }
            return instruction{std::move(v)};
        }
        case instr_opcode::scope_exit: {
            auto v = std::get<instr_scope_exit>(instr.payload);
            v.table_id = map_tid(v.table_id);
            return instruction{std::move(v)};
        }
        case instr_opcode::assert_condition: {
            auto v = std::get<instr_assert_condition>(instr.payload);
            const uint64_t src_tid = v.table_id;
            v.table_id = map_tid(src_tid);
            v.col_id = map_cid(src_tid, v.col_id);
            return instruction{std::move(v)};
        }
    }
    throw wire_v2::wire_error("unexpected instruction opcode during remap");
}

bool contains_assert_condition(const std::vector<wire_v2::instruction>& instrs) {
    for (const auto& i : instrs) {
        if (i.opcode() == wire_v2::instr_opcode::assert_condition) return true;
    }
    return false;
}

void merge_column_mutations(std::vector<wire_v2::col_mutation>& dst,
                            const std::vector<wire_v2::col_mutation>& src) {
    for (const auto& incoming : src) {
        bool found = false;
        for (auto& existing : dst) {
            if (existing.col_id == incoming.col_id) {
                if (incoming.stamp() >= existing.stamp()) {
                    existing = incoming;
                }
                found = true;
                break;
            }
        }
        if (!found) {
            dst.push_back(incoming);
        }
    }
}

bool column_values_equal(const column_value_t& a, const column_value_t& b) {
    if (a.index() == b.index()) {
        return a == b;
    }
    // Allow int64/double exact numeric match if SQLite returned affinity-coerced type
    if (std::holds_alternative<int64_t>(a) && std::holds_alternative<double>(b)) {
        return static_cast<double>(std::get<int64_t>(a)) == std::get<double>(b);
    }
    if (std::holds_alternative<double>(a) && std::holds_alternative<int64_t>(b)) {
        return std::get<double>(a) == static_cast<double>(std::get<int64_t>(b));
    }
    return false;
}

void append_value_columns(
    const std::string& col_name,
    const wire_v2::wire_value& val,
    const std::unordered_map<std::string, std::string>& table_cols,
    std::vector<std::string>& sql_cols,
    std::vector<column_value_t>& sql_params) {
    const bool has_geo_cols =
        table_cols.count(col_name + "_minLat") &&
        table_cols.count(col_name + "_maxLat") &&
        table_cols.count(col_name + "_minLon") &&
        table_cols.count(col_name + "_maxLon");
    if (has_geo_cols) {
        if (val.tag() == wire_v2::value_tag::geo_bounds_val) {
            const auto& g = std::get<geo_bounds>(val.storage);
            sql_cols.push_back(col_name + "_minLat");
            sql_params.push_back(g.min_lat);
            sql_cols.push_back(col_name + "_maxLat");
            sql_params.push_back(g.max_lat);
            sql_cols.push_back(col_name + "_minLon");
            sql_params.push_back(g.min_lon);
            sql_cols.push_back(col_name + "_maxLon");
            sql_params.push_back(g.max_lon);
            return;
        }
        if (val.is_null() && !table_cols.count(col_name)) {
            sql_cols.push_back(col_name + "_minLat");
            sql_params.push_back(nullptr);
            sql_cols.push_back(col_name + "_maxLat");
            sql_params.push_back(nullptr);
            sql_cols.push_back(col_name + "_minLon");
            sql_params.push_back(nullptr);
            sql_cols.push_back(col_name + "_maxLon");
            sql_params.push_back(nullptr);
            return;
        }
    }
    if (table_cols.count(col_name)) {
        sql_cols.push_back(col_name);
        sql_params.push_back(val.to_column_value());
    }
}

bool row_exists_by_global_id(database& db, const std::string& table_name, const std::string& gid_str) {
    const auto rows = db.query(
        "SELECT 1 AS found FROM " + quote_ident(table_name) + " WHERE globalId = ? LIMIT 1",
        {gid_str});
    return !rows.empty();
}

}  // namespace

// ============================================================================
// schema_intern_map
// ============================================================================

schema_intern_map::schema_intern_map(std::vector<sync_v2_table_schema> tables)
    : tables_(std::move(tables)) {
    rebuild_local_ids();
}

void schema_intern_map::register_table(sync_v2_table_schema table) {
    auto it = std::find_if(tables_.begin(), tables_.end(),
                           [&](const sync_v2_table_schema& t) { return t.name == table.name; });
    if (it != tables_.end()) {
        *it = std::move(table);
    } else {
        tables_.push_back(std::move(table));
    }
    rebuild_local_ids();
}

void schema_intern_map::rebuild_local_ids() {
    std::sort(tables_.begin(), tables_.end(),
              [](const sync_v2_table_schema& a, const sync_v2_table_schema& b) {
                  return a.name < b.name;
              });
    for (auto& t : tables_) {
        // Reserve col_id == 0 for system `scopeKey` so user columns start at 1.
        t.columns.erase(
            std::remove_if(t.columns.begin(), t.columns.end(),
                           [](const sync_v2_column_schema& c) { return c.name == "scopeKey"; }),
            t.columns.end());
        std::sort(t.columns.begin(), t.columns.end(),
                  [](const sync_v2_column_schema& a, const sync_v2_column_schema& b) {
                      return a.name < b.name;
                  });
    }

    name_to_local_tid_.clear();
    local_tid_to_index_.clear();
    local_col_name_to_id_.clear();
    local_col_id_to_name_.clear();

    for (size_t i = 0; i < tables_.size(); ++i) {
        const uint64_t tid = static_cast<uint64_t>(i + 1);
        name_to_local_tid_[tables_[i].name] = tid;
        local_tid_to_index_[tid] = i;
        auto& name_to_cid = local_col_name_to_id_[tid];
        auto& cid_to_name = local_col_id_to_name_[tid];
        for (size_t j = 0; j < tables_[i].columns.size(); ++j) {
            const uint64_t cid = static_cast<uint64_t>(j + 1);
            name_to_cid[tables_[i].columns[j].name] = cid;
            cid_to_name[cid] = tables_[i].columns[j].name;
        }
    }
}

void schema_intern_map::apply_server_map(const std::vector<wire_v2::intern_table_entry>& server_tables) {
    clear_server_map();
    for (const auto& st : server_tables) {
        const uint64_t local_tid = local_table_id(st.table_name);
        if (local_tid == 0) continue;
        local_to_server_tid_[local_tid] = st.table_id;
        server_to_local_tid_[st.table_id] = local_tid;
        for (const auto& sc : st.columns) {
            if (sc.col_id == kScopeKeyColId || sc.col_name == "scopeKey") continue;
            const uint64_t local_cid = local_col_id(st.table_name, sc.col_name);
            if (local_cid == 0) continue;
            local_to_server_cid_[local_tid][local_cid] = sc.col_id;
            server_to_local_cid_[st.table_id][sc.col_id] = local_cid;
        }
    }
    has_server_map_ = true;
}

void schema_intern_map::clear_server_map() {
    has_server_map_ = false;
    local_to_server_tid_.clear();
    server_to_local_tid_.clear();
    local_to_server_cid_.clear();
    server_to_local_cid_.clear();
}

std::vector<wire_v2::intern_table_entry> schema_intern_map::to_intern_entries() const {
    std::vector<wire_v2::intern_table_entry> entries;
    entries.reserve(tables_.size());
    for (size_t i = 0; i < tables_.size(); ++i) {
        wire_v2::intern_table_entry te;
        te.table_id = static_cast<uint64_t>(i + 1);
        te.table_name = tables_[i].name;
        te.kind = tables_[i].kind;
        te.columns.reserve(tables_[i].columns.size());
        for (size_t j = 0; j < tables_[i].columns.size(); ++j) {
            te.columns.push_back({static_cast<uint64_t>(j + 1), tables_[i].columns[j].name});
        }
        entries.push_back(std::move(te));
    }
    return entries;
}

uint64_t schema_intern_map::local_table_id(const std::string& table_name) const {
    auto it = name_to_local_tid_.find(table_name);
    return it == name_to_local_tid_.end() ? 0 : it->second;
}

uint64_t schema_intern_map::local_col_id(const std::string& table_name, const std::string& col_name) const {
    const uint64_t tid = local_table_id(table_name);
    if (tid == 0) return 0;
    auto tit = local_col_name_to_id_.find(tid);
    if (tit == local_col_name_to_id_.end()) return 0;
    auto cit = tit->second.find(col_name);
    return cit == tit->second.end() ? 0 : cit->second;
}

const sync_v2_table_schema* schema_intern_map::table_by_name(const std::string& table_name) const {
    return table_by_local_id(local_table_id(table_name));
}

const sync_v2_table_schema* schema_intern_map::table_by_local_id(uint64_t local_id) const {
    auto it = local_tid_to_index_.find(local_id);
    if (it == local_tid_to_index_.end()) return nullptr;
    return &tables_[it->second];
}

std::optional<std::string> schema_intern_map::col_name_by_local_id(uint64_t local_table_id,
                                                                   uint64_t local_col_id) const {
    if (local_col_id == kScopeKeyColId) {
        return table_by_local_id(local_table_id) ? std::optional<std::string>{"scopeKey"} : std::nullopt;
    }
    auto tit = local_col_id_to_name_.find(local_table_id);
    if (tit == local_col_id_to_name_.end()) return std::nullopt;
    auto cit = tit->second.find(local_col_id);
    if (cit == tit->second.end()) return std::nullopt;
    return cit->second;
}

const sync_v2_table_schema* schema_intern_map::table_by_server_id(uint64_t server_id) const {
    return table_by_local_id(local_table_id_for_server(server_id));
}

std::optional<std::string> schema_intern_map::col_name_by_server_id(uint64_t server_table_id,
                                                                    uint64_t server_col_id) const {
    const uint64_t ltid = local_table_id_for_server(server_table_id);
    if (ltid == 0) return std::nullopt;
    if (server_col_id == kScopeKeyColId) return std::string{"scopeKey"};
    const uint64_t lcid = local_col_id_for_server(server_table_id, server_col_id);
    if (lcid == 0) return std::nullopt;
    return col_name_by_local_id(ltid, lcid);
}

uint64_t schema_intern_map::server_table_id_for_local(uint64_t local_tid) const {
    if (!has_server_map_) return local_tid;
    auto it = local_to_server_tid_.find(local_tid);
    if (it == local_to_server_tid_.end()) {
        throw wire_v2::wire_error("unmapped local table_id for server: " + std::to_string(local_tid));
    }
    return it->second;
}

uint64_t schema_intern_map::server_col_id_for_local(uint64_t local_tid, uint64_t local_cid) const {
    if (local_cid == kScopeKeyColId) {
        if (has_server_map_ && local_to_server_tid_.find(local_tid) == local_to_server_tid_.end()) {
            throw wire_v2::wire_error("unmapped local table_id for server: " + std::to_string(local_tid));
        }
        return kScopeKeyColId;
    }
    if (!has_server_map_) return local_cid;
    auto tit = local_to_server_cid_.find(local_tid);
    if (tit != local_to_server_cid_.end()) {
        auto cit = tit->second.find(local_cid);
        if (cit != tit->second.end()) return cit->second;
    }
    throw wire_v2::wire_error("unmapped local col_id for server: table=" +
                              std::to_string(local_tid) + " col=" + std::to_string(local_cid));
}

uint64_t schema_intern_map::local_table_id_for_server(uint64_t server_tid) const {
    if (!has_server_map_) return server_tid;
    auto it = server_to_local_tid_.find(server_tid);
    return it == server_to_local_tid_.end() ? 0 : it->second;
}

uint64_t schema_intern_map::local_col_id_for_server(uint64_t server_tid, uint64_t server_cid) const {
    if (server_cid == kScopeKeyColId) return kScopeKeyColId;
    if (!has_server_map_) return server_cid;
    auto tit = server_to_local_cid_.find(server_tid);
    if (tit == server_to_local_cid_.end()) return 0;
    auto cit = tit->second.find(server_cid);
    return cit == tit->second.end() ? 0 : cit->second;
}

std::vector<wire_v2::instruction> schema_intern_map::remap_to_server(
    const std::vector<wire_v2::instruction>& instrs) const {
    if (!has_server_map_) return instrs;
    std::vector<wire_v2::instruction> out;
    out.reserve(instrs.size());
    for (const auto& i : instrs) {
        out.push_back(remap_single_instruction(
            i,
            [&](uint64_t ltid) { return server_table_id_for_local(ltid); },
            [&](uint64_t ltid, uint64_t lcid) { return server_col_id_for_local(ltid, lcid); }));
    }
    return out;
}

std::vector<wire_v2::instruction> schema_intern_map::remap_to_local(
    const std::vector<wire_v2::instruction>& instrs) const {
    if (!has_server_map_) return instrs;
    std::vector<wire_v2::instruction> out;
    out.reserve(instrs.size());
    for (const auto& i : instrs) {
        out.push_back(remap_single_instruction(
            i,
            [&](uint64_t stid) {
                const uint64_t ltid = local_table_id_for_server(stid);
                if (ltid == 0) {
                    throw wire_v2::wire_error("unknown server table_id: " + std::to_string(stid));
                }
                return ltid;
            },
            [&](uint64_t stid, uint64_t scid) {
                if (scid == kScopeKeyColId) return kScopeKeyColId;
                const uint64_t lcid = local_col_id_for_server(stid, scid);
                if (lcid == 0) {
                    throw wire_v2::wire_error("unknown server col_id: table=" +
                                              std::to_string(stid) + " col=" + std::to_string(scid));
                }
                return lcid;
            }));
    }
    return out;
}

// ============================================================================
// Sync v2 SQLite Metadata Tables
// ============================================================================

void ensure_sync_v2_tables(database& db) {
    db.execute(
        "CREATE TABLE IF NOT EXISTS _lattice_scopes ("
        "scope_key TEXT PRIMARY KEY, "
        "watermark_seq INTEGER NOT NULL DEFAULT 0, "
        "state INTEGER NOT NULL DEFAULT 0, "
        "last_accessed_at REAL NOT NULL DEFAULT 0, "
        "pinned INTEGER NOT NULL DEFAULT 0"
        ")");
    db.execute(
        "CREATE TABLE IF NOT EXISTS _lattice_hlc_meta ("
        "table_name TEXT NOT NULL, "
        "global_id BLOB NOT NULL, "
        "deleted_hlc INTEGER NOT NULL DEFAULT 0, "
        "col_hlcs BLOB NOT NULL, "
        "PRIMARY KEY (table_name, global_id)"
        ") WITHOUT ROWID");
    db.execute(
        "CREATE TABLE IF NOT EXISTS _lattice_sync_outbox_v2 ("
        "tx_id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "scope_key TEXT NOT NULL, "
        "hlc INTEGER NOT NULL, "
        "instructions_blob BLOB NOT NULL, "
        "in_flight INTEGER NOT NULL DEFAULT 0"
        ")");
}

std::optional<scope_record> read_scope_record(database& db, const std::string& scope_key) {
    const auto rows = db.query(
        "SELECT scope_key, watermark_seq, state, last_accessed_at, pinned "
        "FROM _lattice_scopes WHERE scope_key = ?",
        {scope_key});
    if (rows.empty()) return std::nullopt;
    const auto& r = rows[0];
    scope_record rec;
    rec.scope_key = std::get<std::string>(r.at("scope_key"));
    rec.watermark_seq = static_cast<uint64_t>(std::get<int64_t>(r.at("watermark_seq")));
    rec.state = static_cast<scope_state>(std::get<int64_t>(r.at("state")));
    rec.last_accessed_at = std::get<double>(r.at("last_accessed_at"));
    rec.pinned = std::get<int64_t>(r.at("pinned")) != 0;
    return rec;
}

std::vector<scope_record> list_scope_records(database& db) {
    const auto rows = db.query(
        "SELECT scope_key, watermark_seq, state, last_accessed_at, pinned "
        "FROM _lattice_scopes ORDER BY scope_key ASC");
    std::vector<scope_record> out;
    out.reserve(rows.size());
    for (const auto& r : rows) {
        scope_record rec;
        rec.scope_key = std::get<std::string>(r.at("scope_key"));
        rec.watermark_seq = static_cast<uint64_t>(std::get<int64_t>(r.at("watermark_seq")));
        rec.state = static_cast<scope_state>(std::get<int64_t>(r.at("state")));
        rec.last_accessed_at = std::get<double>(r.at("last_accessed_at"));
        rec.pinned = std::get<int64_t>(r.at("pinned")) != 0;
        out.push_back(std::move(rec));
    }
    return out;
}

void upsert_scope_record(database& db, const scope_record& rec) {
    db.execute(
        "INSERT INTO _lattice_scopes (scope_key, watermark_seq, state, last_accessed_at, pinned) "
        "VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(scope_key) DO UPDATE SET "
        "watermark_seq = excluded.watermark_seq, "
        "state = excluded.state, "
        "last_accessed_at = excluded.last_accessed_at, "
        "pinned = excluded.pinned",
        {
            rec.scope_key,
            static_cast<int64_t>(rec.watermark_seq),
            static_cast<int64_t>(rec.state),
            rec.last_accessed_at,
            static_cast<int64_t>(rec.pinned ? 1 : 0),
        });
}

// ============================================================================
// row_hlc_meta Persistence
// ============================================================================

std::vector<uint8_t> row_hlc_meta::encode_col_hlcs_blob() const {
    std::vector<std::pair<std::string, hlc_stamp>> sorted(col_hlcs.begin(), col_hlcs.end());
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });

    std::vector<uint8_t> out;
    out.reserve(21 + sorted.size() * 24);
    out.push_back(0x01);  // blob format version 1
    append_u64_le(out, created.raw);
    append_u32_le(out, created.actor_hash);
    append_u32_le(out, deleted.actor_hash);
    append_u32_le(out, static_cast<uint32_t>(sorted.size()));
    for (const auto& [name, st] : sorted) {
        append_u32_le(out, static_cast<uint32_t>(name.size()));
        out.insert(out.end(), name.begin(), name.end());
        append_u64_le(out, st.raw);
        append_u32_le(out, st.actor_hash);
    }
    return out;
}

row_hlc_meta row_hlc_meta::decode_col_hlcs_blob(hlc_t deleted_hlc, const std::vector<uint8_t>& blob) {
    row_hlc_meta meta;
    meta.deleted.raw = deleted_hlc;
    if (blob.empty()) return meta;
    if (blob.size() < 21 || blob[0] != 0x01) {
        throw wire_v2::wire_error("corrupt _lattice_hlc_meta.col_hlcs blob");
    }
    size_t pos = 1;
    meta.created.raw = read_u64_le(blob.data() + pos);
    pos += 8;
    meta.created.actor_hash = read_u32_le(blob.data() + pos);
    pos += 4;
    meta.deleted.actor_hash = read_u32_le(blob.data() + pos);
    pos += 4;
    const uint32_t count = read_u32_le(blob.data() + pos);
    pos += 4;

    meta.col_hlcs.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
        if (pos + 4 > blob.size()) {
            throw wire_v2::wire_error("truncated col_hlcs entry length");
        }
        const uint32_t nlen = read_u32_le(blob.data() + pos);
        pos += 4;
        if (pos + nlen + 12 > blob.size()) {
            throw wire_v2::wire_error("truncated col_hlcs entry payload");
        }
        std::string name(reinterpret_cast<const char*>(blob.data() + pos), nlen);
        pos += nlen;
        hlc_stamp st;
        st.raw = read_u64_le(blob.data() + pos);
        pos += 8;
        st.actor_hash = read_u32_le(blob.data() + pos);
        pos += 4;
        meta.col_hlcs.emplace(std::move(name), st);
    }
    return meta;
}

row_hlc_meta load_row_hlc_meta(database& db, const std::string& table_name, const uuid_t& global_id) {
    const auto rows = db.query(
        "SELECT deleted_hlc, col_hlcs FROM _lattice_hlc_meta WHERE table_name = ? AND global_id = ?",
        {table_name, uuid_to_blob(global_id)});
    if (rows.empty()) return row_hlc_meta{};
    const auto del_hlc = static_cast<hlc_t>(std::get<int64_t>(rows[0].at("deleted_hlc")));
    const auto& blob = std::get<std::vector<uint8_t>>(rows[0].at("col_hlcs"));
    return row_hlc_meta::decode_col_hlcs_blob(del_hlc, blob);
}

void save_row_hlc_meta(database& db,
                       const std::string& table_name,
                       const uuid_t& global_id,
                       const row_hlc_meta& meta) {
    db.execute(
        "INSERT INTO _lattice_hlc_meta (table_name, global_id, deleted_hlc, col_hlcs) "
        "VALUES (?, ?, ?, ?) "
        "ON CONFLICT(table_name, global_id) DO UPDATE SET "
        "deleted_hlc = excluded.deleted_hlc, "
        "col_hlcs = excluded.col_hlcs",
        {
            table_name,
            uuid_to_blob(global_id),
            static_cast<int64_t>(meta.deleted.raw),
            meta.encode_col_hlcs_blob(),
        });
}

void delete_row_hlc_meta(database& db, const std::string& table_name, const uuid_t& global_id) {
    db.execute(
        "DELETE FROM _lattice_hlc_meta WHERE table_name = ? AND global_id = ?",
        {table_name, uuid_to_blob(global_id)});
}

// ============================================================================
// outbox_v2 Coalescer
// ============================================================================

int64_t outbox_v2::enqueue(database& db,
                           const std::string& scope_key,
                           hlc_t hlc,
                           const std::vector<wire_v2::instruction>& instructions) {
    if (instructions.empty()) return 0;

    const bool own_txn = !db.is_in_transaction();
    if (own_txn) db.begin_transaction();

    try {
        int64_t result_tx_id = 0;
        bool coalesced = false;

        if (!contains_assert_condition(instructions)) {
            const auto tail_rows = db.query(
                "SELECT tx_id, hlc, instructions_blob, in_flight "
                "FROM _lattice_sync_outbox_v2 WHERE scope_key = ? "
                "ORDER BY tx_id DESC LIMIT 1",
                {scope_key});

            if (!tail_rows.empty() && std::get<int64_t>(tail_rows[0].at("in_flight")) == 0) {
                const int64_t tail_tx_id = std::get<int64_t>(tail_rows[0].at("tx_id"));
                const hlc_t tail_hlc = static_cast<hlc_t>(std::get<int64_t>(tail_rows[0].at("hlc")));
                const auto& tail_blob = std::get<std::vector<uint8_t>>(tail_rows[0].at("instructions_blob"));
                auto merged = wire_v2::decode_instructions(tail_blob);

                if (!contains_assert_condition(merged)) {
                    for (const auto& incoming : instructions) {
                        using namespace wire_v2;
                        if (incoming.opcode() == instr_opcode::update_columns) {
                            const auto& upd = std::get<instr_update_columns>(incoming.payload);
                            const bool touches_scope_key = std::any_of(
                                upd.columns.begin(), upd.columns.end(),
                                [](const col_mutation& cm) { return cm.col_id == schema_intern_map::kScopeKeyColId; });
                            bool merged_in_place = false;
                            for (auto it = merged.rbegin(); it != merged.rend(); ++it) {
                                if (it->opcode() == instr_opcode::update_columns) {
                                    auto& prev = std::get<instr_update_columns>(it->payload);
                                    if (prev.table_id == upd.table_id && prev.global_id == upd.global_id) {
                                        merge_column_mutations(prev.columns, upd.columns);
                                        merged_in_place = true;
                                        break;
                                    }
                                } else if (it->opcode() == instr_opcode::insert_object) {
                                    auto& prev = std::get<instr_insert_object>(it->payload);
                                    if (prev.table_id == upd.table_id && prev.global_id == upd.global_id) {
                                        if (!touches_scope_key) {
                                            merge_column_mutations(prev.columns, upd.columns);
                                            merged_in_place = true;
                                        }
                                        break;
                                    }
                                } else if (it->opcode() == instr_opcode::scope_enter) {
                                    auto& prev = std::get<instr_scope_enter>(it->payload);
                                    if (prev.table_id == upd.table_id && prev.global_id == upd.global_id) {
                                        if (!touches_scope_key) {
                                            merge_column_mutations(prev.columns, upd.columns);
                                            merged_in_place = true;
                                        }
                                        break;
                                    }
                                } else if (it->opcode() == instr_opcode::erase_object) {
                                    const auto& prev = std::get<instr_erase_object>(it->payload);
                                    if (prev.table_id == upd.table_id && prev.global_id == upd.global_id) {
                                        // Delete-Wins: drop partial update after erase in same pending batch
                                        merged_in_place = true;
                                        break;
                                    }
                                } else if (it->opcode() == instr_opcode::scope_exit) {
                                    const auto& prev = std::get<instr_scope_exit>(it->payload);
                                    if (prev.table_id == upd.table_id && prev.global_id == upd.global_id) {
                                        break;
                                    }
                                }
                            }
                            if (!merged_in_place) {
                                merged.push_back(incoming);
                            }
                        } else if (incoming.opcode() == instr_opcode::erase_object) {
                            const auto& er = std::get<instr_erase_object>(incoming.payload);
                            // Strip superseded UpdateColumns for the same object in this pending batch
                            merged.erase(
                                std::remove_if(merged.begin(), merged.end(), [&](const instruction& cur) {
                                    if (cur.opcode() != instr_opcode::update_columns) return false;
                                    const auto& u = std::get<instr_update_columns>(cur.payload);
                                    return u.table_id == er.table_id && u.global_id == er.global_id;
                                }),
                                merged.end());
                            merged.push_back(incoming);
                        } else if (incoming.opcode() == instr_opcode::set_link) {
                            const auto& sl = std::get<instr_set_link>(incoming.payload);
                            bool replaced = false;
                            for (auto it = merged.rbegin(); it != merged.rend(); ++it) {
                                if (it->opcode() == instr_opcode::set_link) {
                                    auto& prev = std::get<instr_set_link>(it->payload);
                                    if (prev.link_table_id == sl.link_table_id && prev.lhs == sl.lhs) {
                                        if (hlc_stamp{sl.hlc, sl.actor_hash} >= hlc_stamp{prev.hlc, prev.actor_hash}) {
                                            prev = sl;
                                        }
                                        replaced = true;
                                        break;
                                    }
                                }
                            }
                            if (!replaced) {
                                merged.push_back(incoming);
                            }
                        } else if (incoming.opcode() == instr_opcode::geo_list_replace) {
                            const auto& gl = std::get<instr_geo_list_replace>(incoming.payload);
                            bool replaced = false;
                            for (auto it = merged.rbegin(); it != merged.rend(); ++it) {
                                if (it->opcode() == instr_opcode::geo_list_replace) {
                                    auto& prev = std::get<instr_geo_list_replace>(it->payload);
                                    if (prev.geo_table_id == gl.geo_table_id &&
                                        prev.owner_global_id == gl.owner_global_id) {
                                        if (hlc_stamp{gl.hlc, gl.actor_hash} >= hlc_stamp{prev.hlc, prev.actor_hash}) {
                                            prev = gl;
                                        }
                                        replaced = true;
                                        break;
                                    }
                                }
                            }
                            if (!replaced) {
                                merged.push_back(incoming);
                            }
                        } else if (incoming.opcode() == instr_opcode::union_upsert) {
                            const auto& uu = std::get<instr_union_upsert>(incoming.payload);
                            bool replaced = false;
                            for (auto it = merged.rbegin(); it != merged.rend(); ++it) {
                                if (it->opcode() == instr_opcode::union_upsert) {
                                    auto& prev = std::get<instr_union_upsert>(it->payload);
                                    if (prev.union_table_id == uu.union_table_id &&
                                        prev.global_id == uu.global_id) {
                                        if (hlc_stamp{uu.hlc, uu.actor_hash} >= hlc_stamp{prev.hlc, prev.actor_hash}) {
                                            prev = uu;
                                        }
                                        replaced = true;
                                        break;
                                    }
                                }
                            }
                            if (!replaced) {
                                merged.push_back(incoming);
                            }
                        } else {
                            merged.push_back(incoming);
                        }
                    }

                    auto reencoded = wire_v2::encode_instructions(merged);
                    if (reencoded.size() <= kMaxCoalescedOutboxBytes) {
                        const hlc_t updated_hlc = std::max(tail_hlc, hlc);
                        db.execute(
                            "UPDATE _lattice_sync_outbox_v2 "
                            "SET hlc = ?, instructions_blob = ? WHERE tx_id = ?",
                            {static_cast<int64_t>(updated_hlc), std::move(reencoded), tail_tx_id});
                        result_tx_id = tail_tx_id;
                        coalesced = true;
                    }
                }
            }
        }

        if (!coalesced) {
            auto encoded = wire_v2::encode_instructions(instructions);
            result_tx_id = db.insert(
                "_lattice_sync_outbox_v2",
                {
                    {"scope_key", scope_key},
                    {"hlc", static_cast<int64_t>(hlc)},
                    {"instructions_blob", std::move(encoded)},
                    {"in_flight", int64_t{0}},
                });
        }

        if (own_txn) db.commit();
        return result_tx_id;
    } catch (...) {
        if (own_txn) db.rollback();
        throw;
    }
}

std::vector<outbox_v2_entry> outbox_v2::claim_pending(database& db, size_t max_entries) {
    if (max_entries == 0) return {};
    const bool own_txn = !db.is_in_transaction();
    if (own_txn) db.begin_transaction();

    try {
        const auto rows = db.query(
            "SELECT tx_id, scope_key, hlc, instructions_blob "
            "FROM _lattice_sync_outbox_v2 WHERE in_flight = 0 "
            "ORDER BY tx_id ASC LIMIT ?",
            {static_cast<int64_t>(max_entries)});

        std::vector<outbox_v2_entry> out;
        out.reserve(rows.size());
        for (const auto& r : rows) {
            outbox_v2_entry e;
            e.tx_id = std::get<int64_t>(r.at("tx_id"));
            e.scope_key = std::get<std::string>(r.at("scope_key"));
            e.hlc = static_cast<hlc_t>(std::get<int64_t>(r.at("hlc")));
            e.instructions = wire_v2::decode_instructions(
                std::get<std::vector<uint8_t>>(r.at("instructions_blob")));
            e.in_flight = true;

            db.execute("UPDATE _lattice_sync_outbox_v2 SET in_flight = 1 WHERE tx_id = ?", {e.tx_id});
            out.push_back(std::move(e));
        }

        if (own_txn) db.commit();
        return out;
    } catch (...) {
        if (own_txn) db.rollback();
        throw;
    }
}

void outbox_v2::release_in_flight(database& db, std::optional<int64_t> tx_id) {
    if (tx_id.has_value()) {
        db.execute("UPDATE _lattice_sync_outbox_v2 SET in_flight = 0 WHERE tx_id = ?", {*tx_id});
    } else {
        db.execute("UPDATE _lattice_sync_outbox_v2 SET in_flight = 0 WHERE in_flight = 1");
    }
}

int64_t outbox_v2::ack_through(database& db, const std::string& scope_key, int64_t acked_tx_id) {
    db.execute(
        "DELETE FROM _lattice_sync_outbox_v2 WHERE scope_key = ? AND tx_id <= ?",
        {scope_key, acked_tx_id});
    return db.changes();
}

int64_t outbox_v2::drop_tx(database& db, const std::string& scope_key, int64_t tx_id) {
    db.execute(
        "DELETE FROM _lattice_sync_outbox_v2 WHERE scope_key = ? AND tx_id = ?",
        {scope_key, tx_id});
    return db.changes();
}

std::vector<outbox_v2_entry> outbox_v2::read_all(database& db, const std::string& scope_key) {
    const auto rows = scope_key.empty()
        ? db.query("SELECT tx_id, scope_key, hlc, instructions_blob, in_flight "
                   "FROM _lattice_sync_outbox_v2 ORDER BY tx_id ASC")
        : db.query("SELECT tx_id, scope_key, hlc, instructions_blob, in_flight "
                   "FROM _lattice_sync_outbox_v2 WHERE scope_key = ? ORDER BY tx_id ASC",
                   {scope_key});

    std::vector<outbox_v2_entry> out;
    out.reserve(rows.size());
    for (const auto& r : rows) {
        outbox_v2_entry e;
        e.tx_id = std::get<int64_t>(r.at("tx_id"));
        e.scope_key = std::get<std::string>(r.at("scope_key"));
        e.hlc = static_cast<hlc_t>(std::get<int64_t>(r.at("hlc")));
        e.instructions = wire_v2::decode_instructions(
            std::get<std::vector<uint8_t>>(r.at("instructions_blob")));
        e.in_flight = std::get<int64_t>(r.at("in_flight")) != 0;
        out.push_back(std::move(e));
    }
    return out;
}

int64_t outbox_v2::count(database& db, const std::string& scope_key) {
    const auto rows = scope_key.empty()
        ? db.query("SELECT COUNT(*) AS cnt FROM _lattice_sync_outbox_v2")
        : db.query("SELECT COUNT(*) AS cnt FROM _lattice_sync_outbox_v2 WHERE scope_key = ?",
                   {scope_key});
    return rows.empty() ? 0 : std::get<int64_t>(rows[0].at("cnt"));
}

// ============================================================================
// sync_v2_applier
// ============================================================================

bool sync_v2_applier::apply_instruction(database& db,
                                        const schema_intern_map& schema,
                                        const std::string& scope_key,
                                        const wire_v2::instruction& instr,
                                        bool ids_are_server_ids) {
    using namespace wire_v2;

    auto resolve_table = [&](uint64_t tid) -> const sync_v2_table_schema* {
        const auto* t = ids_are_server_ids ? schema.table_by_server_id(tid)
                                           : schema.table_by_local_id(tid);
        if (!t && !ids_are_server_ids) {
            throw wire_error("unknown table_id in sync_v2_applier: " + std::to_string(tid));
        }
        return t;
    };

    auto resolve_col = [&](uint64_t tid, uint64_t cid) -> std::optional<std::string> {
        auto name = ids_are_server_ids ? schema.col_name_by_server_id(tid, cid)
                                       : schema.col_name_by_local_id(tid, cid);
        if (!name.has_value() && !ids_are_server_ids) {
            throw wire_error("unknown col_id in sync_v2_applier: table=" +
                             std::to_string(tid) + " col=" + std::to_string(cid));
        }
        return name;
    };

    auto apply_full_row = [&](const std::string& table_name,
                              uint64_t tid,
                              const uuid_t& global_id,
                              const hlc_stamp& incoming_create,
                              const std::vector<col_mutation>& columns,
                              bool force_scope_update) -> bool {
        row_hlc_meta meta = load_row_hlc_meta(db, table_name, global_id);
        // Delete-Wins: stale InsertObject / ScopeEnter <= deleted tombstone never resurrects.
        if (!meta.deleted.is_zero() && incoming_create <= meta.deleted) {
            return false;
        }

        const std::string gid_str = global_id.to_string();
        const auto table_cols = db.get_table_info(table_name);
        const bool exists = row_exists_by_global_id(db, table_name, gid_str);
        const bool was_live = !meta.is_deleted() && exists;

        if (!was_live) {
            // New insert OR resurrection (incoming_create > meta.deleted)
            std::vector<std::string> sql_cols;
            std::vector<column_value_t> sql_params;
            sql_cols.push_back("globalId");
            sql_params.push_back(gid_str);
            size_t scope_slot = std::string::npos;
            if (table_cols.count("scopeKey")) {
                scope_slot = sql_cols.size();
                sql_cols.push_back("scopeKey");
                sql_params.push_back(scope_key);
            }

            meta.created = incoming_create;
            meta.col_hlcs.clear();
            bool saw_scope_col = false;
            for (const auto& c : columns) {
                const auto col_name_opt = resolve_col(tid, c.col_id);
                if (!col_name_opt.has_value()) continue;
                const std::string& col_name = *col_name_opt;
                const hlc_stamp effective = c.stamp().is_zero() ? incoming_create : c.stamp();
                if (col_name == "scopeKey") {
                    if (scope_slot != std::string::npos) {
                        if (const auto* s = std::get_if<std::string>(&c.value.storage); s && !s->empty()) {
                            sql_params[scope_slot] = *s;
                        }
                        if (!saw_scope_col || effective > meta.column_stamp("scopeKey")) {
                            meta.col_hlcs["scopeKey"] = effective;
                            saw_scope_col = true;
                        }
                    }
                    continue;
                }
                append_value_columns(col_name, c.value, table_cols, sql_cols, sql_params);
                meta.col_hlcs[col_name] = effective;
            }
            if (!saw_scope_col && scope_slot != std::string::npos && force_scope_update) {
                meta.col_hlcs["scopeKey"] = incoming_create;
            }

            std::ostringstream sql;
            sql << "INSERT OR REPLACE INTO " << quote_ident(table_name) << " (";
            for (size_t i = 0; i < sql_cols.size(); ++i) {
                if (i > 0) sql << ", ";
                sql << quote_ident(sql_cols[i]);
            }
            sql << ") VALUES (";
            for (size_t i = 0; i < sql_cols.size(); ++i) {
                if (i > 0) sql << ", ";
                sql << "?";
            }
            sql << ")";
            db.execute(sql.str(), sql_params);
            save_row_hlc_meta(db, table_name, global_id, meta);
            return true;
        }

        // Row is already live: per-column LWW merge (commutative across concurrent upserts)
        bool changed = false;
        if (incoming_create > meta.created) {
            meta.created = incoming_create;
        }

        std::vector<std::string> set_cols;
        std::vector<column_value_t> set_params;
        size_t scope_set_slot = std::string::npos;
        if (force_scope_update && table_cols.count("scopeKey")) {
            if (incoming_create >= meta.column_stamp("scopeKey")) {
                scope_set_slot = set_cols.size();
                set_cols.push_back("scopeKey");
                set_params.push_back(scope_key);
                meta.col_hlcs["scopeKey"] = incoming_create;
                changed = true;
            }
        }

        for (const auto& c : columns) {
            const auto col_name_opt = resolve_col(tid, c.col_id);
            if (!col_name_opt.has_value()) continue;
            const std::string& col_name = *col_name_opt;
            const hlc_stamp incoming = c.stamp().is_zero() ? incoming_create : c.stamp();
            if (col_name == "scopeKey") {
                if (!table_cols.count("scopeKey")) continue;
                const auto* s = std::get_if<std::string>(&c.value.storage);
                if (!s || s->empty()) continue;
                if (incoming > meta.column_stamp("scopeKey") && incoming > meta.deleted) {
                    if (scope_set_slot != std::string::npos) {
                        set_params[scope_set_slot] = *s;
                    } else {
                        scope_set_slot = set_cols.size();
                        set_cols.push_back("scopeKey");
                        set_params.push_back(*s);
                    }
                    meta.col_hlcs["scopeKey"] = incoming;
                    changed = true;
                }
                continue;
            }
            if (incoming > meta.column_stamp(col_name) && incoming > meta.deleted) {
                append_value_columns(col_name, c.value, table_cols, set_cols, set_params);
                meta.col_hlcs[col_name] = incoming;
                changed = true;
            }
        }

        if (!set_cols.empty()) {
            std::ostringstream sql;
            sql << "UPDATE " << quote_ident(table_name) << " SET ";
            for (size_t i = 0; i < set_cols.size(); ++i) {
                if (i > 0) sql << ", ";
                sql << quote_ident(set_cols[i]) << " = ?";
            }
            sql << " WHERE globalId = ?";
            set_params.push_back(gid_str);
            db.execute(sql.str(), set_params);
        }
        save_row_hlc_meta(db, table_name, global_id, meta);
        return changed;
    };

    switch (instr.opcode()) {
        case instr_opcode::insert_object: {
            const auto& v = std::get<instr_insert_object>(instr.payload);
            const auto* table = resolve_table(v.table_id);
            if (!table) return false;
            return apply_full_row(table->name, v.table_id, v.global_id,
                                  hlc_stamp{v.insert_hlc, v.actor_hash}, v.columns, false);
        }

        case instr_opcode::update_columns: {
            const auto& v = std::get<instr_update_columns>(instr.payload);
            const auto* table = resolve_table(v.table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.global_id);

            // Delete-Wins: partial UpdateColumns MUST NOT resurrect a tombstoned row!
            if (meta.is_deleted()) {
                return false;
            }

            const std::string gid_str = v.global_id.to_string();
            if (!row_exists_by_global_id(db, table->name, gid_str)) {
                return false;
            }

            const auto table_cols = db.get_table_info(table->name);
            std::vector<std::string> set_cols;
            std::vector<column_value_t> set_params;
            size_t scope_set_slot = std::string::npos;
            bool changed = false;

            for (const auto& c : v.columns) {
                const auto col_name_opt = resolve_col(v.table_id, c.col_id);
                if (!col_name_opt.has_value()) continue;
                const std::string& col_name = *col_name_opt;
                const hlc_stamp incoming = c.stamp();
                if (col_name == "scopeKey") {
                    if (!table_cols.count("scopeKey")) continue;
                    const auto* s = std::get_if<std::string>(&c.value.storage);
                    if (!s || s->empty()) continue;
                    if (incoming > meta.column_stamp("scopeKey") && incoming > meta.deleted) {
                        if (scope_set_slot != std::string::npos) {
                            set_params[scope_set_slot] = *s;
                        } else {
                            scope_set_slot = set_cols.size();
                            set_cols.push_back("scopeKey");
                            set_params.push_back(*s);
                        }
                        meta.col_hlcs["scopeKey"] = incoming;
                        changed = true;
                    }
                    continue;
                }
                if (incoming > meta.column_stamp(col_name) && incoming > meta.deleted) {
                    append_value_columns(col_name, c.value, table_cols, set_cols, set_params);
                    meta.col_hlcs[col_name] = incoming;
                    changed = true;
                }
            }

            if (!set_cols.empty()) {
                std::ostringstream sql;
                sql << "UPDATE " << quote_ident(table->name) << " SET ";
                for (size_t i = 0; i < set_cols.size(); ++i) {
                    if (i > 0) sql << ", ";
                    sql << quote_ident(set_cols[i]) << " = ?";
                }
                sql << " WHERE globalId = ?";
                set_params.push_back(gid_str);
                db.execute(sql.str(), set_params);
                save_row_hlc_meta(db, table->name, v.global_id, meta);
            }
            return changed;
        }

        case instr_opcode::erase_object: {
            const auto& v = std::get<instr_erase_object>(instr.payload);
            const auto* table = resolve_table(v.table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.global_id);
            const hlc_stamp incoming_del{v.deleted_hlc, v.actor_hash};

            bool meta_updated = false;
            if (incoming_del > meta.deleted) {
                meta.deleted = incoming_del;
                meta_updated = true;
            }

            if (meta.is_deleted()) {
                db.execute("DELETE FROM " + quote_ident(table->name) + " WHERE globalId = ?",
                           {v.global_id.to_string()});
                const bool removed = db.changes() > 0;
                meta.col_hlcs.clear();
                save_row_hlc_meta(db, table->name, v.global_id, meta);
                return removed || meta_updated;
            }

            if (meta_updated) {
                save_row_hlc_meta(db, table->name, v.global_id, meta);
            }
            return false;
        }

        case instr_opcode::set_link: {
            // To-one LWW per (link_table, lhs) — prevents multi-parent tree corruption.
            const auto& v = std::get<instr_set_link>(instr.payload);
            const auto* table = resolve_table(v.link_table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.lhs);
            const hlc_stamp incoming{v.hlc, v.actor_hash};

            if (incoming <= meta.created) {
                return false;
            }

            const std::string lhs_str = v.lhs.to_string();
            const auto table_cols = db.get_table_info(table->name);
            const sync_v2_table_schema* rhs_type_table = nullptr;
            if (v.rhs.has_value() && v.rhs_type_id != 0 && table_cols.count("rhs_type")) {
                rhs_type_table = resolve_table(v.rhs_type_id);
                if (!rhs_type_table) {
                    return false;
                }
            }
            db.execute("DELETE FROM " + quote_ident(table->name) + " WHERE lhs = ?", {lhs_str});

            if (v.rhs.has_value()) {
                std::vector<std::string> cols = {"lhs", "rhs"};
                std::vector<column_value_t> params = {lhs_str, v.rhs->to_string()};
                if (table_cols.count("scopeKey")) {
                    cols.push_back("scopeKey");
                    params.push_back(scope_key);
                }
                if (rhs_type_table) {
                    cols.push_back("rhs_type");
                    params.push_back(rhs_type_table->name);
                }

                std::ostringstream sql;
                sql << "INSERT INTO " << quote_ident(table->name) << " (";
                for (size_t i = 0; i < cols.size(); ++i) {
                    if (i > 0) sql << ", ";
                    sql << quote_ident(cols[i]);
                }
                sql << ") VALUES (";
                for (size_t i = 0; i < cols.size(); ++i) {
                    if (i > 0) sql << ", ";
                    sql << "?";
                }
                sql << ")";
                db.execute(sql.str(), params);
            }

            meta.created = incoming;
            save_row_hlc_meta(db, table->name, v.lhs, meta);
            return true;
        }

        case instr_opcode::link_list_insert: {
            const auto& v = std::get<instr_link_list_insert>(instr.payload);
            const auto* table = resolve_table(v.link_table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.link_id);
            const hlc_stamp incoming{v.hlc, v.actor_hash};

            if (!meta.deleted.is_zero() && incoming <= meta.deleted) {
                return false;
            }

            const std::string link_gid = v.link_id.to_string();
            const auto table_cols = db.get_table_info(table->name);
            const bool exists = row_exists_by_global_id(db, table->name, link_gid);
            const bool was_live = !meta.is_deleted() && exists;

            if (!was_live) {
                const sync_v2_table_schema* rhs_type_table = nullptr;
                if (v.rhs_type_id != 0 && table_cols.count("rhs_type")) {
                    rhs_type_table = resolve_table(v.rhs_type_id);
                    if (!rhs_type_table) {
                        return false;
                    }
                }
                std::vector<std::string> cols = {"globalId", "lhs", "rhs"};
                std::vector<column_value_t> params = {link_gid, v.lhs.to_string(), v.rhs.to_string()};
                if (table_cols.count("ord")) {
                    cols.push_back("ord");
                    params.push_back(v.ord);
                }
                if (table_cols.count("scopeKey")) {
                    cols.push_back("scopeKey");
                    params.push_back(scope_key);
                }
                if (rhs_type_table) {
                    cols.push_back("rhs_type");
                    params.push_back(rhs_type_table->name);
                }

                std::ostringstream sql;
                sql << "INSERT OR REPLACE INTO " << quote_ident(table->name) << " (";
                for (size_t i = 0; i < cols.size(); ++i) {
                    if (i > 0) sql << ", ";
                    sql << quote_ident(cols[i]);
                }
                sql << ") VALUES (";
                for (size_t i = 0; i < cols.size(); ++i) {
                    if (i > 0) sql << ", ";
                    sql << "?";
                }
                sql << ")";
                db.execute(sql.str(), params);

                meta.created = incoming;
                if (incoming > meta.column_stamp("ord")) {
                    meta.col_hlcs["ord"] = incoming;
                }
                save_row_hlc_meta(db, table->name, v.link_id, meta);
                return true;
            }

            bool changed = false;
            if (incoming > meta.created) {
                meta.created = incoming;
            }
            if (incoming > meta.column_stamp("ord") && table_cols.count("ord")) {
                db.execute("UPDATE " + quote_ident(table->name) + " SET ord = ? WHERE globalId = ?",
                           {v.ord, link_gid});
                meta.col_hlcs["ord"] = incoming;
                changed = true;
            }
            save_row_hlc_meta(db, table->name, v.link_id, meta);
            return changed;
        }

        case instr_opcode::link_list_move: {
            const auto& v = std::get<instr_link_list_move>(instr.payload);
            const auto* table = resolve_table(v.link_table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.link_id);
            if (meta.is_deleted()) return false;

            const hlc_stamp incoming{v.hlc, v.actor_hash};
            if (incoming <= meta.column_stamp("ord") || incoming <= meta.deleted) {
                return false;
            }

            const std::string link_gid = v.link_id.to_string();
            if (!row_exists_by_global_id(db, table->name, link_gid)) {
                return false;
            }

            db.execute("UPDATE " + quote_ident(table->name) + " SET ord = ? WHERE globalId = ?",
                       {v.new_ord, link_gid});
            meta.col_hlcs["ord"] = incoming;
            save_row_hlc_meta(db, table->name, v.link_id, meta);
            return true;
        }

        case instr_opcode::link_list_erase: {
            const auto& v = std::get<instr_link_list_erase>(instr.payload);
            const auto* table = resolve_table(v.link_table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.link_id);
            const hlc_stamp incoming_del{v.deleted_hlc, v.actor_hash};

            bool meta_updated = false;
            if (incoming_del > meta.deleted) {
                meta.deleted = incoming_del;
                meta_updated = true;
            }
            if (meta.is_deleted()) {
                db.execute("DELETE FROM " + quote_ident(table->name) + " WHERE globalId = ?",
                           {v.link_id.to_string()});
                const bool removed = db.changes() > 0;
                meta.col_hlcs.clear();
                save_row_hlc_meta(db, table->name, v.link_id, meta);
                return removed || meta_updated;
            }
            if (meta_updated) {
                save_row_hlc_meta(db, table->name, v.link_id, meta);
            }
            return false;
        }

        case instr_opcode::union_upsert: {
            const auto& v = std::get<instr_union_upsert>(instr.payload);
            const auto* table = resolve_table(v.union_table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.global_id);
            const hlc_stamp incoming{v.hlc, v.actor_hash};

            if (incoming <= meta.created || incoming <= meta.deleted) {
                return false;
            }

            const std::string gid_str = v.global_id.to_string();
            const auto table_cols = db.get_table_info(table->name);
            db.execute("DELETE FROM " + quote_ident(table->name) + " WHERE globalId = ?", {gid_str});

            std::vector<std::string> cols = {"globalId"};
            std::vector<column_value_t> params = {gid_str};
            if (table_cols.count("case")) {
                cols.push_back("case");
                params.push_back(v.case_tag);
            } else if (table_cols.count("case_tag")) {
                cols.push_back("case_tag");
                params.push_back(v.case_tag);
            }
            size_t scope_slot = std::string::npos;
            if (table_cols.count("scopeKey")) {
                scope_slot = cols.size();
                cols.push_back("scopeKey");
                params.push_back(scope_key);
            }

            meta.created = incoming;
            meta.col_hlcs.clear();
            for (const auto& f : v.fields) {
                const auto col_name_opt = resolve_col(v.union_table_id, f.col_id);
                if (!col_name_opt.has_value()) continue;
                const std::string& col_name = *col_name_opt;
                if (col_name == "scopeKey") {
                    if (scope_slot != std::string::npos) {
                        if (const auto* s = std::get_if<std::string>(&f.value.storage); s && !s->empty()) {
                            params[scope_slot] = *s;
                        }
                        meta.col_hlcs["scopeKey"] = f.stamp().is_zero() ? incoming : f.stamp();
                    }
                    continue;
                }
                append_value_columns(col_name, f.value, table_cols, cols, params);
                meta.col_hlcs[col_name] = f.stamp().is_zero() ? incoming : f.stamp();
            }

            std::ostringstream sql;
            sql << "INSERT INTO " << quote_ident(table->name) << " (";
            for (size_t i = 0; i < cols.size(); ++i) {
                if (i > 0) sql << ", ";
                sql << quote_ident(cols[i]);
            }
            sql << ") VALUES (";
            for (size_t i = 0; i < cols.size(); ++i) {
                if (i > 0) sql << ", ";
                sql << "?";
            }
            sql << ")";
            db.execute(sql.str(), params);
            save_row_hlc_meta(db, table->name, v.global_id, meta);
            return true;
        }

        case instr_opcode::geo_list_replace: {
            const auto& v = std::get<instr_geo_list_replace>(instr.payload);
            const auto* table = resolve_table(v.geo_table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.owner_global_id);
            const hlc_stamp incoming{v.hlc, v.actor_hash};

            if (incoming <= meta.created) {
                return false;
            }

            const std::string owner_str = v.owner_global_id.to_string();
            const auto table_cols = db.get_table_info(table->name);
            db.execute("DELETE FROM " + quote_ident(table->name) + " WHERE parent_id = ?", {owner_str});

            const bool has_scope = table_cols.count("scopeKey") > 0;
            for (const auto& box : v.boxes) {
                if (has_scope) {
                    db.execute(
                        "INSERT INTO " + quote_ident(table->name) +
                        " (parent_id, minLat, maxLat, minLon, maxLon, scopeKey) VALUES (?, ?, ?, ?, ?, ?)",
                        {owner_str, box.min_lat, box.max_lat, box.min_lon, box.max_lon, scope_key});
                } else {
                    db.execute(
                        "INSERT INTO " + quote_ident(table->name) +
                        " (parent_id, minLat, maxLat, minLon, maxLon) VALUES (?, ?, ?, ?, ?)",
                        {owner_str, box.min_lat, box.max_lat, box.min_lon, box.max_lon});
                }
            }

            meta.created = incoming;
            save_row_hlc_meta(db, table->name, v.owner_global_id, meta);
            return true;
        }

        case instr_opcode::scope_enter: {
            const auto& v = std::get<instr_scope_enter>(instr.payload);
            const auto* table = resolve_table(v.table_id);
            bool changed = false;
            if (table) {
                changed = apply_full_row(table->name, v.table_id, v.global_id,
                                         hlc_stamp{v.enter_hlc, v.actor_hash}, v.columns, true);
            }
            for (const auto& sub : v.sub_instructions) {
                changed |= apply_instruction(db, schema, scope_key, sub, ids_are_server_ids);
            }
            return changed;
        }

        case instr_opcode::scope_exit: {
            // Local eviction ONLY: removes row from this scope without setting _deleted_hlc
            // and without emitting an upstream EraseObject.
            const auto& v = std::get<instr_scope_exit>(instr.payload);
            const auto* table = resolve_table(v.table_id);
            if (!table) return false;
            row_hlc_meta meta = load_row_hlc_meta(db, table->name, v.global_id);
            const hlc_stamp exit_stamp{v.exit_hlc, v.actor_hash};
            if (exit_stamp < meta.created) {
                return false;  // Newer ScopeEnter/Insert beat this ScopeExit
            }

            const std::string gid_str = v.global_id.to_string();
            const auto table_cols = db.get_table_info(table->name);
            if (table_cols.count("scopeKey")) {
                db.execute("DELETE FROM " + quote_ident(table->name) +
                           " WHERE globalId = ? AND scopeKey = ?",
                           {gid_str, scope_key});
            } else {
                db.execute("DELETE FROM " + quote_ident(table->name) + " WHERE globalId = ?",
                           {gid_str});
            }
            const bool removed = db.changes() > 0;
            // Clear local HLC meta ONLY when a row in this scope was actually removed;
            // if the row already moved to another subscribed scope (ScopeEnter arrived
            // first), leaving meta intact preserves HLC state for the live moved row.
            if (removed) {
                delete_row_hlc_meta(db, table->name, v.global_id);
            }
            return removed;
        }

        case instr_opcode::assert_condition:
            // Verified server-side before commit; client stream apply is a no-op.
            return false;
    }

    return false;
}

size_t sync_v2_applier::apply_batch(database& db,
                                    const schema_intern_map& schema,
                                    const std::string& scope_key,
                                    const std::vector<wire_v2::instruction>& instructions,
                                    bool ids_are_server_ids) {
    const bool own_txn = !db.is_in_transaction();
    if (own_txn) db.begin_transaction();
    try {
        size_t applied = 0;
        for (const auto& instr : instructions) {
            if (apply_instruction(db, schema, scope_key, instr, ids_are_server_ids)) {
                ++applied;
            }
        }
        if (own_txn) db.commit();
        return applied;
    } catch (...) {
        if (own_txn) db.rollback();
        throw;
    }
}

bool sync_v2_applier::evaluate_assert_condition(database& db,
                                                const schema_intern_map& schema,
                                                const wire_v2::instr_assert_condition& cond,
                                                bool ids_are_server_ids) {
    const auto* table = ids_are_server_ids ? schema.table_by_server_id(cond.table_id)
                                           : schema.table_by_local_id(cond.table_id);
    if (!table) return false;
    auto col_name = ids_are_server_ids ? schema.col_name_by_server_id(cond.table_id, cond.col_id)
                                       : schema.col_name_by_local_id(cond.table_id, cond.col_id);
    if (!col_name.has_value()) return false;

    const auto rows = db.query(
        "SELECT " + quote_ident(*col_name) + " AS val FROM " + quote_ident(table->name) +
        " WHERE globalId = ? LIMIT 1",
        {cond.global_id.to_string()});

    if (rows.empty()) {
        return cond.expected_value.is_null();
    }
    return column_values_equal(rows[0].at("val"), cond.expected_value.to_column_value());
}

void sync_v2_applier::evict_scope_local(database& db,
                                        const schema_intern_map& schema,
                                        const std::string& scope_key) {
    const bool own_txn = !db.is_in_transaction();
    if (own_txn) db.begin_transaction();

    try {
        for (const auto& t : schema.tables()) {
            if (!db.table_exists(t.name)) continue;
            const auto cols = db.get_table_info(t.name);
            if (!cols.count("scopeKey")) continue;

            // Remove per-row HLC meta for evicted rows so re-subscribing can bootstrap cleanly
            if (t.kind == wire_v2::table_kind::link_to_one && cols.count("lhs")) {
                const auto rows = db.query(
                    "SELECT DISTINCT lhs FROM " + quote_ident(t.name) + " WHERE scopeKey = ?",
                    {scope_key});
                for (const auto& r : rows) {
                    if (const auto* s = std::get_if<std::string>(&r.at("lhs"))) {
                        delete_row_hlc_meta(db, t.name, uuid_t::from_string(*s));
                    }
                }
            } else if (t.kind == wire_v2::table_kind::geo_list && cols.count("parent_id")) {
                const auto rows = db.query(
                    "SELECT DISTINCT parent_id FROM " + quote_ident(t.name) + " WHERE scopeKey = ?",
                    {scope_key});
                for (const auto& r : rows) {
                    if (const auto* s = std::get_if<std::string>(&r.at("parent_id"))) {
                        delete_row_hlc_meta(db, t.name, uuid_t::from_string(*s));
                    }
                }
            } else if (cols.count("globalId")) {
                const auto rows = db.query(
                    "SELECT globalId FROM " + quote_ident(t.name) + " WHERE scopeKey = ?",
                    {scope_key});
                for (const auto& r : rows) {
                    if (const auto* s = std::get_if<std::string>(&r.at("globalId"))) {
                        delete_row_hlc_meta(db, t.name, uuid_t::from_string(*s));
                    }
                }
            }

            db.execute("DELETE FROM " + quote_ident(t.name) + " WHERE scopeKey = ?", {scope_key});
        }

        // Reset watermark to 0 and mark unsubscribed (EVICT != DELETE)
        scope_record rec;
        if (auto existing = read_scope_record(db, scope_key)) {
            rec = *existing;
        } else {
            rec.scope_key = scope_key;
        }
        rec.watermark_seq = 0;
        rec.state = scope_state::unsubscribed;
        rec.last_accessed_at = now_unix_seconds();
        upsert_scope_record(db, rec);

        if (own_txn) db.commit();
    } catch (...) {
        if (own_txn) db.rollback();
        throw;
    }
}

// ============================================================================
// Sync v2 Local Write Capture Bridge
// ============================================================================

struct sync_v2_capture_bridge {
    std::shared_ptr<const schema_intern_map> local_schema;
    std::shared_ptr<hlc_clock> clock;

    std::mutex owner_mutex;
    std::condition_variable owner_cv;
    synchronizer_v2* sync = nullptr;
    std::vector<std::thread::id> nudge_threads;

    void detach_owner() {
        const auto self_tid = std::this_thread::get_id();
        std::unique_lock<std::mutex> lock(owner_mutex);
        sync = nullptr;
        owner_cv.wait(lock, [&] {
            return std::all_of(nudge_threads.begin(), nudge_threads.end(),
                               [&](const std::thread::id& id) { return id == self_tid; });
        });
    }

    void nudge_upload() {
        const auto self_tid = std::this_thread::get_id();
        synchronizer_v2* target = nullptr;
        {
            std::lock_guard<std::mutex> lock(owner_mutex);
            if (!sync) return;
            if (std::find(nudge_threads.begin(), nudge_threads.end(), self_tid) != nudge_threads.end()) {
                return;  // Avoid re-entrant upload nudge on same thread
            }
            target = sync;
            nudge_threads.push_back(self_tid);
        }
        struct release_guard {
            sync_v2_capture_bridge* self;
            std::thread::id tid;
            ~release_guard() {
                std::lock_guard<std::mutex> lock(self->owner_mutex);
                auto it = std::find(self->nudge_threads.begin(), self->nudge_threads.end(), tid);
                if (it != self->nudge_threads.end()) {
                    self->nudge_threads.erase(it);
                }
                self->owner_cv.notify_all();
            }
        } guard{this, self_tid};

        if (target->is_ready()) {
            try {
                target->upload_pending();
            } catch (...) {
                // Pending outbox rows remain safely persisted in SQLite for retry.
            }
        }
    }
};

// ============================================================================
// synchronizer_v2 State Machine
// ============================================================================

namespace {

/// Sync v2 frame/outbox work on a connection shared with user writer threads:
/// waits for any foreign transaction to finish, then owns an IMMEDIATE
/// transaction while excluding other threads' write statements, so inbound
/// apply never interleaves with (or is rolled back by) a user transaction, and
/// outbox claims never observe uncommitted user rows. Nested use on the owning
/// thread is a no-op. Lock order: exclusive txn BEFORE synchronizer_v2::mutex_.
class sync_exclusive_txn {
public:
    explicit sync_exclusive_txn(database& db) : db_(db) {
        if (db_.exclusive_writer_is_current_thread()) return;
        db_.begin_exclusive_writer_transaction();
        owns_ = true;
    }
    ~sync_exclusive_txn() {
        if (owns_ && !done_) {
            try { db_.end_exclusive_writer_transaction(false); } catch (...) {}
        }
    }
    void commit() {
        if (owns_ && !done_) {
            db_.end_exclusive_writer_transaction(true);  // throws -> destructor rolls back
        }
        done_ = true;
    }
    sync_exclusive_txn(const sync_exclusive_txn&) = delete;
    sync_exclusive_txn& operator=(const sync_exclusive_txn&) = delete;

private:
    database& db_;
    bool owns_ = false;
    bool done_ = false;
};

/// Entry for synchronizer_v2 PUBLIC APIs (which may be called from a user
/// thread that is itself inside a transaction). Always called BEFORE taking
/// synchronizer_v2::mutex_:
///  - nested on the exclusive owner thread: no-op;
///  - another thread's Sync v2 exclusive txn active: wait for it to finish;
///  - connection idle: take an exclusive txn;
///  - otherwise a (caller-owned) user transaction is open: write inline into it.
void enter_sync_db_scope(database& db, std::optional<sync_exclusive_txn>& sx) {
    if (db.is_closed() || db.exclusive_writer_is_current_thread()) return;
    for (;;) {
        if (!db.is_in_transaction()) {
            sx.emplace(db);
            return;
        }
        if (db.foreign_exclusive_writer_active()) {
            db.wait_for_foreign_exclusive_writer();
            continue;
        }
        return;
    }
}

}  // namespace
synchronizer_v2::synchronizer_v2(database& db,
                                 schema_intern_map schema,
                                 sync_v2_config config,
                                 std::unique_ptr<sync_transport> transport)
    : db_(db)
    , schema_(std::move(schema))
    , config_(std::move(config))
    , clock_(std::make_shared<hlc_clock>(
          config_.actor_hash != 0 ? config_.actor_hash : hlc_actor_hash(config_.client_id),
          config_.wall_clock))
    , negotiated_max_frame_bytes_(std::min(config_.max_frame_bytes, wire_v2::kMaxUncompressedFrameBytes))
    , negotiated_intern_(config_.enable_intern)
    , transport_(std::move(transport)) {
    ensure_sync_v2_tables(db_);

    for (const auto& s : config_.initial_scopes) {
        desired_scopes_.insert(s);
    }

    if (transport_) {
        transport_->set_on_open([this]() { on_transport_open(); });
        transport_->set_on_message([this](const transport_message& msg) { on_transport_message(msg); });
        transport_->set_on_error([this](const std::string& err) { on_transport_error(err); });
        transport_->set_on_close([this](int code, const std::string& reason) {
            on_transport_close(code, reason);
        });
    }
}

synchronizer_v2::synchronizer_v2(lattice_db& owner,
                                 schema_intern_map schema,
                                 sync_v2_config config,
                                 std::unique_ptr<sync_transport> transport)
    : synchronizer_v2(owner.db(), std::move(schema), std::move(config), std::move(transport)) {
    owner_db_ = &owner;
    auto local_schema_copy = std::make_shared<schema_intern_map>(schema_.tables());
    capture_bridge_ = std::make_shared<sync_v2_capture_bridge>();
    capture_bridge_->local_schema = std::move(local_schema_copy);
    capture_bridge_->clock = clock_;
    capture_bridge_->sync = this;
    owner_db_->attach_sync_v2_bridge(capture_bridge_);
    if (owner_db_->storage_shared_across_instances()) {
        const std::string& path = owner_db_->config().path;
        instance_registry::instance().set_sync_v2_bridge_for_path(path, capture_bridge_);
        instance_registry::instance().for_each_alive(path, [&](lattice_db* inst) {
            if (inst != owner_db_ && !inst->config().read_only) {
                inst->attach_sync_v2_bridge(capture_bridge_);
            }
        });
    }
}

synchronizer_v2::~synchronizer_v2() {
    if (capture_bridge_) {
        if (owner_db_) {
            if (owner_db_->storage_shared_across_instances()) {
                const std::string& path = owner_db_->config().path;
                instance_registry::instance().clear_sync_v2_bridge_for_path(path, capture_bridge_);
                instance_registry::instance().for_each_alive(path, [&](lattice_db* inst) {
                    inst->detach_sync_v2_bridge(capture_bridge_);
                });
            } else {
                owner_db_->detach_sync_v2_bridge(capture_bridge_);
            }
        }
        capture_bridge_->detach_owner();
    }
    disconnect();
    if (transport_) {
        transport_->set_on_open(nullptr);
        transport_->set_on_message(nullptr);
        transport_->set_on_error(nullptr);
        transport_->set_on_close(nullptr);
        // Drain/destroy transport before destroying mutex_, callback_mutex_, clock_, etc.
        // mutex_ is NOT held here, so in-flight transport callbacks can exit cleanly.
        transport_.reset();
    }
}

void synchronizer_v2::set_state(sync_v2_state next) {
    const sync_v2_state prev = state_.exchange(next, std::memory_order_acq_rel);
    if (prev == next) return;
    on_state_change_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_state_change_;
    }
    if (cb) cb(next);
}

uint8_t synchronizer_v2::next_req_id() {
    uint8_t id = req_id_seq_.fetch_add(1, std::memory_order_relaxed) + 1;
    if (id == 0) {
        id = req_id_seq_.fetch_add(1, std::memory_order_relaxed) + 1;
    }
    return id;
}

void synchronizer_v2::send_wire_frame(const wire_v2::frame& f) {
    if (!transport_) return;
    wire_v2::encode_options opts;
    opts.use_intern = negotiated_intern_;
    opts.allow_zstd = negotiated_zstd_ && static_cast<bool>(config_.compression.compress);
    opts.max_uncompressed_bytes = negotiated_max_frame_bytes_;
    opts.codec = opts.allow_zstd ? &config_.compression : nullptr;
    auto bytes = wire_v2::encode_frame(f, opts);
    transport_->send(transport_message::from_binary(bytes));
}

void synchronizer_v2::connect() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (!transport_) {
        throw std::runtime_error("synchronizer_v2 has no transport");
    }
    if (state() == sync_v2_state::connecting ||
        state() == sync_v2_state::awaiting_hello_ack ||
        state() == sync_v2_state::ready) {
        return;
    }

    if (!config_.pinned_server_certificate_sha256.empty() &&
        !transport_->configure_certificate_pin(config_.pinned_server_certificate_sha256)) {
        throw std::runtime_error("transport failed to configure TLS certificate pin");
    }

    set_state(sync_v2_state::connecting);

    std::map<std::string, std::string> headers;
    headers["Sec-WebSocket-Protocol"] = "lattice.sync.v2";
    if (config_.auth_mode == wire_v2::auth_mode::bearer && !config_.auth_token.empty()) {
        headers["Authorization"] = "Bearer " + config_.auth_token;
    }
    transport_->connect(config_.websocket_url, headers);
}

void synchronizer_v2::disconnect() {
    // Lock order: exclusive txn BEFORE mutex_. Release in-flight claims now when
    // safe; otherwise the next claim (under its exclusive txn) releases them.
    release_in_flight_pending_.store(true, std::memory_order_release);
    {
        std::optional<sync_exclusive_txn> sx;
        try { enter_sync_db_scope(db_, sx); } catch (...) {}
        if (sx || db_.exclusive_writer_is_current_thread()) {
            try {
                outbox_v2::release_in_flight(db_);
                if (sx) sx->commit();
                release_in_flight_pending_.store(false, std::memory_order_release);
            } catch (...) {}
        }
    }
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    const auto st = state();
    if (st == sync_v2_state::disconnected || st == sync_v2_state::closed) return;
    set_state(sync_v2_state::closing);
    active_bootstraps_.clear();
    if (transport_) {
        transport_->disconnect();
    }
    set_state(sync_v2_state::closed);
}

void synchronizer_v2::subscribe(const std::vector<std::string>& scope_keys) {
    if (scope_keys.empty()) return;
    std::optional<sync_exclusive_txn> sx;
    enter_sync_db_scope(db_, sx);
    std::unique_lock<std::recursive_mutex> lock(mutex_);
    for (const auto& sk : scope_keys) {
        desired_scopes_.insert(sk);
        scope_record rec = read_scope_record(db_, sk).value_or(scope_record{sk, 0, scope_state::unsubscribed, 0.0, false});
        if (rec.state == scope_state::unsubscribed || rec.state == scope_state::denied) {
            rec.state = scope_state::subscribing;
        }
        rec.last_accessed_at = now_unix_seconds();
        upsert_scope_record(db_, rec);
    }
    lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
    if (sx) sx->commit();
    lock.lock();
    if (is_ready()) {
        send_subscribe_for_scopes(scope_keys);
    }
}

void synchronizer_v2::unsubscribe(const std::vector<std::string>& scope_keys) {
    if (scope_keys.empty()) return;
    std::optional<sync_exclusive_txn> sx;
    enter_sync_db_scope(db_, sx);
    std::unique_lock<std::recursive_mutex> lock(mutex_);
    for (const auto& sk : scope_keys) {
        desired_scopes_.erase(sk);
        active_bootstraps_.erase(sk);
        if (auto rec = read_scope_record(db_, sk)) {
            rec->state = scope_state::unsubscribed;
            rec->last_accessed_at = now_unix_seconds();
            upsert_scope_record(db_, *rec);
        }
    }
    lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
    if (sx) sx->commit();
    lock.lock();
    if (is_ready()) {
        wire_v2::frame f;
        f.flags = negotiated_intern_ ? wire_v2::kFlagIntern : 0;
        f.req_id = next_req_id();
        f.message = wire_v2::msg_unsubscribe{scope_keys};
        send_wire_frame(f);
    }
}

void synchronizer_v2::cancel_scope_for_eviction(const std::string& scope_key) {
    std::optional<sync_exclusive_txn> sx;
    enter_sync_db_scope(db_, sx);
    {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        if (desired_scopes_.count(scope_key)) {
            unsubscribe({scope_key});
        }
        active_bootstraps_.erase(scope_key);
    }
    if (sx) sx->commit();
}

void synchronizer_v2::evict_scope(const std::string& scope_key) {
    std::optional<sync_exclusive_txn> sx;
    enter_sync_db_scope(db_, sx);
    cancel_scope_for_eviction(scope_key);
    if (owner_db_) {
        owner_db_->evict_scope(scope_key);
    } else {
        sync_v2_applier::evict_scope_local(db_, schema_, scope_key);
    }
    if (sx) sx->commit();
}

std::optional<scope_record> synchronizer_v2::get_scope_record(const std::string& scope_key) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    return read_scope_record(db_, scope_key);
}

int64_t synchronizer_v2::enqueue_local_tx(const std::string& scope_key,
                                          const std::vector<wire_v2::instruction>& instructions,
                                          bool apply_locally) {
    if (instructions.empty()) return 0;
    int64_t tx_id = 0;
    {
        std::optional<sync_exclusive_txn> sx;
        enter_sync_db_scope(db_, sx);
        std::unique_lock<std::recursive_mutex> lock(mutex_);
        const auto stamp = clock_->tick_local();

        const bool own_txn = !db_.is_in_transaction();
        if (own_txn) db_.begin_transaction();
        try {
            if (apply_locally) {
                lattice_db::sync_v2_capture_suppress_guard suppress_capture;
                sync_v2_applier::apply_batch(db_, schema_, scope_key, instructions, false);
            }
            tx_id = outbox_v2::enqueue(db_, scope_key, stamp.raw, instructions);
            if (own_txn) db_.commit();
        } catch (...) {
            if (own_txn) db_.rollback();
            throw;
        }
        lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
        if (sx) sx->commit();
        lock.lock();
    }

    // mutex_ released: upload_pending takes its own exclusive txn first.
    if (is_ready()) {
        upload_pending();
    }
    if (owner_db_ && db_.is_in_transaction() && !db_.exclusive_writer_is_current_thread()) {
        // Enqueued inside an enclosing transaction: upload after it commits.
        owner_db_->mark_sync_v2_outbox_dirty();
    }
    return tx_id;
}

size_t synchronizer_v2::upload_pending() {
    if (!is_ready() || !transport_) return 0;
    // Never claim from a connection with an open transaction we do not own:
    // its rows may be uncommitted and later rolled back. The post-commit
    // nudge (seal -> flush_changes -> nudge_sync_v2_upload) uploads them.
    if (db_.is_in_transaction() && !db_.exclusive_writer_is_current_thread()) {
        if (owner_db_) owner_db_->mark_sync_v2_outbox_dirty();
        return 0;
    }
    std::vector<outbox_v2_entry> batch;
    sync_exclusive_txn claim_txn(db_);
    std::unique_lock<std::recursive_mutex> lock(mutex_);
    if (!is_ready() || !transport_) return 0;
    if (release_in_flight_pending_.exchange(false, std::memory_order_acq_rel)) {
        outbox_v2::release_in_flight(db_);
    }
    batch = outbox_v2::claim_pending(db_);
    lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
    claim_txn.commit();
    lock.lock();

    size_t sent = 0;
    for (const auto& entry : batch) {
        wire_v2::msg_upload_tx msg;
        msg.tx_id = static_cast<uint64_t>(entry.tx_id);
        msg.scope_key = entry.scope_key;
        msg.tx_hlc = entry.hlc;
        msg.origin_actor = clock_->actor_hash();
        msg.instructions = schema_.remap_to_server(entry.instructions);

        wire_v2::frame f;
        f.flags = negotiated_intern_ ? wire_v2::kFlagIntern : 0;
        f.req_id = next_req_id();
        f.message = std::move(msg);
        send_wire_frame(f);
        ++sent;
    }
    return sent;
}

bool synchronizer_v2::send_ephemeral_delta(const std::string& scope_key,
                                           const uuid_t& stream_id,
                                           uint64_t seq,
                                           const std::vector<uint8_t>& payload) {
    // Deliberately touches ZERO SQLite tables/outbox/AuditLog!
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (!is_ready() || !transport_) return false;
    wire_v2::frame f;
    f.flags = negotiated_intern_ ? wire_v2::kFlagIntern : 0;
    f.req_id = 0;
    f.message = wire_v2::msg_ephemeral_delta{scope_key, stream_id, seq, payload};
    send_wire_frame(f);
    return true;
}

bool synchronizer_v2::send_ping() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (!is_ready() || !transport_) return false;
    const uint64_t now_ms = config_.wall_clock
        ? static_cast<uint64_t>(std::max<int64_t>(0, config_.wall_clock()))
        : static_cast<uint64_t>(std::max<int64_t>(0, hlc_clock::default_wall_clock()));
    wire_v2::frame f;
    f.flags = negotiated_intern_ ? wire_v2::kFlagIntern : 0;
    f.req_id = next_req_id();
    f.message = wire_v2::msg_ping{now_ms};
    send_wire_frame(f);
    return true;
}

bool synchronizer_v2::refresh_auth(wire_v2::auth_mode mode, const std::string& auth_token) {
    {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        config_.auth_mode = mode;
        config_.auth_token = auth_token;
        if (!is_ready() || !transport_) return false;
        wire_v2::frame f;
        f.flags = negotiated_intern_ ? wire_v2::kFlagIntern : 0;
        f.req_id = next_req_id();
        f.message = wire_v2::msg_auth_refresh{
            mode,
            mode == wire_v2::auth_mode::transport_managed ? std::string{} : auth_token
        };
        send_wire_frame(f);
    }
    // Retry any pending outbox rows that were held by an AUTH NACK
    // (mutex_ released first: lock order is exclusive txn -> mutex_).
    upload_pending();
    return true;
}

// ============================================================================
// Private Protocol Flow
// ============================================================================

void synchronizer_v2::send_hello() {
    wire_v2::msg_hello hello;
    hello.mode = config_.auth_mode;
    hello.auth_token = (config_.auth_mode == wire_v2::auth_mode::bearer) ? config_.auth_token : "";
    hello.client_id = config_.client_id;
    hello.actor_hash = clock_->actor_hash();
    hello.schema_digest = config_.schema_digest;
    hello.client_hlc = clock_->now_raw();
    hello.capability_flags = wire_v2::kCapEphemeral |
                             (config_.enable_intern ? wire_v2::kCapIntern : 0) |
                             ((config_.enable_zstd && config_.compression.compress) ? wire_v2::kCapZstd : 0);
    hello.client_version = "LatticeCore/4.0.0";

    wire_v2::frame f;
    f.flags = config_.enable_intern ? wire_v2::kFlagIntern : 0;
    f.req_id = next_req_id();
    f.message = std::move(hello);
    set_state(sync_v2_state::awaiting_hello_ack);
    send_wire_frame(f);
}

void synchronizer_v2::send_subscribe_for_scopes(const std::vector<std::string>& scope_keys) {
    if (scope_keys.empty()) return;
    wire_v2::msg_subscribe sub;
    sub.scopes.reserve(scope_keys.size());
    for (const auto& sk : scope_keys) {
        const auto rec = read_scope_record(db_, sk);
        const uint64_t seq = rec.has_value() ? rec->watermark_seq : 0;
        sub.scopes.push_back({sk, seq});
    }
    wire_v2::frame f;
    f.flags = negotiated_intern_ ? wire_v2::kFlagIntern : 0;
    f.req_id = next_req_id();
    f.message = std::move(sub);
    send_wire_frame(f);
}

void synchronizer_v2::on_transport_open() {
    // May run synchronously under mutex_ (from connect()), so never touch the
    // DB here: in-flight claims are released by the next claim's exclusive txn.
    release_in_flight_pending_.store(true, std::memory_order_release);
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    active_bootstraps_.clear();
    send_hello();
}

void synchronizer_v2::on_transport_message(const transport_message& msg) {
    try {
        wire_v2::decode_options opts;
        opts.max_uncompressed_bytes = negotiated_max_frame_bytes_;
        opts.codec = config_.compression.decompress ? &config_.compression : nullptr;
        const wire_v2::frame f = wire_v2::decode_frame(msg.data, opts);

        switch (f.opcode()) {
            case wire_v2::frame_opcode::hello_ack:
                handle_hello_ack(std::get<wire_v2::msg_hello_ack>(f.message));
                break;
            case wire_v2::frame_opcode::sub_ack:
                handle_sub_ack(std::get<wire_v2::msg_sub_ack>(f.message));
                break;
            case wire_v2::frame_opcode::bootstrap_begin:
                handle_bootstrap_begin(std::get<wire_v2::msg_bootstrap_begin>(f.message));
                break;
            case wire_v2::frame_opcode::bootstrap_chunk:
                handle_bootstrap_chunk(std::get<wire_v2::msg_bootstrap_chunk>(f.message));
                break;
            case wire_v2::frame_opcode::bootstrap_end:
                handle_bootstrap_end(std::get<wire_v2::msg_bootstrap_end>(f.message));
                break;
            case wire_v2::frame_opcode::stream_tx:
                handle_stream_tx(std::get<wire_v2::msg_stream_tx>(f.message));
                break;
            case wire_v2::frame_opcode::ack:
                handle_ack(std::get<wire_v2::msg_ack>(f.message));
                break;
            case wire_v2::frame_opcode::nack:
                handle_nack(std::get<wire_v2::msg_nack>(f.message));
                break;
            case wire_v2::frame_opcode::scope_revoked:
                handle_scope_revoked(std::get<wire_v2::msg_scope_revoked>(f.message));
                break;
            case wire_v2::frame_opcode::ephemeral_delta:
                handle_ephemeral_delta(std::get<wire_v2::msg_ephemeral_delta>(f.message));
                break;
            case wire_v2::frame_opcode::pong:
                handle_pong(std::get<wire_v2::msg_pong>(f.message));
                break;
            default:
                on_transport_error("unexpected client-side frame opcode received from server");
                break;
        }
    } catch (const std::exception& e) {
        on_transport_error(std::string("wire_v2 decode/apply error: ") + e.what());
    }
}

void synchronizer_v2::on_transport_error(const std::string& err) {
    on_error_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_error_;
    }
    if (cb) cb(err);
}

void synchronizer_v2::on_transport_close(int /*code*/, const std::string& /*reason*/) {
    // May run synchronously under mutex_ (from disconnect()): defer the
    // in-flight release to the next claim's exclusive txn (no DB access here).
    release_in_flight_pending_.store(true, std::memory_order_release);
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    active_bootstraps_.clear();
    if (state() != sync_v2_state::closing && state() != sync_v2_state::closed) {
        set_state(sync_v2_state::disconnected);
    }
}

void synchronizer_v2::handle_hello_ack(const wire_v2::msg_hello_ack& msg) {
    {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        clock_->observe_remote(msg.server_hlc);
        negotiated_zstd_ = (msg.negotiated_flags & wire_v2::kCapZstd) != 0;
        negotiated_intern_ = (msg.negotiated_flags & wire_v2::kCapIntern) != 0;
        if (msg.max_frame_bytes >= wire_v2::kFrameHeaderBytes) {
            negotiated_max_frame_bytes_ = std::min(
                static_cast<size_t>(msg.max_frame_bytes), wire_v2::kMaxUncompressedFrameBytes);
        }
        if (!msg.tables.empty()) {
            schema_.apply_server_map(msg.tables);
        } else {
            schema_.clear_server_map();
        }
    }

    set_state(sync_v2_state::ready);

    // Re-acquire mutex_ after user on_state_change_(ready) callback so any
    // unsubscribe()/disconnect() made by the callback is respected safely.
    {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        if (!is_ready()) return;
        std::vector<std::string> scopes_to_sub(desired_scopes_.begin(), desired_scopes_.end());
        std::sort(scopes_to_sub.begin(), scopes_to_sub.end());
        if (!scopes_to_sub.empty()) {
            send_subscribe_for_scopes(scopes_to_sub);
        }
    }
    upload_pending();
}

void synchronizer_v2::handle_sub_ack(const wire_v2::msg_sub_ack& msg) {
    on_scope_state_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_scope_state_;
    }
    for (const auto& entry : msg.scopes) {
        {
            sync_exclusive_txn sx(db_);
            std::unique_lock<std::recursive_mutex> lock(mutex_);
            scope_record rec = read_scope_record(db_, entry.scope_key)
                .value_or(scope_record{entry.scope_key, 0, scope_state::unsubscribed, 0.0, false});
            rec.last_accessed_at = now_unix_seconds();
            switch (entry.status) {
                case wire_v2::sub_status::stream:
                    rec.state = scope_state::active;
                    // Do NOT jump watermark_seq forward to entry.watermark_seq here:
                    // Branch 1 already has rec.watermark_seq == entry.watermark_seq,
                    // while Branch 2 must keep rec.watermark_seq until the incremental
                    // STREAM_TX frames actually arrive and commit locally.
                    break;
                case wire_v2::sub_status::bootstrap:
                    rec.state = scope_state::bootstrapping;
                    break;
                case wire_v2::sub_status::denied_auth:
                case wire_v2::sub_status::denied_policy:
                case wire_v2::sub_status::denied_not_found:
                    rec.state = scope_state::denied;
                    desired_scopes_.erase(entry.scope_key);
                    break;
            }
            upsert_scope_record(db_, rec);
            lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
            sx.commit();
            lock.lock();
        }
        if (cb) cb(entry.scope_key, entry.status, entry.watermark_seq, entry.error_message);
    }
}

void synchronizer_v2::handle_bootstrap_begin(const wire_v2::msg_bootstrap_begin& msg) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    clock_->observe_remote(msg.snapshot_hlc);
    bootstrap_buffer buf;
    buf.scope_key = msg.scope_key;
    buf.watermark_seq = msg.watermark_seq;
    buf.snapshot_hlc = msg.snapshot_hlc;
    buf.expected_chunk_index = 0;
    if (msg.estimated_rows > 0 && msg.estimated_rows <= 1'000'000) {
        buf.instructions.reserve(static_cast<size_t>(msg.estimated_rows));
    }
    active_bootstraps_[msg.scope_key] = std::move(buf);
}

void synchronizer_v2::handle_bootstrap_chunk(const wire_v2::msg_bootstrap_chunk& msg) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    auto it = active_bootstraps_.find(msg.scope_key);
    if (it == active_bootstraps_.end()) {
        throw wire_v2::wire_error("BOOTSTRAP_CHUNK received without BOOTSTRAP_BEGIN for scope: " + msg.scope_key);
    }
    if (msg.chunk_index != it->second.expected_chunk_index) {
        throw wire_v2::wire_error("non-contiguous BOOTSTRAP_CHUNK index for scope: " + msg.scope_key);
    }
    ++it->second.expected_chunk_index;
    it->second.instructions.insert(it->second.instructions.end(),
                                   msg.instructions.begin(), msg.instructions.end());
}

void synchronizer_v2::handle_bootstrap_end(const wire_v2::msg_bootstrap_end& msg) {
    size_t applied_count = 0;
    uint64_t final_watermark = msg.watermark_seq;
    std::vector<std::pair<uint64_t, size_t>> replayed_streams;
    {
        sync_exclusive_txn txn(db_);
        std::unique_lock<std::recursive_mutex> lock(mutex_);
        auto it = active_bootstraps_.find(msg.scope_key);
        if (it == active_bootstraps_.end()) {
            throw wire_v2::wire_error("BOOTSTRAP_END received without BOOTSTRAP_BEGIN for scope: " + msg.scope_key);
        }
        if (it->second.watermark_seq != msg.watermark_seq) {
            throw wire_v2::wire_error("BOOTSTRAP_END watermark mismatch for scope: " + msg.scope_key);
        }

        bootstrap_buffer buf = std::move(it->second);
        active_bootstraps_.erase(it);

        // Sort any STREAM_TX messages buffered while this bootstrap was in flight.
        std::stable_sort(buf.buffered_stream_txs.begin(), buf.buffered_stream_txs.end(),
                         [](const wire_v2::msg_stream_tx& a, const wire_v2::msg_stream_tx& b) {
                             return a.scope_seq < b.scope_seq;
                         });

        // Collect all model tables affected by this bootstrap (tables holding
        // pre-existing rows in `buf.scope_key`, plus any model/parent tables
        // referenced by snapshot, buffered STREAM_TX, or pending local overlay)
        // so we can emit exactly ONE compact header-ring wake row per affected
        // table instead of N per-row AuditLog writes.
        std::set<std::string> affected_model_tables;
        auto record_affected_table = [&](const sync_v2_table_schema* tbl) {
            if (!tbl) return;
            if (tbl->kind == wire_v2::table_kind::model) {
                affected_model_tables.insert(tbl->name);
            } else if (!tbl->lhs_table.empty()) {
                affected_model_tables.insert(tbl->lhs_table);
            } else if (!tbl->name.empty() && tbl->name[0] == '_' && db_.table_exists("_lattice_meta")) {
                auto meta_rows = db_.query(
                    "SELECT value FROM _lattice_meta WHERE key = ?",
                    {"internal_table:" + tbl->name});
                if (!meta_rows.empty()) {
                    if (const auto* val = std::get_if<std::string>(&meta_rows[0].at("value"))) {
                        size_t pos = 0;
                        while (pos < val->size()) {
                            const auto semi = val->find(';', pos);
                            const auto seg = (semi == std::string::npos)
                                ? val->substr(pos)
                                : val->substr(pos, semi - pos);
                            const auto colon = seg.find(':');
                            const std::string parent = (colon == std::string::npos)
                                ? seg
                                : seg.substr(0, colon);
                            if (!parent.empty()) affected_model_tables.insert(parent);
                            pos = (semi == std::string::npos) ? val->size() : semi + 1;
                        }
                    }
                }
            }
        };
        std::function<void(const wire_v2::instruction&, bool)> collect_instr_tables;
        collect_instr_tables = [&](const wire_v2::instruction& instr, bool server_ids) {
            using namespace wire_v2;
            auto lookup = [&](uint64_t tid) -> const sync_v2_table_schema* {
                return server_ids ? schema_.table_by_server_id(tid) : schema_.table_by_local_id(tid);
            };
            switch (instr.opcode()) {
                case instr_opcode::insert_object:
                    record_affected_table(lookup(std::get<instr_insert_object>(instr.payload).table_id));
                    break;
                case instr_opcode::update_columns:
                    record_affected_table(lookup(std::get<instr_update_columns>(instr.payload).table_id));
                    break;
                case instr_opcode::erase_object:
                    record_affected_table(lookup(std::get<instr_erase_object>(instr.payload).table_id));
                    break;
                case instr_opcode::set_link:
                    record_affected_table(lookup(std::get<instr_set_link>(instr.payload).link_table_id));
                    break;
                case instr_opcode::link_list_insert:
                    record_affected_table(lookup(std::get<instr_link_list_insert>(instr.payload).link_table_id));
                    break;
                case instr_opcode::link_list_move:
                    record_affected_table(lookup(std::get<instr_link_list_move>(instr.payload).link_table_id));
                    break;
                case instr_opcode::link_list_erase:
                    record_affected_table(lookup(std::get<instr_link_list_erase>(instr.payload).link_table_id));
                    break;
                case instr_opcode::union_upsert:
                    record_affected_table(lookup(std::get<instr_union_upsert>(instr.payload).union_table_id));
                    break;
                case instr_opcode::geo_list_replace:
                    record_affected_table(lookup(std::get<instr_geo_list_replace>(instr.payload).geo_table_id));
                    break;
                case instr_opcode::scope_enter: {
                    const auto& se = std::get<instr_scope_enter>(instr.payload);
                    record_affected_table(lookup(se.table_id));
                    for (const auto& sub : se.sub_instructions) {
                        collect_instr_tables(sub, server_ids);
                    }
                    break;
                }
                case instr_opcode::scope_exit:
                    record_affected_table(lookup(std::get<instr_scope_exit>(instr.payload).table_id));
                    break;
                case instr_opcode::assert_condition:
                    break;
            }
        };

        if (owner_db_) {
            for (const auto& t : schema_.tables()) {
                if (t.kind != wire_v2::table_kind::model || !db_.table_exists(t.name)) continue;
                const auto cols = db_.get_table_info(t.name);
                if (!cols.count("scopeKey")) continue;
                auto existing = db_.query(
                    "SELECT 1 FROM " + quote_ident(t.name) + " WHERE scopeKey = ? LIMIT 1",
                    {buf.scope_key});
                if (!existing.empty()) {
                    affected_model_tables.insert(t.name);
                }
            }
            for (const auto& instr : buf.instructions) {
                collect_instr_tables(instr, true);
            }
            for (const auto& stx : buf.buffered_stream_txs) {
                if (stx.scope_seq <= buf.watermark_seq) continue;
                for (const auto& instr : stx.instructions) {
                    collect_instr_tables(instr, true);
                }
            }
        }

        // Atomic scope replacement inside ONE SQLite transaction:
        // 1. Suppress per-row AuditLog triggers (`_SyncControl.disabled = 1`)
        //    so bulk snapshot apply never overflows `bounded_header_ring`.
        // 2. Evict stale local rows for this scope (outbox-suppressed; delegates
        //    to `lattice_db::evict_scope` when owned so FTS5/vec0/R*Tree/unions
        //    and HLC meta clean up with zero orphans).
        // 3. Apply all staged snapshot instructions.
        // 4. Replay any buffered STREAM_TX with scope_seq > snapshot watermark.
        // 5. Re-overlay any pending local outbox instructions for this scope so
        //    un-ACKed offline local edits merge cleanly on top of the snapshot via HLC.
        // 6. Persist final contiguous watermark_seq and mark scope active.
        // 7. Restore `_SyncControl.disabled` and emit ONE compact header-ring
        //    wake row per affected model table for cross-process observers.
        struct sync_control_suppress_guard {
            database& db;
            bool active = false;
            int64_t prev_disabled = 0;

            sync_control_suppress_guard(database& d, bool enable) : db(d) {
                if (!enable || !db.table_exists("_SyncControl")) return;
                auto rows = db.query("SELECT disabled FROM main._SyncControl WHERE id = 1");
                if (!rows.empty()) {
                    if (const auto* v = std::get_if<int64_t>(&rows[0].at("disabled"))) {
                        prev_disabled = *v;
                    }
                }
                db.execute("UPDATE main._SyncControl SET disabled = 1 WHERE id = 1");
                active = true;
            }

            void restore() {
                if (!active) return;
                active = false;
                db.execute("UPDATE main._SyncControl SET disabled = ? WHERE id = 1", {prev_disabled});
            }

            ~sync_control_suppress_guard() {
                if (active) {
                    try {
                        db.execute("UPDATE main._SyncControl SET disabled = ? WHERE id = 1", {prev_disabled});
                    } catch (...) {}
                }
            }
        };

        lattice_db::sync_v2_capture_suppress_guard suppress_capture;
        sync_control_suppress_guard suppress(db_, owner_db_ != nullptr);
        if (owner_db_) {
            owner_db_->evict_scope(buf.scope_key);
        } else {
            sync_v2_applier::evict_scope_local(db_, schema_, buf.scope_key);
        }
        applied_count = sync_v2_applier::apply_batch(db_, schema_, buf.scope_key, buf.instructions, true);

        final_watermark = buf.watermark_seq;
        for (const auto& stx : buf.buffered_stream_txs) {
            if (stx.scope_seq <= final_watermark) continue;
            const size_t stx_applied = sync_v2_applier::apply_batch(
                db_, schema_, buf.scope_key, stx.instructions, true);
            if (stx.scope_seq == final_watermark + 1) {
                final_watermark = stx.scope_seq;
            }
            replayed_streams.emplace_back(stx.scope_seq, stx_applied);
        }

        const auto pending_local = outbox_v2::read_all(db_, buf.scope_key);
        for (const auto& pending : pending_local) {
            if (owner_db_) {
                for (const auto& instr : pending.instructions) {
                    collect_instr_tables(instr, false);
                }
            }
            sync_v2_applier::apply_batch(db_, schema_, buf.scope_key, pending.instructions, false);
        }

        scope_record rec = read_scope_record(db_, buf.scope_key)
            .value_or(scope_record{buf.scope_key, 0, scope_state::active, 0.0, false});
        rec.watermark_seq = final_watermark;
        rec.state = scope_state::active;
        rec.last_accessed_at = now_unix_seconds();
        upsert_scope_record(db_, rec);

        suppress.restore();

        if (owner_db_ &&
            owner_db_->config().local_history.mode != local_history_mode::none &&
            db_.table_exists("AuditLog")) {
            for (const auto& model_table : affected_model_tables) {
                db_.execute(
                    "INSERT INTO AuditLog(tableName, operation, rowId, globalRowId, "
                    "changedFields, changedFieldsNames, isFromRemote, isSynchronized) "
                    "VALUES (?, 'UPDATE', 0, '', '{}', '', 1, 1)",
                    {model_table});
            }
        }

        lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
        txn.commit();
        lock.lock();
    }

    on_bootstrap_complete_fn bcb;
    on_stream_tx_fn scb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        bcb = on_bootstrap_complete_;
        scb = on_stream_tx_;
    }
    if (bcb) bcb(msg.scope_key, final_watermark, applied_count);
    if (scb) {
        for (const auto& [seq, cnt] : replayed_streams) {
            scb(msg.scope_key, seq, cnt);
        }
    }
}

void synchronizer_v2::handle_stream_tx(const wire_v2::msg_stream_tx& msg) {
    size_t applied_count = 0;
    {
        sync_exclusive_txn txn(db_);
        std::unique_lock<std::recursive_mutex> lock(mutex_);
        clock_->observe_remote(msg.tx_hlc);

        // If a bootstrap is currently in flight for this scope, buffer live
        // STREAM_TX messages past the snapshot watermark so BOOTSTRAP_END
        // replays them atomically after snapshot replacement instead of wiping them.
        auto bit = active_bootstraps_.find(msg.scope_key);
        if (bit != active_bootstraps_.end()) {
            if (msg.scope_seq > bit->second.watermark_seq) {
                bit->second.buffered_stream_txs.push_back(msg);
            }
            return;
        }

        lattice_db::sync_v2_capture_suppress_guard suppress_capture;
        int64_t audit_before = 0;
        const bool mark_remote_audit = (owner_db_ != nullptr) && db_.table_exists("AuditLog");
        if (mark_remote_audit) {
            auto max_rows = db_.query("SELECT COALESCE(MAX(id), 0) AS max_id FROM AuditLog");
            if (!max_rows.empty()) {
                if (const auto* v = std::get_if<int64_t>(&max_rows[0].at("max_id"))) {
                    audit_before = *v;
                }
            }
        }
        applied_count = sync_v2_applier::apply_batch(db_, schema_, msg.scope_key, msg.instructions, true);
        if (mark_remote_audit) {
            db_.execute(
                "UPDATE AuditLog SET isFromRemote = 1, isSynchronized = 1 WHERE id > ?",
                {audit_before});
        }

        scope_record rec = read_scope_record(db_, msg.scope_key)
            .value_or(scope_record{msg.scope_key, 0, scope_state::active, 0.0, false});
        // Advance watermark only when contiguous so a gap never skips unreceived seqs.
        if (msg.scope_seq == rec.watermark_seq + 1) {
            rec.watermark_seq = msg.scope_seq;
        }
        rec.state = scope_state::active;
        rec.last_accessed_at = now_unix_seconds();
        upsert_scope_record(db_, rec);

        lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
        txn.commit();
        lock.lock();
    }

    on_stream_tx_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_stream_tx_;
    }
    if (cb) cb(msg.scope_key, msg.scope_seq, applied_count);
}

void synchronizer_v2::handle_ack(const wire_v2::msg_ack& msg) {
    {
        sync_exclusive_txn txn(db_);
        std::unique_lock<std::recursive_mutex> lock(mutex_);
        clock_->observe_remote(msg.server_hlc);

        // Immediately truncate outbox rows <= acked_tx_id for this scope (0 rows at rest on ACK!)
        outbox_v2::ack_through(db_, msg.scope_key, static_cast<int64_t>(msg.acked_tx_id));

        // Only advance watermark_seq on ACK when strictly contiguous (watermark + 1).
        // Never jump over unreceived peer commits (e.g. client at 50, peer committed 51/52,
        // client receives ACK(53) before STREAM_TX(51,52)): jumping to 53 would cause
        // reconnect SUBSCRIBE(53) to hit Branch 1 and permanently lose 51 and 52.
        if (msg.scope_seq > 0) {
            scope_record rec = read_scope_record(db_, msg.scope_key)
                .value_or(scope_record{msg.scope_key, 0, scope_state::active, 0.0, false});
            if (msg.scope_seq == rec.watermark_seq + 1) {
                rec.watermark_seq = msg.scope_seq;
            }
            rec.last_accessed_at = now_unix_seconds();
            upsert_scope_record(db_, rec);
        }
        lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
        txn.commit();
        lock.lock();
    }

    on_ack_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_ack_;
    }
    if (cb) cb(msg);

    // Push any remaining pending transactions queued while previous batch was in flight
    upload_pending();
}

void synchronizer_v2::handle_nack(const wire_v2::msg_nack& msg) {
    {
        sync_exclusive_txn txn(db_);
        std::unique_lock<std::recursive_mutex> lock(mutex_);
        switch (msg.code) {
            case wire_v2::nack_code::transient:
            case wire_v2::nack_code::auth:
                // Keep in outbox as not-in-flight so caller/reconnect can retry cleanly
                outbox_v2::release_in_flight(db_, static_cast<int64_t>(msg.tx_id));
                break;
            case wire_v2::nack_code::cas_conflict:
            case wire_v2::nack_code::policy:
            case wire_v2::nack_code::schema:
                // Permanent rejection: remove rejected tx so it does not poison head-of-line
                outbox_v2::drop_tx(db_, msg.scope_key, static_cast<int64_t>(msg.tx_id));
                break;
        }
        lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
        txn.commit();
        lock.lock();
    }

    on_nack_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_nack_;
    }
    if (cb) cb(msg);
}

void synchronizer_v2::handle_scope_revoked(const wire_v2::msg_scope_revoked& msg) {
    {
        lattice_db::sync_v2_capture_suppress_guard suppress_capture;
        sync_exclusive_txn txn(db_);
        std::unique_lock<std::recursive_mutex> lock(mutex_);
        desired_scopes_.erase(msg.scope_key);
        active_bootstraps_.erase(msg.scope_key);

        std::set<std::string> affected_model_tables;
        if (owner_db_) {
            for (const auto& t : schema_.tables()) {
                if (t.kind != wire_v2::table_kind::model || !db_.table_exists(t.name)) continue;
                const auto cols = db_.get_table_info(t.name);
                if (!cols.count("scopeKey")) continue;
                auto existing = db_.query(
                    "SELECT 1 FROM " + quote_ident(t.name) + " WHERE scopeKey = ? LIMIT 1",
                    {msg.scope_key});
                if (!existing.empty()) {
                    affected_model_tables.insert(t.name);
                }
            }
        }

        if (owner_db_) {
            owner_db_->evict_scope(msg.scope_key);
        } else {
            sync_v2_applier::evict_scope_local(db_, schema_, msg.scope_key);
        }
        // Drop any pending outbox rows for revoked scope
        db_.execute("DELETE FROM _lattice_sync_outbox_v2 WHERE scope_key = ?", {msg.scope_key});

        // Emit ONE compact header-ring wake row per affected model table so
        // cross-process peers and cached Results / observers invalidate immediately.
        if (owner_db_ &&
            owner_db_->config().local_history.mode != local_history_mode::none &&
            db_.table_exists("AuditLog")) {
            for (const auto& model_table : affected_model_tables) {
                db_.execute(
                    "INSERT INTO AuditLog(tableName, operation, rowId, globalRowId, "
                    "changedFields, changedFieldsNames, isFromRemote, isSynchronized) "
                    "VALUES (?, 'UPDATE', 0, '', '{}', '', 1, 1)",
                    {model_table});
            }
        }

        lock.unlock();  // never drain/nudge while holding mutex_ (lock order: exclusive -> mutex_)
        txn.commit();
        lock.lock();
    }

    on_scope_revoked_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_scope_revoked_;
    }
    if (cb) cb(msg);
}

void synchronizer_v2::handle_ephemeral_delta(const wire_v2::msg_ephemeral_delta& msg) {
    // Pure in-memory sideband dispatch: zero SQLite writes or queries!
    on_ephemeral_delta_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_ephemeral_delta_;
    }
    if (cb) cb(msg);
}

void synchronizer_v2::handle_pong(const wire_v2::msg_pong& msg) {
    {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        clock_->observe_remote(msg.server_hlc);
    }
    on_pong_fn cb;
    {
        std::lock_guard<std::mutex> lock(callback_mutex_);
        cb = on_pong_;
    }
    if (cb) cb(msg);
}

// ============================================================================
// Callback Setters
// ============================================================================

void synchronizer_v2::set_on_state_change(on_state_change_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_state_change_ = std::move(fn);
}

void synchronizer_v2::set_on_scope_state(on_scope_state_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_scope_state_ = std::move(fn);
}

void synchronizer_v2::set_on_bootstrap_complete(on_bootstrap_complete_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_bootstrap_complete_ = std::move(fn);
}

void synchronizer_v2::set_on_stream_tx(on_stream_tx_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_stream_tx_ = std::move(fn);
}

void synchronizer_v2::set_on_ack(on_ack_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_ack_ = std::move(fn);
}

void synchronizer_v2::set_on_nack(on_nack_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_nack_ = std::move(fn);
}

void synchronizer_v2::set_on_scope_revoked(on_scope_revoked_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_scope_revoked_ = std::move(fn);
}

void synchronizer_v2::set_on_ephemeral_delta(on_ephemeral_delta_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_ephemeral_delta_ = std::move(fn);
}

void synchronizer_v2::set_on_pong(on_pong_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_pong_ = std::move(fn);
}

void synchronizer_v2::set_on_error(on_error_fn fn) {
    std::lock_guard<std::mutex> lock(callback_mutex_);
    on_error_ = std::move(fn);
}

// ============================================================================
// lattice_db Local Write Capture -> `_lattice_sync_outbox_v2`
// ============================================================================

namespace {

wire_v2::wire_value column_value_to_wire_value(const column_value_t& val,
                                               const sync_v2_column_schema* col_schema) {
    if (std::holds_alternative<std::nullptr_t>(val)) {
        return wire_v2::wire_value(nullptr);
    }
    if (col_schema) {
        if (col_schema->is_vector) {
            if (const auto* blob = std::get_if<std::vector<uint8_t>>(&val)) {
                if (blob->size() % sizeof(float) == 0) {
                    wire_v2::float32_vec vec;
                    vec.values.resize(blob->size() / sizeof(float));
                    if (!blob->empty()) {
                        std::memcpy(vec.values.data(), blob->data(), blob->size());
                    }
                    return wire_v2::wire_value(std::move(vec));
                }
            }
        } else if (col_schema->is_timestamp) {
            if (const auto* d = std::get_if<double>(&val)) {
                return wire_v2::wire_value(wire_v2::timestamp_f64{*d});
            }
            if (const auto* i = std::get_if<int64_t>(&val)) {
                return wire_v2::wire_value(wire_v2::timestamp_f64{static_cast<double>(*i)});
            }
        } else if (col_schema->is_uuid) {
            if (const auto* s = std::get_if<std::string>(&val)) {
                const auto u = uuid_t::from_string(*s);
                if (!u.is_nil() || *s == "00000000-0000-0000-0000-000000000000") {
                    return wire_v2::wire_value(u);
                }
            }
        }
    }
    return wire_v2::wire_value::from_column_value(val);
}

const sync_v2_column_schema* find_column_schema(const sync_v2_table_schema& tbl,
                                                const std::string& col_name) {
    for (const auto& c : tbl.columns) {
        if (c.name == col_name) return &c;
    }
    return nullptr;
}

bool extract_double_value(const column_value_t& v, double& out) {
    if (const auto* d = std::get_if<double>(&v)) {
        out = *d;
        return true;
    }
    if (const auto* i = std::get_if<int64_t>(&v)) {
        out = static_cast<double>(*i);
        return true;
    }
    return false;
}

wire_v2::instruction build_insert_object_instruction(
    const sync_v2_table_schema& tbl,
    const schema_intern_map& local_schema,
    uint64_t tid,
    const uuid_t& gid,
    const std::string& scope_key,
    const std::vector<std::pair<std::string, column_value_t>>& values,
    const hlc_stamp& stamp,
    row_hlc_meta& out_meta) {
    std::unordered_map<std::string, const column_value_t*> val_map;
    val_map.reserve(values.size());
    for (const auto& [k, v] : values) {
        val_map[k] = &v;
    }

    wire_v2::instr_insert_object ins;
    ins.table_id = tid;
    ins.global_id = gid;
    ins.insert_hlc = stamp.raw;
    ins.actor_hash = stamp.actor_hash;

    out_meta.created = stamp;
    out_meta.deleted = hlc_stamp{};
    out_meta.col_hlcs.clear();

    // Emit reserved system column col_id == 0 ("scopeKey") explicitly.
    ins.columns.push_back(wire_v2::col_mutation{
        schema_intern_map::kScopeKeyColId,
        wire_v2::wire_value(scope_key),
        stamp.raw,
        stamp.actor_hash,
    });
    out_meta.col_hlcs["scopeKey"] = stamp;

    for (const auto& col : tbl.columns) {
        if (col.name == "id" || col.name == "globalId" || col.name == "scopeKey") continue;
        const uint64_t cid = local_schema.local_col_id(tbl.name, col.name);
        if (cid == 0) continue;

        if (col.is_geo_bounds) {
            auto it_min_lat = val_map.find(col.name + "_minLat");
            auto it_max_lat = val_map.find(col.name + "_maxLat");
            auto it_min_lon = val_map.find(col.name + "_minLon");
            auto it_max_lon = val_map.find(col.name + "_maxLon");
            if (it_min_lat != val_map.end() && it_max_lat != val_map.end() &&
                it_min_lon != val_map.end() && it_max_lon != val_map.end()) {
                double min_lat = 0.0, max_lat = 0.0, min_lon = 0.0, max_lon = 0.0;
                if (extract_double_value(*it_min_lat->second, min_lat) &&
                    extract_double_value(*it_max_lat->second, max_lat) &&
                    extract_double_value(*it_min_lon->second, min_lon) &&
                    extract_double_value(*it_max_lon->second, max_lon)) {
                    ins.columns.push_back(wire_v2::col_mutation{
                        cid,
                        wire_v2::wire_value(geo_bounds{min_lat, max_lat, min_lon, max_lon}),
                        stamp.raw,
                        stamp.actor_hash,
                    });
                    out_meta.col_hlcs[col.name] = stamp;
                } else if (std::holds_alternative<std::nullptr_t>(*it_min_lat->second)) {
                    ins.columns.push_back(wire_v2::col_mutation{
                        cid, wire_v2::wire_value(nullptr), stamp.raw, stamp.actor_hash,
                    });
                    out_meta.col_hlcs[col.name] = stamp;
                }
            }
            continue;
        }

        auto vit = val_map.find(col.name);
        if (vit == val_map.end()) continue;
        ins.columns.push_back(wire_v2::col_mutation{
            cid,
            column_value_to_wire_value(*vit->second, &col),
            stamp.raw,
            stamp.actor_hash,
        });
        out_meta.col_hlcs[col.name] = stamp;
    }

    return wire_v2::instruction{std::move(ins)};
}

std::string normalize_scope_key(const std::string& scope_key) {
    return scope_key.empty() ? std::string(kDefaultScopeKey) : scope_key;
}

}  // namespace

void lattice_db::attach_sync_v2_bridge(std::shared_ptr<sync_v2_capture_bridge> bridge) {
    std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
    sync_v2_bridge_ = std::move(bridge);
    has_sync_v2_bridge_.store(sync_v2_bridge_ != nullptr, std::memory_order_release);
}

void lattice_db::detach_sync_v2_bridge(const std::shared_ptr<sync_v2_capture_bridge>& bridge) {
    std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
    if (sync_v2_bridge_ == bridge) {
        sync_v2_bridge_.reset();
        has_sync_v2_bridge_.store(false, std::memory_order_release);
    }
}

void lattice_db::clear_sync_v2_bridge() noexcept {
    std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
    sync_v2_bridge_.reset();
    has_sync_v2_bridge_.store(false, std::memory_order_release);
}

bool lattice_db::is_sync_v2_capture_enabled() const {
    if (!has_sync_v2_bridge_.load(std::memory_order_acquire)) return false;
    if (tls_suppress_sync_v2_capture_ || tls_evicting_scope_) return false;
    if (applying_remote_changes_.load(std::memory_order_acquire)) return false;
    if (closed_.load(std::memory_order_acquire) || config_.read_only) return false;
    if (read_sync_disabled_flag() != 0) return false;
    return true;
}

void lattice_db::nudge_sync_v2_upload() {
    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (bridge) {
        bridge->nudge_upload();
    }
}

std::string lattice_db::midpoint_list_ord(std::string_view prev_ord, std::string_view next_ord) {
    // Strip any non-canonical trailing '0' from upper bound if legacy data exists.
    std::string next_clean(next_ord);
    while (!next_clean.empty() && next_clean.back() == '0') {
        next_clean.pop_back();
    }
    if (next_clean.empty()) {
        if (prev_ord.empty()) return next_ord_key("");
        return fractional_index::midpoint(prev_ord, "");
    }
    if (!prev_ord.empty() && !(prev_ord < next_clean)) {
        return next_ord_key(std::string(prev_ord));
    }
    return fractional_index::midpoint(prev_ord, next_clean);
}

void lattice_db::capture_sync_v2_insert(
    const std::string& table_name,
    const std::string& global_id,
    const std::string& scope_key,
    const std::vector<std::pair<std::string, column_value_t>>& values) {
    if (!is_sync_v2_capture_enabled() || global_id.empty()) return;
    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t tid = schema.local_table_id(table_name);
    const auto* tbl = schema.table_by_local_id(tid);
    if (!tbl || tbl->kind != wire_v2::table_kind::model) return;

    const uuid_t gid = uuid_t::from_string(global_id);
    if (gid.is_nil()) return;

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    row_hlc_meta meta;
    auto instr = build_insert_object_instruction(*tbl, schema, tid, gid, effective_scope, values, stamp, meta);

    save_row_hlc_meta(*db_, table_name, gid, meta);
    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {std::move(instr)});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_insert_bulk(
    const std::string& table_name,
    const std::string& scope_key,
    const std::vector<std::pair<std::string, std::vector<std::pair<std::string, column_value_t>>>>& items) {
    if (!is_sync_v2_capture_enabled() || items.empty()) return;
    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t tid = schema.local_table_id(table_name);
    const auto* tbl = schema.table_by_local_id(tid);
    if (!tbl || tbl->kind != wire_v2::table_kind::model) return;

    const std::string effective_scope = normalize_scope_key(scope_key);
    std::vector<wire_v2::instruction> instrs;
    instrs.reserve(items.size());
    hlc_t max_hlc = 0;

    for (const auto& [gid_str, values] : items) {
        if (gid_str.empty()) continue;
        const uuid_t gid = uuid_t::from_string(gid_str);
        if (gid.is_nil()) continue;
        const hlc_stamp stamp = bridge->clock->tick_local();
        max_hlc = std::max(max_hlc, stamp.raw);
        row_hlc_meta meta;
        instrs.push_back(build_insert_object_instruction(
            *tbl, schema, tid, gid, effective_scope, values, stamp, meta));
        save_row_hlc_meta(*db_, table_name, gid, meta);
    }
    if (instrs.empty()) return;

    outbox_v2::enqueue(*db_, effective_scope, max_hlc, instrs);
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_update_column(
    const std::string& table_name,
    int64_t row_id,
    const std::string& col_name,
    const column_value_t& value,
    const std::optional<std::string>& old_scope_key) {
    if (!is_sync_v2_capture_enabled() || row_id == 0) return;
    if (col_name == "id" || col_name == "globalId") return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t tid = schema.local_table_id(table_name);
    const auto* tbl = schema.table_by_local_id(tid);
    if (!tbl || tbl->kind != wire_v2::table_kind::model) return;

    const bool is_scope_col = (col_name == "scopeKey");
    uint64_t cid = schema_intern_map::kScopeKeyColId;
    const sync_v2_column_schema* col_schema = nullptr;
    if (!is_scope_col) {
        cid = schema.local_col_id(table_name, col_name);
        if (cid == 0) return;
        col_schema = find_column_schema(*tbl, col_name);
    }

    const bool has_scope_col = db_->get_table_info(table_name).count("scopeKey") > 0;
    const std::string sel_sql = has_scope_col
        ? ("SELECT globalId, scopeKey FROM " + quote_ident(table_name) + " WHERE id = ? LIMIT 1")
        : ("SELECT globalId FROM " + quote_ident(table_name) + " WHERE id = ? LIMIT 1");
    auto rows = db_->query(sel_sql, {row_id});
    if (rows.empty()) return;

    auto gid_it = rows[0].find("globalId");
    if (gid_it == rows[0].end() || !std::holds_alternative<std::string>(gid_it->second)) return;
    const uuid_t gid = uuid_t::from_string(std::get<std::string>(gid_it->second));
    if (gid.is_nil()) return;

    std::string current_scope = kDefaultScopeKey;
    if (has_scope_col) {
        auto sk_it = rows[0].find("scopeKey");
        if (sk_it != rows[0].end() && std::holds_alternative<std::string>(sk_it->second)) {
            current_scope = normalize_scope_key(std::get<std::string>(sk_it->second));
        }
    }
    const std::string outbox_scope = (is_scope_col && old_scope_key.has_value() && !old_scope_key->empty())
        ? *old_scope_key
        : current_scope;

    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_update_columns upd;
    upd.table_id = tid;
    upd.global_id = gid;
    upd.columns.push_back(wire_v2::col_mutation{
        cid,
        is_scope_col ? wire_v2::wire_value::from_column_value(value)
                     : column_value_to_wire_value(value, col_schema),
        stamp.raw,
        stamp.actor_hash,
    });

    row_hlc_meta meta = load_row_hlc_meta(*db_, table_name, gid);
    meta.col_hlcs[col_name] = stamp;
    save_row_hlc_meta(*db_, table_name, gid, meta);

    outbox_v2::enqueue(*db_, outbox_scope, stamp.raw, {wire_v2::instruction{std::move(upd)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_update_geo_bounds(
    const std::string& table_name,
    int64_t row_id,
    const std::string& prop_name,
    const std::optional<geo_bounds>& bounds) {
    if (!is_sync_v2_capture_enabled() || row_id == 0) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t tid = schema.local_table_id(table_name);
    const auto* tbl = schema.table_by_local_id(tid);
    if (!tbl || tbl->kind != wire_v2::table_kind::model) return;
    const uint64_t cid = schema.local_col_id(table_name, prop_name);
    if (cid == 0) return;

    const bool has_scope_col = db_->get_table_info(table_name).count("scopeKey") > 0;
    const std::string sel_sql = has_scope_col
        ? ("SELECT globalId, scopeKey FROM " + quote_ident(table_name) + " WHERE id = ? LIMIT 1")
        : ("SELECT globalId FROM " + quote_ident(table_name) + " WHERE id = ? LIMIT 1");
    auto rows = db_->query(sel_sql, {row_id});
    if (rows.empty()) return;

    auto gid_it = rows[0].find("globalId");
    if (gid_it == rows[0].end() || !std::holds_alternative<std::string>(gid_it->second)) return;
    const uuid_t gid = uuid_t::from_string(std::get<std::string>(gid_it->second));
    if (gid.is_nil()) return;

    std::string scope_key = kDefaultScopeKey;
    if (has_scope_col) {
        auto sk_it = rows[0].find("scopeKey");
        if (sk_it != rows[0].end() && std::holds_alternative<std::string>(sk_it->second)) {
            scope_key = normalize_scope_key(std::get<std::string>(sk_it->second));
        }
    }

    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_update_columns upd;
    upd.table_id = tid;
    upd.global_id = gid;
    upd.columns.push_back(wire_v2::col_mutation{
        cid,
        bounds.has_value() ? wire_v2::wire_value(*bounds) : wire_v2::wire_value(nullptr),
        stamp.raw,
        stamp.actor_hash,
    });

    row_hlc_meta meta = load_row_hlc_meta(*db_, table_name, gid);
    meta.col_hlcs[prop_name] = stamp;
    save_row_hlc_meta(*db_, table_name, gid, meta);

    outbox_v2::enqueue(*db_, scope_key, stamp.raw, {wire_v2::instruction{std::move(upd)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_erase(
    const std::string& table_name,
    const std::string& global_id,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || global_id.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t tid = schema.local_table_id(table_name);
    if (tid == 0) return;

    const uuid_t gid = uuid_t::from_string(global_id);
    if (gid.is_nil()) return;

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_erase_object er;
    er.table_id = tid;
    er.global_id = gid;
    er.deleted_hlc = stamp.raw;
    er.actor_hash = stamp.actor_hash;

    row_hlc_meta meta = load_row_hlc_meta(*db_, table_name, gid);
    meta.deleted = stamp;
    meta.col_hlcs.clear();
    save_row_hlc_meta(*db_, table_name, gid, meta);

    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(er)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_set_link(
    const std::string& link_table,
    const std::string& lhs_gid,
    const std::optional<std::string>& rhs_gid,
    const std::string& rhs_table,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || lhs_gid.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t ltid = schema.local_table_id(link_table);
    const auto* tbl = schema.table_by_local_id(ltid);
    if (!tbl || tbl->kind != wire_v2::table_kind::link_to_one) return;

    const uuid_t lhs = uuid_t::from_string(lhs_gid);
    if (lhs.is_nil()) return;

    std::optional<uuid_t> rhs_uuid;
    uint64_t rhs_type_id = 0;
    if (rhs_gid.has_value() && !rhs_gid->empty()) {
        const uuid_t r = uuid_t::from_string(*rhs_gid);
        if (r.is_nil()) return;
        rhs_uuid = r;
        if (tbl->is_virtual && !rhs_table.empty()) {
            rhs_type_id = schema.local_table_id(rhs_table);
        }
    }

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_set_link sl;
    sl.link_table_id = ltid;
    sl.lhs = lhs;
    sl.rhs = rhs_uuid;
    sl.rhs_type_id = rhs_type_id;
    sl.hlc = stamp.raw;
    sl.actor_hash = stamp.actor_hash;

    row_hlc_meta meta = load_row_hlc_meta(*db_, link_table, lhs);
    meta.created = stamp;
    save_row_hlc_meta(*db_, link_table, lhs, meta);

    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(sl)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_link_list_insert(
    const std::string& link_table,
    const std::string& link_gid,
    const std::string& lhs_gid,
    const std::string& rhs_gid,
    const std::string& rhs_table,
    const std::string& ord,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || lhs_gid.empty() || rhs_gid.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t ltid = schema.local_table_id(link_table);
    const auto* tbl = schema.table_by_local_id(ltid);
    if (!tbl) return;

    // Swift's VirtualLink mutates to-one virtual links via link_list (clear + pushBack);
    // dispatch to SetLink automatically when the schema classifies this table as link_to_one.
    if (tbl->kind == wire_v2::table_kind::link_to_one) {
        capture_sync_v2_set_link(link_table, lhs_gid, rhs_gid, rhs_table, scope_key);
        return;
    }
    if (tbl->kind != wire_v2::table_kind::link_list) return;

    const uuid_t link_id = uuid_t::from_string(link_gid);
    const uuid_t lhs = uuid_t::from_string(lhs_gid);
    const uuid_t rhs = uuid_t::from_string(rhs_gid);
    if (link_id.is_nil() || lhs.is_nil() || rhs.is_nil()) return;

    uint64_t rhs_type_id = 0;
    if (tbl->is_virtual && !rhs_table.empty()) {
        rhs_type_id = schema.local_table_id(rhs_table);
    }

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_link_list_insert ins;
    ins.link_table_id = ltid;
    ins.link_id = link_id;
    ins.lhs = lhs;
    ins.rhs = rhs;
    ins.rhs_type_id = rhs_type_id;
    ins.ord = ord;
    ins.hlc = stamp.raw;
    ins.actor_hash = stamp.actor_hash;

    row_hlc_meta meta = load_row_hlc_meta(*db_, link_table, link_id);
    meta.created = stamp;
    meta.deleted = hlc_stamp{};
    meta.col_hlcs["ord"] = stamp;
    save_row_hlc_meta(*db_, link_table, link_id, meta);

    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(ins)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_link_list_move(
    const std::string& link_table,
    const std::string& link_gid,
    const std::string& lhs_gid,
    const std::string& new_ord,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || link_gid.empty() || lhs_gid.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t ltid = schema.local_table_id(link_table);
    const auto* tbl = schema.table_by_local_id(ltid);
    if (!tbl || tbl->kind != wire_v2::table_kind::link_list) return;

    const uuid_t link_id = uuid_t::from_string(link_gid);
    const uuid_t lhs = uuid_t::from_string(lhs_gid);
    if (link_id.is_nil() || lhs.is_nil()) return;

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_link_list_move mv;
    mv.link_table_id = ltid;
    mv.link_id = link_id;
    mv.lhs = lhs;
    mv.new_ord = new_ord;
    mv.hlc = stamp.raw;
    mv.actor_hash = stamp.actor_hash;

    row_hlc_meta meta = load_row_hlc_meta(*db_, link_table, link_id);
    meta.col_hlcs["ord"] = stamp;
    save_row_hlc_meta(*db_, link_table, link_id, meta);

    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(mv)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_link_list_erase(
    const std::string& link_table,
    const std::string& link_gid,
    const std::string& lhs_gid,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || lhs_gid.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t ltid = schema.local_table_id(link_table);
    const auto* tbl = schema.table_by_local_id(ltid);
    if (!tbl) return;

    // Swift's VirtualLink clears to-one virtual links via link_list::clear/erase.
    if (tbl->kind == wire_v2::table_kind::link_to_one) {
        capture_sync_v2_set_link(link_table, lhs_gid, std::nullopt, "", scope_key);
        return;
    }
    if (tbl->kind != wire_v2::table_kind::link_list || link_gid.empty()) return;

    const uuid_t link_id = uuid_t::from_string(link_gid);
    const uuid_t lhs = uuid_t::from_string(lhs_gid);
    if (link_id.is_nil() || lhs.is_nil()) return;

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_link_list_erase er;
    er.link_table_id = ltid;
    er.link_id = link_id;
    er.lhs = lhs;
    er.deleted_hlc = stamp.raw;
    er.actor_hash = stamp.actor_hash;

    row_hlc_meta meta = load_row_hlc_meta(*db_, link_table, link_id);
    meta.deleted = stamp;
    meta.col_hlcs.clear();
    save_row_hlc_meta(*db_, link_table, link_id, meta);

    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(er)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_union_upsert(
    const std::string& union_table,
    const std::string& union_gid,
    const std::string& case_tag,
    const std::vector<std::pair<std::string, column_value_t>>& fields,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || union_gid.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t utid = schema.local_table_id(union_table);
    const auto* tbl = schema.table_by_local_id(utid);
    if (!tbl || tbl->kind != wire_v2::table_kind::union_table) return;

    const uuid_t gid = uuid_t::from_string(union_gid);
    if (gid.is_nil()) return;

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_union_upsert uu;
    uu.union_table_id = utid;
    uu.global_id = gid;
    uu.case_tag = case_tag;
    uu.hlc = stamp.raw;
    uu.actor_hash = stamp.actor_hash;

    row_hlc_meta meta;
    meta.created = stamp;
    for (const auto& [col_name, col_val] : fields) {
        if (col_name == "id" || col_name == "globalId" || col_name == "case" || col_name == "scopeKey") {
            continue;
        }
        const uint64_t cid = schema.local_col_id(union_table, col_name);
        if (cid == 0) continue;
        const auto* cschema = find_column_schema(*tbl, col_name);
        uu.fields.push_back(wire_v2::col_mutation{
            cid,
            column_value_to_wire_value(col_val, cschema),
            stamp.raw,
            stamp.actor_hash,
        });
        meta.col_hlcs[col_name] = stamp;
    }

    save_row_hlc_meta(*db_, union_table, gid, meta);
    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(uu)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::capture_sync_v2_geo_list_replace(
    const std::string& geo_table,
    const std::string& owner_gid,
    const std::string& scope_key) {
    if (!is_sync_v2_capture_enabled() || owner_gid.empty()) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t gtid = schema.local_table_id(geo_table);
    const auto* tbl = schema.table_by_local_id(gtid);
    if (!tbl || tbl->kind != wire_v2::table_kind::geo_list) return;

    const uuid_t owner = uuid_t::from_string(owner_gid);
    if (owner.is_nil()) return;

    std::vector<geo_bounds> boxes;
    if (db_->table_exists(geo_table)) {
        auto rows = db_->query(
            "SELECT minLat, maxLat, minLon, maxLon FROM " + quote_ident(geo_table) +
            " WHERE parent_id = ? ORDER BY id ASC",
            {owner_gid});
        boxes.reserve(rows.size());
        for (const auto& r : rows) {
            double min_lat = 0.0, max_lat = 0.0, min_lon = 0.0, max_lon = 0.0;
            if (auto it = r.find("minLat"); it != r.end()) extract_double_value(it->second, min_lat);
            if (auto it = r.find("maxLat"); it != r.end()) extract_double_value(it->second, max_lat);
            if (auto it = r.find("minLon"); it != r.end()) extract_double_value(it->second, min_lon);
            if (auto it = r.find("maxLon"); it != r.end()) extract_double_value(it->second, max_lon);
            boxes.emplace_back(min_lat, max_lat, min_lon, max_lon);
        }
    }

    const std::string effective_scope = normalize_scope_key(scope_key);
    const hlc_stamp stamp = bridge->clock->tick_local();
    wire_v2::instr_geo_list_replace gl;
    gl.geo_table_id = gtid;
    gl.owner_global_id = owner;
    gl.boxes = std::move(boxes);
    gl.hlc = stamp.raw;
    gl.actor_hash = stamp.actor_hash;

    row_hlc_meta meta = load_row_hlc_meta(*db_, geo_table, owner);
    meta.created = stamp;
    save_row_hlc_meta(*db_, geo_table, owner, meta);

    outbox_v2::enqueue(*db_, effective_scope, stamp.raw, {wire_v2::instruction{std::move(gl)}});
    mark_sync_v2_outbox_dirty();
}

void lattice_db::migrate_owned_side_tables_scope(const std::string& table,
                                                 const std::string& global_id,
                                                 const std::string& new_scope) {
    if (table.empty() || global_id.empty() || new_scope.empty()) return;
    if (!db_->table_exists("_lattice_meta")) return;
    const auto meta_rows = db_->query(
        "SELECT key, value FROM _lattice_meta WHERE key LIKE 'internal_table:%'");
    for (const auto& row : meta_rows) {
        const auto* key = std::get_if<std::string>(&row.at("key"));
        const auto* val = std::get_if<std::string>(&row.at("value"));
        if (!key || !val) continue;
        const std::string side_table = key->substr(std::string("internal_table:").size());
        if (side_table.empty() || !db_->table_exists(side_table)) continue;

        // value = "<Parent>:<prop>;<Parent>:<prop>;..."
        std::vector<std::string> owner_props;
        size_t pos = 0;
        while (pos < val->size()) {
            const auto semi = val->find(';', pos);
            const auto seg = (semi == std::string::npos) ? val->substr(pos) : val->substr(pos, semi - pos);
            const auto colon = seg.find(':');
            const std::string parent = (colon == std::string::npos) ? seg : seg.substr(0, colon);
            if (parent == table) {
                owner_props.push_back(colon == std::string::npos ? std::string{} : seg.substr(colon + 1));
            }
            pos = (semi == std::string::npos) ? val->size() : semi + 1;
        }
        if (owner_props.empty()) continue;

        const auto cols = db_->get_table_info(side_table);
        if (!cols.count("scopeKey")) continue;
        const std::string q = quote_ident(side_table);
        if (cols.count("lhs")) {
            db_->execute("UPDATE " + q + " SET scopeKey = ? WHERE lhs = ? COLLATE NOCASE", {new_scope, global_id});
        } else if (cols.count("parent_id")) {
            db_->execute("UPDATE " + q + " SET scopeKey = ? WHERE parent_id = ?", {new_scope, global_id});
        } else if (cols.count("globalId")) {
            const auto parent_cols = db_->get_table_info(table);
            for (const auto& prop : owner_props) {
                if (prop.empty() || !parent_cols.count(prop)) continue;
                db_->execute(
                    "UPDATE " + q + " SET scopeKey = ? WHERE globalId IN (SELECT " + quote_ident(prop) +
                    " FROM " + quote_ident(table) + " WHERE globalId = ?)",
                    {new_scope, global_id});
            }
        }
    }
}

void lattice_db::capture_sync_v2_link_cascade_for_deleted_rhs(
    const std::string& link_table,
    const std::vector<std::string>& deleted_rhs_gids,
    bool is_virtual,
    const std::string& deleted_table) {
    if (!is_sync_v2_capture_enabled() || deleted_rhs_gids.empty() || !db_->table_exists(link_table)) return;

    std::shared_ptr<sync_v2_capture_bridge> bridge;
    {
        std::lock_guard<std::mutex> lock(sync_v2_bridge_mutex_);
        bridge = sync_v2_bridge_;
    }
    if (!bridge || !bridge->local_schema || !bridge->clock) return;

    const auto& schema = *bridge->local_schema;
    const uint64_t ltid = schema.local_table_id(link_table);
    const auto* tbl = schema.table_by_local_id(ltid);
    if (!tbl || (tbl->kind != wire_v2::table_kind::link_to_one &&
                 tbl->kind != wire_v2::table_kind::link_list)) {
        return;
    }

    const auto cols = db_->get_table_info(link_table);
    const bool has_scope = cols.count("scopeKey") > 0;
    const std::string sel_cols = has_scope ? "globalId, lhs, scopeKey" : "globalId, lhs";

    constexpr size_t kChunk = 400;
    for (size_t offset = 0; offset < deleted_rhs_gids.size(); offset += kChunk) {
        const size_t count = std::min(kChunk, deleted_rhs_gids.size() - offset);
        std::string placeholders;
        std::vector<column_value_t> params;
        params.reserve(count + (is_virtual ? 1 : 0));
        if (is_virtual) {
            params.push_back(deleted_table);
        }
        for (size_t i = 0; i < count; ++i) {
            if (i > 0) placeholders += ',';
            placeholders += '?';
            params.push_back(deleted_rhs_gids[offset + i]);
        }
        const std::string sql = is_virtual
            ? ("SELECT " + sel_cols + " FROM " + quote_ident(link_table) +
               " WHERE rhs_type = ? AND rhs IN (" + placeholders + ")")
            : ("SELECT " + sel_cols + " FROM " + quote_ident(link_table) +
               " WHERE rhs IN (" + placeholders + ")");
        auto rows = db_->query(sql, params);
        for (const auto& r : rows) {
            std::string lgid;
            std::string lhs;
            std::string sk = kDefaultScopeKey;
            if (auto it = r.find("globalId"); it != r.end() && std::holds_alternative<std::string>(it->second)) {
                lgid = std::get<std::string>(it->second);
            }
            if (auto it = r.find("lhs"); it != r.end() && std::holds_alternative<std::string>(it->second)) {
                lhs = std::get<std::string>(it->second);
            }
            if (has_scope) {
                if (auto it = r.find("scopeKey"); it != r.end() && std::holds_alternative<std::string>(it->second)) {
                    sk = normalize_scope_key(std::get<std::string>(it->second));
                }
            }
            if (lhs.empty()) continue;
            if (tbl->kind == wire_v2::table_kind::link_to_one) {
                capture_sync_v2_set_link(link_table, lhs, std::nullopt, "", sk);
            } else {
                capture_sync_v2_link_list_erase(link_table, lgid, lhs, sk);
            }
        }
    }
}

}  // namespace lattice
