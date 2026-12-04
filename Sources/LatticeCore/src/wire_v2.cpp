#include "lattice/wire_v2.hpp"

#include <cstring>
#include <limits>
#include <sstream>
#include <iomanip>

namespace lattice::wire_v2 {

namespace {

// Cap element counts before vector::reserve() to prevent OOM DoS from crafted varints.
// No valid 4 MiB frame can hold more than kMaxUncompressedFrameBytes items.
constexpr size_t kMaxCollectionCount = kMaxUncompressedFrameBytes;

class byte_writer {
public:
    explicit byte_writer(std::vector<uint8_t>& out) : out_(out) {}

    void write_u8(uint8_t v) {
        out_.push_back(v);
    }

    void write_u32_le(uint32_t v) {
        out_.push_back(static_cast<uint8_t>(v & 0xFFu));
        out_.push_back(static_cast<uint8_t>((v >> 8) & 0xFFu));
        out_.push_back(static_cast<uint8_t>((v >> 16) & 0xFFu));
        out_.push_back(static_cast<uint8_t>((v >> 24) & 0xFFu));
    }

    void write_u64_le(uint64_t v) {
        for (int i = 0; i < 8; ++i) {
            out_.push_back(static_cast<uint8_t>((v >> (i * 8)) & 0xFFu));
        }
    }

    void write_i64_le(int64_t v) {
        uint64_t u = 0;
        std::memcpy(&u, &v, sizeof(u));
        write_u64_le(u);
    }

    void write_f32_le(float v) {
        static_assert(sizeof(float) == 4, "IEEE-754 float32 required");
        uint32_t u = 0;
        std::memcpy(&u, &v, sizeof(u));
        write_u32_le(u);
    }

    void write_f64_le(double v) {
        static_assert(sizeof(double) == 8, "IEEE-754 float64 required");
        uint64_t u = 0;
        std::memcpy(&u, &v, sizeof(u));
        write_u64_le(u);
    }

    void write_uvarint(uint64_t v) {
        while (v >= 0x80u) {
            out_.push_back(static_cast<uint8_t>((v & 0x7Fu) | 0x80u));
            v >>= 7;
        }
        out_.push_back(static_cast<uint8_t>(v));
    }

    void write_bytes_raw(const uint8_t* ptr, size_t len) {
        if (len > 0) {
            out_.insert(out_.end(), ptr, ptr + len);
        }
    }

    void write_bytes(const std::vector<uint8_t>& b) {
        write_uvarint(static_cast<uint64_t>(b.size()));
        write_bytes_raw(b.data(), b.size());
    }

    void write_string(std::string_view s) {
        write_uvarint(static_cast<uint64_t>(s.size()));
        write_bytes_raw(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    }

    void write_uuid(const uuid_t& id) {
        write_bytes_raw(id.bytes.data(), id.bytes.size());
    }

    void write_opt_uuid(const std::optional<uuid_t>& id) {
        if (!id.has_value()) {
            write_u8(0);
        } else {
            write_u8(1);
            write_uuid(*id);
        }
    }

    void write_geo_bounds(const geo_bounds& g) {
        write_f64_le(g.min_lat);
        write_f64_le(g.max_lat);
        write_f64_le(g.min_lon);
        write_f64_le(g.max_lon);
    }

private:
    std::vector<uint8_t>& out_;
};

class byte_reader {
public:
    byte_reader(const uint8_t* data, size_t size) : data_(data), size_(size) {}

    size_t remaining() const noexcept { return size_ - pos_; }
    size_t position() const noexcept { return pos_; }
    const uint8_t* current_ptr() const noexcept { return data_ + pos_; }

    void require(size_t n) const {
        if (n > remaining()) {
            throw wire_error("unexpected end of wire_v2 frame");
        }
    }

    uint8_t read_u8() {
        require(1);
        return data_[pos_++];
    }

    uint32_t read_u32_le() {
        require(4);
        const uint32_t v =
            static_cast<uint32_t>(data_[pos_]) |
            (static_cast<uint32_t>(data_[pos_ + 1]) << 8) |
            (static_cast<uint32_t>(data_[pos_ + 2]) << 16) |
            (static_cast<uint32_t>(data_[pos_ + 3]) << 24);
        pos_ += 4;
        return v;
    }

    uint64_t read_u64_le() {
        require(8);
        uint64_t v = 0;
        for (int i = 0; i < 8; ++i) {
            v |= static_cast<uint64_t>(data_[pos_ + i]) << (i * 8);
        }
        pos_ += 8;
        return v;
    }

    int64_t read_i64_le() {
        const uint64_t u = read_u64_le();
        int64_t v = 0;
        std::memcpy(&v, &u, sizeof(v));
        return v;
    }

    float read_f32_le() {
        const uint32_t u = read_u32_le();
        float v = 0.0f;
        std::memcpy(&v, &u, sizeof(v));
        return v;
    }

    double read_f64_le() {
        const uint64_t u = read_u64_le();
        double v = 0.0;
        std::memcpy(&v, &u, sizeof(v));
        return v;
    }

    uint64_t read_uvarint() {
        uint64_t result = 0;
        unsigned shift = 0;
        for (int byte_idx = 0; byte_idx < 10; ++byte_idx) {
            const uint8_t b = read_u8();
            if (byte_idx == 9 && b > 1) {
                throw wire_error("uvarint overflow (exceeds 64 bits)");
            }
            if (byte_idx > 0 && b == 0) {
                throw wire_error("non-canonical uvarint (trailing zero byte)");
            }
            result |= static_cast<uint64_t>(b & 0x7Fu) << shift;
            if ((b & 0x80u) == 0) {
                return result;
            }
            shift += 7;
        }
        throw wire_error("unterminated uvarint");
    }

    size_t read_count(size_t min_bytes_per_item = 1) {
        const uint64_t c = read_uvarint();
        if (c > kMaxCollectionCount) {
            throw wire_error("collection count exceeds frame bound");
        }
        const size_t n = static_cast<size_t>(c);
        if (min_bytes_per_item > 0 && n > remaining() / min_bytes_per_item) {
            throw wire_error("collection count exceeds remaining frame bytes");
        }
        return n;
    }

    std::vector<uint8_t> read_bytes() {
        const size_t len = read_count(1);
        require(len);
        std::vector<uint8_t> out(data_ + pos_, data_ + pos_ + len);
        pos_ += len;
        return out;
    }

    std::string read_string() {
        const size_t len = read_count(1);
        require(len);
        std::string out(reinterpret_cast<const char*>(data_ + pos_), len);
        pos_ += len;
        return out;
    }

    uuid_t read_uuid() {
        require(16);
        uuid_t id;
        std::memcpy(id.bytes.data(), data_ + pos_, 16);
        pos_ += 16;
        return id;
    }

    std::optional<uuid_t> read_opt_uuid() {
        const uint8_t present = read_u8();
        if (present == 0) return std::nullopt;
        if (present == 1) return read_uuid();
        throw wire_error("invalid optional uuid presence byte");
    }

    geo_bounds read_geo_bounds() {
        geo_bounds g;
        g.min_lat = read_f64_le();
        g.max_lat = read_f64_le();
        g.min_lon = read_f64_le();
        g.max_lon = read_f64_le();
        return g;
    }

private:
    const uint8_t* data_;
    size_t size_;
    size_t pos_ = 0;
};

void write_wire_value(byte_writer& w, const wire_value& val) {
    w.write_u8(static_cast<uint8_t>(val.tag()));
    switch (val.tag()) {
        case value_tag::null_val:
            break;
        case value_tag::int64_val:
            w.write_i64_le(std::get<int64_t>(val.storage));
            break;
        case value_tag::double_val:
            w.write_f64_le(std::get<double>(val.storage));
            break;
        case value_tag::string_val:
            w.write_string(std::get<std::string>(val.storage));
            break;
        case value_tag::bytes_val:
            w.write_bytes(std::get<std::vector<uint8_t>>(val.storage));
            break;
        case value_tag::uuid16_val:
            w.write_uuid(std::get<uuid_t>(val.storage));
            break;
        case value_tag::float32_vec_val: {
            const auto& vec = std::get<float32_vec>(val.storage).values;
            w.write_uvarint(static_cast<uint64_t>(vec.size()));
            for (float f : vec) {
                w.write_f32_le(f);
            }
            break;
        }
        case value_tag::timestamp_f64_val:
            w.write_f64_le(std::get<timestamp_f64>(val.storage).unix_seconds);
            break;
        case value_tag::geo_bounds_val:
            w.write_geo_bounds(std::get<geo_bounds>(val.storage));
            break;
    }
}

wire_value read_wire_value(byte_reader& r) {
    const uint8_t raw_tag = r.read_u8();
    switch (static_cast<value_tag>(raw_tag)) {
        case value_tag::null_val:
            return wire_value{nullptr};
        case value_tag::int64_val:
            return wire_value{r.read_i64_le()};
        case value_tag::double_val:
            return wire_value{r.read_f64_le()};
        case value_tag::string_val:
            return wire_value{r.read_string()};
        case value_tag::bytes_val:
            return wire_value{r.read_bytes()};
        case value_tag::uuid16_val:
            return wire_value{r.read_uuid()};
        case value_tag::float32_vec_val: {
            const size_t dim = r.read_count(4);
            float32_vec vec;
            vec.values.resize(dim);
            for (size_t i = 0; i < dim; ++i) {
                vec.values[i] = r.read_f32_le();
            }
            return wire_value{std::move(vec)};
        }
        case value_tag::timestamp_f64_val:
            return wire_value{timestamp_f64{r.read_f64_le()}};
        case value_tag::geo_bounds_val:
            return wire_value{r.read_geo_bounds()};
    }
    throw wire_error("unknown wire_v2 value tag: " + std::to_string(raw_tag));
}

void write_col_mutation(byte_writer& w, const col_mutation& m) {
    w.write_uvarint(m.col_id);
    write_wire_value(w, m.value);
    w.write_u64_le(m.col_hlc);
    w.write_u32_le(m.actor_hash);
}

col_mutation read_col_mutation(byte_reader& r) {
    col_mutation m;
    m.col_id = r.read_uvarint();
    m.value = read_wire_value(r);
    m.col_hlc = r.read_u64_le();
    m.actor_hash = r.read_u32_le();
    return m;
}

bool is_allowed_scope_enter_sub_opcode(instr_opcode op) noexcept {
    switch (op) {
        case instr_opcode::set_link:
        case instr_opcode::link_list_insert:
        case instr_opcode::union_upsert:
        case instr_opcode::geo_list_replace:
            return true;
        default:
            return false;
    }
}

void write_instruction(byte_writer& w, const instruction& instr, int depth) {
    const instr_opcode op = instr.opcode();
    if (depth > 0 && !is_allowed_scope_enter_sub_opcode(op)) {
        throw wire_error("disallowed sub-instruction inside ScopeEnter");
    }
    w.write_u8(static_cast<uint8_t>(op));
    switch (op) {
        case instr_opcode::insert_object: {
            const auto& v = std::get<instr_insert_object>(instr.payload);
            w.write_uvarint(v.table_id);
            w.write_uuid(v.global_id);
            w.write_u64_le(v.insert_hlc);
            w.write_u32_le(v.actor_hash);
            w.write_uvarint(static_cast<uint64_t>(v.columns.size()));
            for (const auto& c : v.columns) write_col_mutation(w, c);
            break;
        }
        case instr_opcode::update_columns: {
            const auto& v = std::get<instr_update_columns>(instr.payload);
            w.write_uvarint(v.table_id);
            w.write_uuid(v.global_id);
            w.write_uvarint(static_cast<uint64_t>(v.columns.size()));
            for (const auto& c : v.columns) write_col_mutation(w, c);
            break;
        }
        case instr_opcode::erase_object: {
            const auto& v = std::get<instr_erase_object>(instr.payload);
            w.write_uvarint(v.table_id);
            w.write_uuid(v.global_id);
            w.write_u64_le(v.deleted_hlc);
            w.write_u32_le(v.actor_hash);
            break;
        }
        case instr_opcode::set_link: {
            const auto& v = std::get<instr_set_link>(instr.payload);
            w.write_uvarint(v.link_table_id);
            w.write_uuid(v.lhs);
            w.write_opt_uuid(v.rhs);
            w.write_uvarint(v.rhs_type_id);
            w.write_u64_le(v.hlc);
            w.write_u32_le(v.actor_hash);
            break;
        }
        case instr_opcode::link_list_insert: {
            const auto& v = std::get<instr_link_list_insert>(instr.payload);
            w.write_uvarint(v.link_table_id);
            w.write_uuid(v.link_id);
            w.write_uuid(v.lhs);
            w.write_uuid(v.rhs);
            w.write_uvarint(v.rhs_type_id);
            w.write_string(v.ord);
            w.write_u64_le(v.hlc);
            w.write_u32_le(v.actor_hash);
            break;
        }
        case instr_opcode::link_list_move: {
            const auto& v = std::get<instr_link_list_move>(instr.payload);
            w.write_uvarint(v.link_table_id);
            w.write_uuid(v.link_id);
            w.write_uuid(v.lhs);
            w.write_string(v.new_ord);
            w.write_u64_le(v.hlc);
            w.write_u32_le(v.actor_hash);
            break;
        }
        case instr_opcode::link_list_erase: {
            const auto& v = std::get<instr_link_list_erase>(instr.payload);
            w.write_uvarint(v.link_table_id);
            w.write_uuid(v.link_id);
            w.write_uuid(v.lhs);
            w.write_u64_le(v.deleted_hlc);
            w.write_u32_le(v.actor_hash);
            break;
        }
        case instr_opcode::union_upsert: {
            const auto& v = std::get<instr_union_upsert>(instr.payload);
            w.write_uvarint(v.union_table_id);
            w.write_uuid(v.global_id);
            w.write_string(v.case_tag);
            w.write_u64_le(v.hlc);
            w.write_u32_le(v.actor_hash);
            w.write_uvarint(static_cast<uint64_t>(v.fields.size()));
            for (const auto& f : v.fields) write_col_mutation(w, f);
            break;
        }
        case instr_opcode::geo_list_replace: {
            const auto& v = std::get<instr_geo_list_replace>(instr.payload);
            w.write_uvarint(v.geo_table_id);
            w.write_uuid(v.owner_global_id);
            w.write_u64_le(v.hlc);
            w.write_u32_le(v.actor_hash);
            w.write_uvarint(static_cast<uint64_t>(v.boxes.size()));
            for (const auto& box : v.boxes) w.write_geo_bounds(box);
            break;
        }
        case instr_opcode::scope_enter: {
            const auto& v = std::get<instr_scope_enter>(instr.payload);
            w.write_uvarint(v.table_id);
            w.write_uuid(v.global_id);
            w.write_string(v.from_scope_key);
            w.write_u64_le(v.enter_hlc);
            w.write_u32_le(v.actor_hash);
            w.write_uvarint(static_cast<uint64_t>(v.columns.size()));
            for (const auto& c : v.columns) write_col_mutation(w, c);
            w.write_uvarint(static_cast<uint64_t>(v.sub_instructions.size()));
            for (const auto& sub : v.sub_instructions) write_instruction(w, sub, depth + 1);
            break;
        }
        case instr_opcode::scope_exit: {
            const auto& v = std::get<instr_scope_exit>(instr.payload);
            w.write_uvarint(v.table_id);
            w.write_uuid(v.global_id);
            w.write_string(v.to_scope_key);
            w.write_u64_le(v.exit_hlc);
            w.write_u32_le(v.actor_hash);
            break;
        }
        case instr_opcode::assert_condition: {
            const auto& v = std::get<instr_assert_condition>(instr.payload);
            w.write_uvarint(v.table_id);
            w.write_uuid(v.global_id);
            w.write_uvarint(v.col_id);
            write_wire_value(w, v.expected_value);
            break;
        }
    }
}

instruction read_instruction(byte_reader& r, int depth) {
    const uint8_t raw_op = r.read_u8();
    const auto op = static_cast<instr_opcode>(raw_op);
    if (depth > 0 && !is_allowed_scope_enter_sub_opcode(op)) {
        throw wire_error("disallowed sub-instruction opcode inside ScopeEnter: " + std::to_string(raw_op));
    }
    switch (op) {
        case instr_opcode::insert_object: {
            instr_insert_object v;
            v.table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            v.insert_hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            const size_t n = r.read_count(14);
            v.columns.reserve(n);
            for (size_t i = 0; i < n; ++i) v.columns.push_back(read_col_mutation(r));
            return instruction{std::move(v)};
        }
        case instr_opcode::update_columns: {
            instr_update_columns v;
            v.table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            const size_t n = r.read_count(14);
            v.columns.reserve(n);
            for (size_t i = 0; i < n; ++i) v.columns.push_back(read_col_mutation(r));
            return instruction{std::move(v)};
        }
        case instr_opcode::erase_object: {
            instr_erase_object v;
            v.table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            v.deleted_hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            return instruction{std::move(v)};
        }
        case instr_opcode::set_link: {
            instr_set_link v;
            v.link_table_id = r.read_uvarint();
            v.lhs = r.read_uuid();
            v.rhs = r.read_opt_uuid();
            v.rhs_type_id = r.read_uvarint();
            v.hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            return instruction{std::move(v)};
        }
        case instr_opcode::link_list_insert: {
            instr_link_list_insert v;
            v.link_table_id = r.read_uvarint();
            v.link_id = r.read_uuid();
            v.lhs = r.read_uuid();
            v.rhs = r.read_uuid();
            v.rhs_type_id = r.read_uvarint();
            v.ord = r.read_string();
            v.hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            return instruction{std::move(v)};
        }
        case instr_opcode::link_list_move: {
            instr_link_list_move v;
            v.link_table_id = r.read_uvarint();
            v.link_id = r.read_uuid();
            v.lhs = r.read_uuid();
            v.new_ord = r.read_string();
            v.hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            return instruction{std::move(v)};
        }
        case instr_opcode::link_list_erase: {
            instr_link_list_erase v;
            v.link_table_id = r.read_uvarint();
            v.link_id = r.read_uuid();
            v.lhs = r.read_uuid();
            v.deleted_hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            return instruction{std::move(v)};
        }
        case instr_opcode::union_upsert: {
            instr_union_upsert v;
            v.union_table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            v.case_tag = r.read_string();
            v.hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            const size_t n = r.read_count(14);
            v.fields.reserve(n);
            for (size_t i = 0; i < n; ++i) v.fields.push_back(read_col_mutation(r));
            return instruction{std::move(v)};
        }
        case instr_opcode::geo_list_replace: {
            instr_geo_list_replace v;
            v.geo_table_id = r.read_uvarint();
            v.owner_global_id = r.read_uuid();
            v.hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            const size_t n = r.read_count(32);
            v.boxes.reserve(n);
            for (size_t i = 0; i < n; ++i) v.boxes.push_back(r.read_geo_bounds());
            return instruction{std::move(v)};
        }
        case instr_opcode::scope_enter: {
            instr_scope_enter v;
            v.table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            v.from_scope_key = r.read_string();
            v.enter_hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            const size_t nc = r.read_count(14);
            v.columns.reserve(nc);
            for (size_t i = 0; i < nc; ++i) v.columns.push_back(read_col_mutation(r));
            const size_t ns = r.read_count(1);
            v.sub_instructions.reserve(ns);
            for (size_t i = 0; i < ns; ++i) v.sub_instructions.push_back(read_instruction(r, depth + 1));
            return instruction{std::move(v)};
        }
        case instr_opcode::scope_exit: {
            instr_scope_exit v;
            v.table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            v.to_scope_key = r.read_string();
            v.exit_hlc = r.read_u64_le();
            v.actor_hash = r.read_u32_le();
            return instruction{std::move(v)};
        }
        case instr_opcode::assert_condition: {
            instr_assert_condition v;
            v.table_id = r.read_uvarint();
            v.global_id = r.read_uuid();
            v.col_id = r.read_uvarint();
            v.expected_value = read_wire_value(r);
            return instruction{std::move(v)};
        }
    }
    throw wire_error("unknown wire_v2 instruction opcode: " + std::to_string(raw_op));
}

void write_instruction_list(byte_writer& w, const std::vector<instruction>& instrs) {
    w.write_uvarint(static_cast<uint64_t>(instrs.size()));
    for (const auto& i : instrs) {
        write_instruction(w, i, 0);
    }
}

std::vector<instruction> read_instruction_list(byte_reader& r) {
    const size_t count = r.read_count(1);
    std::vector<instruction> out;
    out.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        out.push_back(read_instruction(r, 0));
    }
    return out;
}

auth_mode parse_auth_mode(uint8_t v) {
    if (v == 0) return auth_mode::bearer;
    if (v == 1) return auth_mode::transport_managed;
    throw wire_error("invalid auth_mode: " + std::to_string(v));
}

sub_status parse_sub_status(uint8_t v) {
    if (v <= 4) return static_cast<sub_status>(v);
    throw wire_error("invalid sub_status: " + std::to_string(v));
}

nack_code parse_nack_code(uint8_t v) {
    if (v >= 1 && v <= 5) return static_cast<nack_code>(v);
    throw wire_error("invalid nack_code: " + std::to_string(v));
}

scope_revoked_reason parse_scope_revoked_reason(uint8_t v) {
    if (v <= 2) return static_cast<scope_revoked_reason>(v);
    throw wire_error("invalid scope_revoked_reason: " + std::to_string(v));
}

table_kind parse_table_kind(uint8_t v) {
    if (v <= 4) return static_cast<table_kind>(v);
    throw wire_error("invalid table_kind: " + std::to_string(v));
}

void write_frame_payload(byte_writer& w, const frame& f) {
    switch (f.opcode()) {
        case frame_opcode::hello: {
            const auto& m = std::get<msg_hello>(f.message);
            w.write_u8(static_cast<uint8_t>(m.mode));
            w.write_string(m.auth_token);
            w.write_string(m.client_id);
            w.write_u32_le(m.actor_hash);
            w.write_bytes(m.schema_digest);
            w.write_u64_le(m.client_hlc);
            w.write_uvarint(m.capability_flags);
            w.write_string(m.client_version);
            break;
        }
        case frame_opcode::auth_refresh: {
            const auto& m = std::get<msg_auth_refresh>(f.message);
            w.write_u8(static_cast<uint8_t>(m.mode));
            w.write_string(m.auth_token);
            break;
        }
        case frame_opcode::subscribe: {
            const auto& m = std::get<msg_subscribe>(f.message);
            w.write_uvarint(static_cast<uint64_t>(m.scopes.size()));
            for (const auto& s : m.scopes) {
                w.write_string(s.scope_key);
                w.write_u64_le(s.client_seq);
            }
            break;
        }
        case frame_opcode::unsubscribe: {
            const auto& m = std::get<msg_unsubscribe>(f.message);
            w.write_uvarint(static_cast<uint64_t>(m.scope_keys.size()));
            for (const auto& s : m.scope_keys) {
                w.write_string(s);
            }
            break;
        }
        case frame_opcode::upload_tx: {
            const auto& m = std::get<msg_upload_tx>(f.message);
            w.write_u64_le(m.tx_id);
            w.write_string(m.scope_key);
            w.write_u64_le(m.tx_hlc);
            w.write_u32_le(m.origin_actor);
            write_instruction_list(w, m.instructions);
            break;
        }
        case frame_opcode::ping: {
            const auto& m = std::get<msg_ping>(f.message);
            w.write_u64_le(m.client_time_ms);
            break;
        }
        case frame_opcode::ephemeral_delta: {
            const auto& m = std::get<msg_ephemeral_delta>(f.message);
            w.write_string(m.scope_key);
            w.write_uuid(m.stream_id);
            w.write_u64_le(m.seq);
            w.write_bytes(m.payload);
            break;
        }
        case frame_opcode::hello_ack: {
            const auto& m = std::get<msg_hello_ack>(f.message);
            w.write_u64_le(m.server_hlc);
            w.write_u32_le(m.server_actor_hash);
            w.write_uvarint(m.negotiated_flags);
            w.write_uvarint(m.max_frame_bytes);
            w.write_uvarint(static_cast<uint64_t>(m.tables.size()));
            for (const auto& t : m.tables) {
                w.write_uvarint(t.table_id);
                w.write_string(t.table_name);
                w.write_u8(static_cast<uint8_t>(t.kind));
                w.write_uvarint(static_cast<uint64_t>(t.columns.size()));
                for (const auto& c : t.columns) {
                    w.write_uvarint(c.col_id);
                    w.write_string(c.col_name);
                }
            }
            break;
        }
        case frame_opcode::sub_ack: {
            const auto& m = std::get<msg_sub_ack>(f.message);
            w.write_uvarint(static_cast<uint64_t>(m.scopes.size()));
            for (const auto& s : m.scopes) {
                w.write_string(s.scope_key);
                w.write_u8(static_cast<uint8_t>(s.status));
                w.write_u64_le(s.watermark_seq);
                w.write_string(s.error_message);
            }
            break;
        }
        case frame_opcode::bootstrap_begin: {
            const auto& m = std::get<msg_bootstrap_begin>(f.message);
            w.write_string(m.scope_key);
            w.write_u64_le(m.watermark_seq);
            w.write_u64_le(m.snapshot_hlc);
            w.write_uvarint(m.estimated_rows);
            break;
        }
        case frame_opcode::bootstrap_chunk: {
            const auto& m = std::get<msg_bootstrap_chunk>(f.message);
            w.write_string(m.scope_key);
            w.write_uvarint(m.chunk_index);
            write_instruction_list(w, m.instructions);
            break;
        }
        case frame_opcode::bootstrap_end: {
            const auto& m = std::get<msg_bootstrap_end>(f.message);
            w.write_string(m.scope_key);
            w.write_u64_le(m.watermark_seq);
            break;
        }
        case frame_opcode::stream_tx: {
            const auto& m = std::get<msg_stream_tx>(f.message);
            w.write_string(m.scope_key);
            w.write_u64_le(m.scope_seq);
            w.write_u64_le(m.tx_hlc);
            w.write_u32_le(m.origin_actor);
            write_instruction_list(w, m.instructions);
            break;
        }
        case frame_opcode::ack: {
            const auto& m = std::get<msg_ack>(f.message);
            w.write_u64_le(m.acked_tx_id);
            w.write_string(m.scope_key);
            w.write_u64_le(m.scope_seq);
            w.write_u64_le(m.server_hlc);
            break;
        }
        case frame_opcode::nack: {
            const auto& m = std::get<msg_nack>(f.message);
            w.write_u64_le(m.tx_id);
            w.write_string(m.scope_key);
            w.write_u8(static_cast<uint8_t>(m.code));
            w.write_string(m.message);
            w.write_u32_le(m.retry_after_ms);
            break;
        }
        case frame_opcode::scope_revoked: {
            const auto& m = std::get<msg_scope_revoked>(f.message);
            w.write_string(m.scope_key);
            w.write_u8(static_cast<uint8_t>(m.reason));
            w.write_string(m.message);
            break;
        }
        case frame_opcode::pong: {
            const auto& m = std::get<msg_pong>(f.message);
            w.write_u64_le(m.client_time_ms);
            w.write_u64_le(m.server_time_ms);
            w.write_u64_le(m.server_hlc);
            break;
        }
    }
}

frame::message_t read_frame_payload(byte_reader& r, frame_opcode op) {
    switch (op) {
        case frame_opcode::hello: {
            msg_hello m;
            m.mode = parse_auth_mode(r.read_u8());
            m.auth_token = r.read_string();
            m.client_id = r.read_string();
            m.actor_hash = r.read_u32_le();
            m.schema_digest = r.read_bytes();
            m.client_hlc = r.read_u64_le();
            m.capability_flags = r.read_uvarint();
            m.client_version = r.read_string();
            return m;
        }
        case frame_opcode::auth_refresh: {
            msg_auth_refresh m;
            m.mode = parse_auth_mode(r.read_u8());
            m.auth_token = r.read_string();
            return m;
        }
        case frame_opcode::subscribe: {
            msg_subscribe m;
            const size_t n = r.read_count(9);
            m.scopes.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                subscribe_entry e;
                e.scope_key = r.read_string();
                e.client_seq = r.read_u64_le();
                m.scopes.push_back(std::move(e));
            }
            return m;
        }
        case frame_opcode::unsubscribe: {
            msg_unsubscribe m;
            const size_t n = r.read_count(1);
            m.scope_keys.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                m.scope_keys.push_back(r.read_string());
            }
            return m;
        }
        case frame_opcode::upload_tx: {
            msg_upload_tx m;
            m.tx_id = r.read_u64_le();
            m.scope_key = r.read_string();
            m.tx_hlc = r.read_u64_le();
            m.origin_actor = r.read_u32_le();
            m.instructions = read_instruction_list(r);
            return m;
        }
        case frame_opcode::ping: {
            msg_ping m;
            m.client_time_ms = r.read_u64_le();
            return m;
        }
        case frame_opcode::ephemeral_delta: {
            msg_ephemeral_delta m;
            m.scope_key = r.read_string();
            m.stream_id = r.read_uuid();
            m.seq = r.read_u64_le();
            m.payload = r.read_bytes();
            return m;
        }
        case frame_opcode::hello_ack: {
            msg_hello_ack m;
            m.server_hlc = r.read_u64_le();
            m.server_actor_hash = r.read_u32_le();
            m.negotiated_flags = r.read_uvarint();
            m.max_frame_bytes = r.read_uvarint();
            const size_t nt = r.read_count(4);
            m.tables.reserve(nt);
            for (size_t i = 0; i < nt; ++i) {
                intern_table_entry t;
                t.table_id = r.read_uvarint();
                t.table_name = r.read_string();
                t.kind = parse_table_kind(r.read_u8());
                const size_t nc = r.read_count(2);
                t.columns.reserve(nc);
                for (size_t j = 0; j < nc; ++j) {
                    intern_col_entry c;
                    c.col_id = r.read_uvarint();
                    c.col_name = r.read_string();
                    t.columns.push_back(std::move(c));
                }
                m.tables.push_back(std::move(t));
            }
            return m;
        }
        case frame_opcode::sub_ack: {
            msg_sub_ack m;
            const size_t n = r.read_count(11);
            m.scopes.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                sub_ack_entry e;
                e.scope_key = r.read_string();
                e.status = parse_sub_status(r.read_u8());
                e.watermark_seq = r.read_u64_le();
                e.error_message = r.read_string();
                m.scopes.push_back(std::move(e));
            }
            return m;
        }
        case frame_opcode::bootstrap_begin: {
            msg_bootstrap_begin m;
            m.scope_key = r.read_string();
            m.watermark_seq = r.read_u64_le();
            m.snapshot_hlc = r.read_u64_le();
            m.estimated_rows = r.read_uvarint();
            return m;
        }
        case frame_opcode::bootstrap_chunk: {
            msg_bootstrap_chunk m;
            m.scope_key = r.read_string();
            m.chunk_index = r.read_uvarint();
            m.instructions = read_instruction_list(r);
            return m;
        }
        case frame_opcode::bootstrap_end: {
            msg_bootstrap_end m;
            m.scope_key = r.read_string();
            m.watermark_seq = r.read_u64_le();
            return m;
        }
        case frame_opcode::stream_tx: {
            msg_stream_tx m;
            m.scope_key = r.read_string();
            m.scope_seq = r.read_u64_le();
            m.tx_hlc = r.read_u64_le();
            m.origin_actor = r.read_u32_le();
            m.instructions = read_instruction_list(r);
            return m;
        }
        case frame_opcode::ack: {
            msg_ack m;
            m.acked_tx_id = r.read_u64_le();
            m.scope_key = r.read_string();
            m.scope_seq = r.read_u64_le();
            m.server_hlc = r.read_u64_le();
            return m;
        }
        case frame_opcode::nack: {
            msg_nack m;
            m.tx_id = r.read_u64_le();
            m.scope_key = r.read_string();
            m.code = parse_nack_code(r.read_u8());
            m.message = r.read_string();
            m.retry_after_ms = r.read_u32_le();
            return m;
        }
        case frame_opcode::scope_revoked: {
            msg_scope_revoked m;
            m.scope_key = r.read_string();
            m.reason = parse_scope_revoked_reason(r.read_u8());
            m.message = r.read_string();
            return m;
        }
        case frame_opcode::pong: {
            msg_pong m;
            m.client_time_ms = r.read_u64_le();
            m.server_time_ms = r.read_u64_le();
            m.server_hlc = r.read_u64_le();
            return m;
        }
    }
    throw wire_error("unknown wire_v2 frame opcode: " + std::to_string(static_cast<uint8_t>(op)));
}

}  // namespace

// ============================================================================
// wire_value conversions
// ============================================================================

column_value_t wire_value::to_column_value() const {
    switch (tag()) {
        case value_tag::null_val:
            return nullptr;
        case value_tag::int64_val:
            return std::get<int64_t>(storage);
        case value_tag::double_val:
            return std::get<double>(storage);
        case value_tag::string_val:
            return std::get<std::string>(storage);
        case value_tag::bytes_val:
            return std::get<std::vector<uint8_t>>(storage);
        case value_tag::uuid16_val:
            return std::get<uuid_t>(storage).to_string();
        case value_tag::float32_vec_val: {
            const auto& fv = std::get<float32_vec>(storage).values;
            std::vector<uint8_t> blob;
            blob.reserve(fv.size() * 4);
            byte_writer w(blob);
            for (float f : fv) w.write_f32_le(f);
            return blob;
        }
        case value_tag::timestamp_f64_val:
            return std::get<timestamp_f64>(storage).unix_seconds;
        case value_tag::geo_bounds_val: {
            const auto& g = std::get<geo_bounds>(storage);
            std::vector<uint8_t> blob;
            blob.reserve(32);
            byte_writer w(blob);
            w.write_geo_bounds(g);
            return blob;
        }
    }
    return nullptr;
}

wire_value wire_value::from_column_value(const column_value_t& v) {
    if (std::holds_alternative<std::nullptr_t>(v)) return wire_value{nullptr};
    if (std::holds_alternative<int64_t>(v)) return wire_value{std::get<int64_t>(v)};
    if (std::holds_alternative<double>(v)) return wire_value{std::get<double>(v)};
    if (std::holds_alternative<std::string>(v)) return wire_value{std::get<std::string>(v)};
    if (std::holds_alternative<std::vector<uint8_t>>(v)) return wire_value{std::get<std::vector<uint8_t>>(v)};
    return wire_value{nullptr};
}

// ============================================================================
// frame::opcode()
// ============================================================================

frame_opcode frame::opcode() const noexcept {
    static constexpr frame_opcode kOpcodes[] = {
        frame_opcode::hello,
        frame_opcode::auth_refresh,
        frame_opcode::subscribe,
        frame_opcode::unsubscribe,
        frame_opcode::upload_tx,
        frame_opcode::ping,
        frame_opcode::ephemeral_delta,
        frame_opcode::hello_ack,
        frame_opcode::sub_ack,
        frame_opcode::bootstrap_begin,
        frame_opcode::bootstrap_chunk,
        frame_opcode::bootstrap_end,
        frame_opcode::stream_tx,
        frame_opcode::ack,
        frame_opcode::nack,
        frame_opcode::scope_revoked,
        frame_opcode::pong,
    };
    return kOpcodes[message.index()];
}

// ============================================================================
// Frame Encode / Decode
// ============================================================================

std::vector<uint8_t> encode_frame(const frame& f, const encode_options& opts) {
    const size_t limit = std::min(opts.max_uncompressed_bytes, kMaxUncompressedFrameBytes);
    if (limit < kFrameHeaderBytes) {
        throw wire_error("max_uncompressed_bytes smaller than frame header");
    }

    std::vector<uint8_t> payload;
    {
        byte_writer pw(payload);
        write_frame_payload(pw, f);
    }

    if (kFrameHeaderBytes + payload.size() > limit) {
        throw wire_error("wire_v2 uncompressed frame exceeds 4 MiB limit (" +
                         std::to_string(kFrameHeaderBytes + payload.size()) + " > " +
                         std::to_string(limit) + ")");
    }

    uint8_t flags = static_cast<uint8_t>(f.flags & (kFlagIntern | kFlagZstd));
    if (opts.use_intern) {
        flags |= kFlagIntern;
    } else {
        flags &= static_cast<uint8_t>(~kFlagIntern);
    }
    flags &= static_cast<uint8_t>(~kFlagZstd);

    std::vector<uint8_t> wire_payload;
    bool compressed = false;
    if (opts.allow_zstd && opts.codec && opts.codec->compress &&
        payload.size() >= opts.zstd_min_bytes) {
        if (auto zbytes = opts.codec->compress(payload.data(), payload.size())) {
            std::vector<uint8_t> prefixed;
            prefixed.reserve(10 + zbytes->size());
            byte_writer zw(prefixed);
            zw.write_uvarint(static_cast<uint64_t>(payload.size()));
            zw.write_bytes_raw(zbytes->data(), zbytes->size());
            if (prefixed.size() < payload.size()) {
                wire_payload = std::move(prefixed);
                flags |= kFlagZstd;
                compressed = true;
            }
        }
    }

    const std::vector<uint8_t>& body = compressed ? wire_payload : payload;
    std::vector<uint8_t> out;
    out.reserve(kFrameHeaderBytes + body.size());
    out.push_back(kFrameMagic);
    out.push_back(static_cast<uint8_t>(kProtocolVersionNibble | flags));
    out.push_back(static_cast<uint8_t>(f.opcode()));
    out.push_back(f.req_id);
    out.insert(out.end(), body.begin(), body.end());
    return out;
}

frame decode_frame(const uint8_t* data, size_t size, const decode_options& opts) {
    const size_t limit = std::min(opts.max_uncompressed_bytes, kMaxUncompressedFrameBytes);
    if (limit < kFrameHeaderBytes) {
        throw wire_error("max_uncompressed_bytes smaller than frame header");
    }
    if (!data || size < kFrameHeaderBytes) {
        throw wire_error("wire_v2 frame truncated (smaller than 4-byte header)");
    }
    if (size > limit) {
        throw wire_error("wire_v2 frame exceeds maximum frame size limit");
    }

    const uint8_t magic = data[0];
    const uint8_t version_flags = data[1];
    const uint8_t raw_opcode = data[2];
    const uint8_t req_id = data[3];

    if (magic != kFrameMagic) {
        throw wire_error("wire_v2 invalid frame magic");
    }
    if ((version_flags & kVersionMask) != kProtocolVersionNibble) {
        throw wire_error("wire_v2 unsupported protocol version nibble");
    }
    if ((version_flags & kFlagReservedMask) != 0) {
        throw wire_error("wire_v2 non-zero reserved header flags");
    }

    const uint8_t flags = static_cast<uint8_t>(version_flags & (kFlagZstd | kFlagIntern));
    const bool is_zstd = (flags & kFlagZstd) != 0;

    std::vector<uint8_t> decompressed_storage;
    const uint8_t* payload_ptr = data + kFrameHeaderBytes;
    size_t payload_size = size - kFrameHeaderBytes;

    if (is_zstd) {
        byte_reader zr(payload_ptr, payload_size);
        const uint64_t uncompressed_len = zr.read_uvarint();
        if (uncompressed_len > limit - kFrameHeaderBytes) {
            throw wire_error("wire_v2 compressed frame declares uncompressed size > limit");
        }
        if (!opts.codec || !opts.codec->decompress) {
            throw wire_error("wire_v2 zstd-compressed frame received without decompressor");
        }
        auto plain = opts.codec->decompress(zr.current_ptr(), zr.remaining(),
                                            static_cast<size_t>(uncompressed_len));
        if (!plain || plain->size() != static_cast<size_t>(uncompressed_len)) {
            throw wire_error("wire_v2 zstd decompression failed or length mismatch");
        }
        decompressed_storage = std::move(*plain);
        payload_ptr = decompressed_storage.data();
        payload_size = decompressed_storage.size();
    }

    // Validate opcode explicitly before parsing payload
    bool valid_op = false;
    switch (static_cast<frame_opcode>(raw_opcode)) {
        case frame_opcode::hello:
        case frame_opcode::auth_refresh:
        case frame_opcode::subscribe:
        case frame_opcode::unsubscribe:
        case frame_opcode::upload_tx:
        case frame_opcode::ping:
        case frame_opcode::ephemeral_delta:
        case frame_opcode::hello_ack:
        case frame_opcode::sub_ack:
        case frame_opcode::bootstrap_begin:
        case frame_opcode::bootstrap_chunk:
        case frame_opcode::bootstrap_end:
        case frame_opcode::stream_tx:
        case frame_opcode::ack:
        case frame_opcode::nack:
        case frame_opcode::scope_revoked:
        case frame_opcode::pong:
            valid_op = true;
            break;
    }
    if (!valid_op) {
        throw wire_error("wire_v2 unknown frame opcode: " + std::to_string(raw_opcode));
    }

    byte_reader r(payload_ptr, payload_size);
    frame out;
    out.flags = flags;
    out.req_id = req_id;
    out.message = read_frame_payload(r, static_cast<frame_opcode>(raw_opcode));
    if (r.remaining() != 0) {
        throw wire_error("wire_v2 trailing unconsumed bytes in frame (" +
                         std::to_string(r.remaining()) + " bytes)");
    }
    return out;
}

// ============================================================================
// Standalone Instruction Batch Encode / Decode
// ============================================================================

std::vector<uint8_t> encode_instructions(const std::vector<instruction>& instrs) {
    std::vector<uint8_t> out;
    byte_writer w(out);
    write_instruction_list(w, instrs);
    if (out.size() > kMaxUncompressedFrameBytes) {
        throw wire_error("encoded instruction batch exceeds 4 MiB limit");
    }
    return out;
}

std::vector<instruction> decode_instructions(const uint8_t* data, size_t size) {
    if (!data && size > 0) {
        throw wire_error("null instruction buffer");
    }
    if (size > kMaxUncompressedFrameBytes) {
        throw wire_error("instruction batch exceeds 4 MiB limit");
    }
    byte_reader r(data, size);
    auto out = read_instruction_list(r);
    if (r.remaining() != 0) {
        throw wire_error("trailing unconsumed bytes in instruction batch");
    }
    return out;
}

// ============================================================================
// Hex Utilities
// ============================================================================

std::string to_hex(const uint8_t* data, size_t size) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(size * 2);
    for (size_t i = 0; i < size; ++i) {
        out.push_back(kHex[(data[i] >> 4) & 0x0Fu]);
        out.push_back(kHex[data[i] & 0x0Fu]);
    }
    return out;
}

std::vector<uint8_t> from_hex(std::string_view hex) {
    auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
        if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
        return -1;
    };
    std::vector<uint8_t> out;
    out.reserve(hex.size() / 2);
    int hi = -1;
    for (char c : hex) {
        if (c == ' ' || c == '\n' || c == '\r' || c == '\t') continue;
        const int v = nibble(c);
        if (v < 0) throw wire_error("invalid hex character");
        if (hi < 0) {
            hi = v;
        } else {
            out.push_back(static_cast<uint8_t>((hi << 4) | v));
            hi = -1;
        }
    }
    if (hi >= 0) throw wire_error("odd number of hex digits");
    return out;
}

}  // namespace lattice::wire_v2
