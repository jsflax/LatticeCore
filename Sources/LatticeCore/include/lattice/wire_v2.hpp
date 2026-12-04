#pragma once

#ifdef __cplusplus

#include "hlc.hpp"
#include "types.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace lattice::wire_v2 {

// ============================================================================
// Frozen `lattice.sync.v2` Wire Protocol Constants
// ============================================================================
//
// 4-byte frame header on every binary WebSocket message:
//   [0] magic         = 0x4C ('L')
//   [1] version_flags = 0x20 | (zstd ? 0x01 : 0) | (intern ? 0x02 : 0)
//   [2] opcode        = frame_opcode (0x01..0x07 C->S, 0x81..0x8A S->C)
//   [3] req_id        = correlation byte (0 for unsolicited pushes)
//   [4..] payload     = raw or zstd-compressed payload
//
// Total uncompressed frame size (header + payload) MUST NOT exceed 4 MiB.
// All fixed-width integers and IEEE-754 floats are little-endian.
// All varints are canonical unsigned LEB128 (max 10 bytes for uint64_t).
// UUIDs are raw 16 bytes in RFC 4122 network byte order.

inline constexpr uint8_t kFrameMagic = 0x4C;
inline constexpr uint8_t kProtocolVersionNibble = 0x20;
inline constexpr uint8_t kVersionMask = 0xF0;
inline constexpr uint8_t kFlagZstd = 0x01;
inline constexpr uint8_t kFlagIntern = 0x02;
inline constexpr uint8_t kFlagReservedMask = 0x0C;
inline constexpr size_t kFrameHeaderBytes = 4;
inline constexpr size_t kMaxUncompressedFrameBytes = 4 * 1024 * 1024;  // 4 MiB
inline constexpr size_t kDefaultZstdMinBytes = 1024;

// Capability flags negotiated in HELLO / HELLO_ACK
inline constexpr uint64_t kCapZstd = 1ULL << 0;
inline constexpr uint64_t kCapIntern = 1ULL << 1;
inline constexpr uint64_t kCapEphemeral = 1ULL << 2;

// ============================================================================
// Enums & Error Types
// ============================================================================

enum class frame_opcode : uint8_t {
    // Client -> Server
    hello = 0x01,
    auth_refresh = 0x02,
    subscribe = 0x03,
    unsubscribe = 0x04,
    upload_tx = 0x05,
    ping = 0x06,
    ephemeral_delta = 0x07,  // Bidirectional

    // Server -> Client
    hello_ack = 0x81,
    sub_ack = 0x82,
    bootstrap_begin = 0x83,
    bootstrap_chunk = 0x84,
    bootstrap_end = 0x85,
    stream_tx = 0x86,
    ack = 0x87,
    nack = 0x88,
    scope_revoked = 0x89,
    pong = 0x8A,
};

enum class auth_mode : uint8_t {
    bearer = 0x00,
    transport_managed = 0x01,
};

enum class sub_status : uint8_t {
    stream = 0x00,
    bootstrap = 0x01,
    denied_auth = 0x02,
    denied_policy = 0x03,
    denied_not_found = 0x04,
};

enum class nack_code : uint8_t {
    transient = 0x01,
    cas_conflict = 0x02,
    policy = 0x03,
    auth = 0x04,
    schema = 0x05,
};

enum class scope_revoked_reason : uint8_t {
    access_revoked = 0x00,
    scope_deleted = 0x01,
    tenant_migrated = 0x02,
};

enum class table_kind : uint8_t {
    model = 0x00,
    link_to_one = 0x01,
    link_list = 0x02,
    union_table = 0x03,
    geo_list = 0x04,
};

enum class instr_opcode : uint8_t {
    insert_object = 0x10,
    update_columns = 0x11,
    erase_object = 0x12,
    set_link = 0x13,
    link_list_insert = 0x14,
    link_list_move = 0x15,
    link_list_erase = 0x16,
    union_upsert = 0x17,
    geo_list_replace = 0x18,
    scope_enter = 0x19,
    scope_exit = 0x1A,
    assert_condition = 0x1B,
};

enum class value_tag : uint8_t {
    null_val = 0x00,
    int64_val = 0x01,
    double_val = 0x02,
    string_val = 0x03,
    bytes_val = 0x04,
    uuid16_val = 0x05,
    float32_vec_val = 0x06,
    timestamp_f64_val = 0x07,
    geo_bounds_val = 0x08,
};

class wire_error : public std::runtime_error {
public:
    explicit wire_error(const std::string& msg) : std::runtime_error(msg) {}
};

// ============================================================================
// Wire Value Representation
// ============================================================================

struct timestamp_f64 {
    double unix_seconds = 0.0;
    bool operator==(const timestamp_f64& o) const noexcept { return unix_seconds == o.unix_seconds; }
};

struct float32_vec {
    std::vector<float> values;
    bool operator==(const float32_vec& o) const noexcept { return values == o.values; }
};

struct wire_value {
    using storage_t = std::variant<
        std::nullptr_t,       // value_tag::null_val
        int64_t,              // value_tag::int64_val
        double,               // value_tag::double_val
        std::string,          // value_tag::string_val
        std::vector<uint8_t>, // value_tag::bytes_val
        uuid_t,               // value_tag::uuid16_val
        float32_vec,          // value_tag::float32_vec_val
        timestamp_f64,        // value_tag::timestamp_f64_val
        geo_bounds            // value_tag::geo_bounds_val
    >;

    storage_t storage = nullptr;

    wire_value() = default;
    wire_value(std::nullptr_t) : storage(nullptr) {}
    wire_value(int64_t v) : storage(v) {}
    wire_value(double v) : storage(v) {}
    wire_value(std::string v) : storage(std::move(v)) {}
    wire_value(const char* v) : storage(std::string(v)) {}
    wire_value(std::vector<uint8_t> v) : storage(std::move(v)) {}
    wire_value(uuid_t v) : storage(v) {}
    wire_value(float32_vec v) : storage(std::move(v)) {}
    wire_value(timestamp_f64 v) : storage(v) {}
    wire_value(geo_bounds v) : storage(v) {}

    value_tag tag() const noexcept {
        return static_cast<value_tag>(storage.index());
    }

    bool is_null() const noexcept { return tag() == value_tag::null_val; }
    bool operator==(const wire_value& o) const { return storage == o.storage; }
    bool operator!=(const wire_value& o) const { return storage != o.storage; }

    column_value_t to_column_value() const;
    static wire_value from_column_value(const column_value_t& v);
};

// ============================================================================
// Instruction Payloads (`0x10..0x1B`)
// ============================================================================

struct col_mutation {
    uint64_t col_id = 0;
    wire_value value;
    hlc_t col_hlc = 0;
    uint32_t actor_hash = 0;

    hlc_stamp stamp() const noexcept { return hlc_stamp{col_hlc, actor_hash}; }
    bool operator==(const col_mutation& o) const {
        return col_id == o.col_id && value == o.value &&
               col_hlc == o.col_hlc && actor_hash == o.actor_hash;
    }
};

struct instr_insert_object {
    uint64_t table_id = 0;
    uuid_t global_id{};
    hlc_t insert_hlc = 0;
    uint32_t actor_hash = 0;
    std::vector<col_mutation> columns;

    bool operator==(const instr_insert_object& o) const {
        return table_id == o.table_id && global_id == o.global_id &&
               insert_hlc == o.insert_hlc && actor_hash == o.actor_hash &&
               columns == o.columns;
    }
};

struct instr_update_columns {
    uint64_t table_id = 0;
    uuid_t global_id{};
    std::vector<col_mutation> columns;

    bool operator==(const instr_update_columns& o) const {
        return table_id == o.table_id && global_id == o.global_id && columns == o.columns;
    }
};

struct instr_erase_object {
    uint64_t table_id = 0;
    uuid_t global_id{};
    hlc_t deleted_hlc = 0;
    uint32_t actor_hash = 0;

    bool operator==(const instr_erase_object& o) const {
        return table_id == o.table_id && global_id == o.global_id &&
               deleted_hlc == o.deleted_hlc && actor_hash == o.actor_hash;
    }
};

struct instr_set_link {
    uint64_t link_table_id = 0;
    uuid_t lhs{};
    std::optional<uuid_t> rhs;
    uint64_t rhs_type_id = 0;  // 0 = statically typed; non-zero = target table_id for VirtualLink
    hlc_t hlc = 0;
    uint32_t actor_hash = 0;

    bool operator==(const instr_set_link& o) const {
        return link_table_id == o.link_table_id && lhs == o.lhs && rhs == o.rhs &&
               rhs_type_id == o.rhs_type_id && hlc == o.hlc && actor_hash == o.actor_hash;
    }
};

struct instr_link_list_insert {
    uint64_t link_table_id = 0;
    uuid_t link_id{};
    uuid_t lhs{};
    uuid_t rhs{};
    uint64_t rhs_type_id = 0;  // 0 = typed List<T>; non-zero = target table_id for VirtualList
    std::string ord;           // ASCII COLLATE "C" fractional index key
    hlc_t hlc = 0;
    uint32_t actor_hash = 0;

    bool operator==(const instr_link_list_insert& o) const {
        return link_table_id == o.link_table_id && link_id == o.link_id &&
               lhs == o.lhs && rhs == o.rhs && rhs_type_id == o.rhs_type_id &&
               ord == o.ord && hlc == o.hlc && actor_hash == o.actor_hash;
    }
};

struct instr_link_list_move {
    uint64_t link_table_id = 0;
    uuid_t link_id{};
    uuid_t lhs{};
    std::string new_ord;
    hlc_t hlc = 0;
    uint32_t actor_hash = 0;

    bool operator==(const instr_link_list_move& o) const {
        return link_table_id == o.link_table_id && link_id == o.link_id &&
               lhs == o.lhs && new_ord == o.new_ord && hlc == o.hlc &&
               actor_hash == o.actor_hash;
    }
};

struct instr_link_list_erase {
    uint64_t link_table_id = 0;
    uuid_t link_id{};
    uuid_t lhs{};
    hlc_t deleted_hlc = 0;
    uint32_t actor_hash = 0;

    bool operator==(const instr_link_list_erase& o) const {
        return link_table_id == o.link_table_id && link_id == o.link_id &&
               lhs == o.lhs && deleted_hlc == o.deleted_hlc && actor_hash == o.actor_hash;
    }
};

struct instr_union_upsert {
    uint64_t union_table_id = 0;
    uuid_t global_id{};
    std::string case_tag;
    hlc_t hlc = 0;
    uint32_t actor_hash = 0;
    std::vector<col_mutation> fields;

    bool operator==(const instr_union_upsert& o) const {
        return union_table_id == o.union_table_id && global_id == o.global_id &&
               case_tag == o.case_tag && hlc == o.hlc && actor_hash == o.actor_hash &&
               fields == o.fields;
    }
};

struct instr_geo_list_replace {
    uint64_t geo_table_id = 0;
    uuid_t owner_global_id{};
    hlc_t hlc = 0;
    uint32_t actor_hash = 0;
    std::vector<geo_bounds> boxes;

    bool operator==(const instr_geo_list_replace& o) const {
        return geo_table_id == o.geo_table_id && owner_global_id == o.owner_global_id &&
               hlc == o.hlc && actor_hash == o.actor_hash && boxes == o.boxes;
    }
};

struct instruction;

/// ScopeEnter carries a full row plus optional associated sub-instructions
/// (ONLY SetLink, LinkListInsert, UnionUpsert, GeoListReplace; depth capped at 1).
struct instr_scope_enter {
    uint64_t table_id = 0;
    uuid_t global_id{};
    std::string from_scope_key;
    hlc_t enter_hlc = 0;
    uint32_t actor_hash = 0;
    std::vector<col_mutation> columns;
    std::vector<instruction> sub_instructions;

    bool operator==(const instr_scope_enter& o) const;
};

struct instr_scope_exit {
    uint64_t table_id = 0;
    uuid_t global_id{};
    std::string to_scope_key;
    hlc_t exit_hlc = 0;
    uint32_t actor_hash = 0;

    bool operator==(const instr_scope_exit& o) const {
        return table_id == o.table_id && global_id == o.global_id &&
               to_scope_key == o.to_scope_key && exit_hlc == o.exit_hlc &&
               actor_hash == o.actor_hash;
    }
};

struct instr_assert_condition {
    uint64_t table_id = 0;
    uuid_t global_id{};
    uint64_t col_id = 0;
    wire_value expected_value;

    bool operator==(const instr_assert_condition& o) const {
        return table_id == o.table_id && global_id == o.global_id &&
               col_id == o.col_id && expected_value == o.expected_value;
    }
};

struct instruction {
    using payload_t = std::variant<
        instr_insert_object,
        instr_update_columns,
        instr_erase_object,
        instr_set_link,
        instr_link_list_insert,
        instr_link_list_move,
        instr_link_list_erase,
        instr_union_upsert,
        instr_geo_list_replace,
        instr_scope_enter,
        instr_scope_exit,
        instr_assert_condition
    >;

    payload_t payload;

    instr_opcode opcode() const noexcept {
        return static_cast<instr_opcode>(0x10 + payload.index());
    }

    bool operator==(const instruction& o) const { return payload == o.payload; }
    bool operator!=(const instruction& o) const { return payload != o.payload; }
};

inline bool instr_scope_enter::operator==(const instr_scope_enter& o) const {
    return table_id == o.table_id && global_id == o.global_id &&
           from_scope_key == o.from_scope_key && enter_hlc == o.enter_hlc &&
           actor_hash == o.actor_hash && columns == o.columns &&
           sub_instructions == o.sub_instructions;
}

// ============================================================================
// Frame Payloads (`0x01..0x07`, `0x81..0x8A`)
// ============================================================================

struct intern_col_entry {
    uint64_t col_id = 0;
    std::string col_name;
    bool operator==(const intern_col_entry& o) const {
        return col_id == o.col_id && col_name == o.col_name;
    }
};

struct intern_table_entry {
    uint64_t table_id = 0;
    std::string table_name;
    table_kind kind = table_kind::model;
    std::vector<intern_col_entry> columns;
    bool operator==(const intern_table_entry& o) const {
        return table_id == o.table_id && table_name == o.table_name &&
               kind == o.kind && columns == o.columns;
    }
};

struct msg_hello {
    auth_mode mode = auth_mode::bearer;
    std::string auth_token;
    std::string client_id;
    uint32_t actor_hash = 0;
    std::vector<uint8_t> schema_digest;
    hlc_t client_hlc = 0;
    uint64_t capability_flags = kCapIntern | kCapEphemeral;
    std::string client_version = "LatticeCore/4.0.0";

    bool operator==(const msg_hello& o) const {
        return mode == o.mode && auth_token == o.auth_token &&
               client_id == o.client_id && actor_hash == o.actor_hash &&
               schema_digest == o.schema_digest && client_hlc == o.client_hlc &&
               capability_flags == o.capability_flags &&
               client_version == o.client_version;
    }
};

struct msg_auth_refresh {
    auth_mode mode = auth_mode::bearer;
    std::string auth_token;

    bool operator==(const msg_auth_refresh& o) const {
        return mode == o.mode && auth_token == o.auth_token;
    }
};

struct subscribe_entry {
    std::string scope_key;
    uint64_t client_seq = 0;

    bool operator==(const subscribe_entry& o) const {
        return scope_key == o.scope_key && client_seq == o.client_seq;
    }
};

struct msg_subscribe {
    std::vector<subscribe_entry> scopes;
    bool operator==(const msg_subscribe& o) const { return scopes == o.scopes; }
};

struct msg_unsubscribe {
    std::vector<std::string> scope_keys;
    bool operator==(const msg_unsubscribe& o) const { return scope_keys == o.scope_keys; }
};

struct msg_upload_tx {
    uint64_t tx_id = 0;
    std::string scope_key;
    hlc_t tx_hlc = 0;
    uint32_t origin_actor = 0;
    std::vector<instruction> instructions;

    bool operator==(const msg_upload_tx& o) const {
        return tx_id == o.tx_id && scope_key == o.scope_key &&
               tx_hlc == o.tx_hlc && origin_actor == o.origin_actor &&
               instructions == o.instructions;
    }
};

struct msg_ping {
    uint64_t client_time_ms = 0;
    bool operator==(const msg_ping& o) const { return client_time_ms == o.client_time_ms; }
};

struct msg_ephemeral_delta {
    std::string scope_key;
    uuid_t stream_id{};
    uint64_t seq = 0;
    std::vector<uint8_t> payload;

    bool operator==(const msg_ephemeral_delta& o) const {
        return scope_key == o.scope_key && stream_id == o.stream_id &&
               seq == o.seq && payload == o.payload;
    }
};

struct msg_hello_ack {
    hlc_t server_hlc = 0;
    uint32_t server_actor_hash = 0;
    uint64_t negotiated_flags = kCapIntern | kCapEphemeral;
    uint64_t max_frame_bytes = kMaxUncompressedFrameBytes;
    std::vector<intern_table_entry> tables;

    bool operator==(const msg_hello_ack& o) const {
        return server_hlc == o.server_hlc &&
               server_actor_hash == o.server_actor_hash &&
               negotiated_flags == o.negotiated_flags &&
               max_frame_bytes == o.max_frame_bytes &&
               tables == o.tables;
    }
};

struct sub_ack_entry {
    std::string scope_key;
    sub_status status = sub_status::stream;
    uint64_t watermark_seq = 0;
    std::string error_message;

    bool operator==(const sub_ack_entry& o) const {
        return scope_key == o.scope_key && status == o.status &&
               watermark_seq == o.watermark_seq && error_message == o.error_message;
    }
};

struct msg_sub_ack {
    std::vector<sub_ack_entry> scopes;
    bool operator==(const msg_sub_ack& o) const { return scopes == o.scopes; }
};

struct msg_bootstrap_begin {
    std::string scope_key;
    uint64_t watermark_seq = 0;
    hlc_t snapshot_hlc = 0;
    uint64_t estimated_rows = 0;

    bool operator==(const msg_bootstrap_begin& o) const {
        return scope_key == o.scope_key && watermark_seq == o.watermark_seq &&
               snapshot_hlc == o.snapshot_hlc && estimated_rows == o.estimated_rows;
    }
};

struct msg_bootstrap_chunk {
    std::string scope_key;
    uint64_t chunk_index = 0;
    std::vector<instruction> instructions;

    bool operator==(const msg_bootstrap_chunk& o) const {
        return scope_key == o.scope_key && chunk_index == o.chunk_index &&
               instructions == o.instructions;
    }
};

struct msg_bootstrap_end {
    std::string scope_key;
    uint64_t watermark_seq = 0;

    bool operator==(const msg_bootstrap_end& o) const {
        return scope_key == o.scope_key && watermark_seq == o.watermark_seq;
    }
};

struct msg_stream_tx {
    std::string scope_key;
    uint64_t scope_seq = 0;
    hlc_t tx_hlc = 0;
    uint32_t origin_actor = 0;
    std::vector<instruction> instructions;

    bool operator==(const msg_stream_tx& o) const {
        return scope_key == o.scope_key && scope_seq == o.scope_seq &&
               tx_hlc == o.tx_hlc && origin_actor == o.origin_actor &&
               instructions == o.instructions;
    }
};

struct msg_ack {
    uint64_t acked_tx_id = 0;
    std::string scope_key;
    uint64_t scope_seq = 0;
    hlc_t server_hlc = 0;

    bool operator==(const msg_ack& o) const {
        return acked_tx_id == o.acked_tx_id && scope_key == o.scope_key &&
               scope_seq == o.scope_seq && server_hlc == o.server_hlc;
    }
};

struct msg_nack {
    uint64_t tx_id = 0;
    std::string scope_key;
    nack_code code = nack_code::transient;
    std::string message;
    uint32_t retry_after_ms = 0;

    bool operator==(const msg_nack& o) const {
        return tx_id == o.tx_id && scope_key == o.scope_key && code == o.code &&
               message == o.message && retry_after_ms == o.retry_after_ms;
    }
};

struct msg_scope_revoked {
    std::string scope_key;
    scope_revoked_reason reason = scope_revoked_reason::access_revoked;
    std::string message;

    bool operator==(const msg_scope_revoked& o) const {
        return scope_key == o.scope_key && reason == o.reason && message == o.message;
    }
};

struct msg_pong {
    uint64_t client_time_ms = 0;
    uint64_t server_time_ms = 0;
    hlc_t server_hlc = 0;

    bool operator==(const msg_pong& o) const {
        return client_time_ms == o.client_time_ms &&
               server_time_ms == o.server_time_ms &&
               server_hlc == o.server_hlc;
    }
};

struct frame {
    using message_t = std::variant<
        msg_hello,
        msg_auth_refresh,
        msg_subscribe,
        msg_unsubscribe,
        msg_upload_tx,
        msg_ping,
        msg_ephemeral_delta,
        msg_hello_ack,
        msg_sub_ack,
        msg_bootstrap_begin,
        msg_bootstrap_chunk,
        msg_bootstrap_end,
        msg_stream_tx,
        msg_ack,
        msg_nack,
        msg_scope_revoked,
        msg_pong
    >;

    uint8_t flags = kFlagIntern;  // kFlagIntern and/or kFlagZstd
    uint8_t req_id = 0;
    message_t message;

    frame_opcode opcode() const noexcept;

    bool operator==(const frame& o) const {
        return flags == o.flags && req_id == o.req_id && message == o.message;
    }
    bool operator!=(const frame& o) const { return !(*this == o); }
};

// ============================================================================
// Pluggable Zstd Compression Hook & Codec API
// ============================================================================

struct compression_codec {
    /// Compress raw payload bytes. Returns std::nullopt to fall back to uncompressed.
    std::function<std::optional<std::vector<uint8_t>>(const uint8_t* data, size_t size)> compress;
    /// Decompress payload bytes into a buffer of exact `expected_uncompressed_size`.
    /// Throws wire_error or returns std::nullopt on failure.
    std::function<std::optional<std::vector<uint8_t>>(const uint8_t* data, size_t size,
                                                      size_t expected_uncompressed_size)> decompress;
};

struct encode_options {
    bool use_intern = true;
    bool allow_zstd = false;
    size_t zstd_min_bytes = kDefaultZstdMinBytes;
    size_t max_uncompressed_bytes = kMaxUncompressedFrameBytes;
    const compression_codec* codec = nullptr;
};

struct decode_options {
    size_t max_uncompressed_bytes = kMaxUncompressedFrameBytes;
    const compression_codec* codec = nullptr;
};

// Frame encoding / decoding
std::vector<uint8_t> encode_frame(const frame& f, const encode_options& opts = {});
frame decode_frame(const uint8_t* data, size_t size, const decode_options& opts = {});
inline frame decode_frame(const std::vector<uint8_t>& data, const decode_options& opts = {}) {
    return decode_frame(data.data(), data.size(), opts);
}

// Standalone instruction batch encoding / decoding (used by outbox v2 and changelog)
std::vector<uint8_t> encode_instructions(const std::vector<instruction>& instrs);
std::vector<instruction> decode_instructions(const uint8_t* data, size_t size);
inline std::vector<instruction> decode_instructions(const std::vector<uint8_t>& data) {
    return decode_instructions(data.data(), data.size());
}

// Utility: hex formatting for golden vector generation & debugging
std::string to_hex(const uint8_t* data, size_t size);
inline std::string to_hex(const std::vector<uint8_t>& data) {
    return to_hex(data.data(), data.size());
}
std::vector<uint8_t> from_hex(std::string_view hex);

}  // namespace lattice::wire_v2

#endif  // __cplusplus
