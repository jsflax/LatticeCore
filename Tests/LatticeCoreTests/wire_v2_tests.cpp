#include <gtest/gtest.h>
#include "lattice/wire_v2.hpp"

#include <cstring>
#include <iostream>
#include <string>
#include <vector>

namespace {

using namespace lattice;
using namespace lattice::wire_v2;
using l_uuid = lattice::uuid_t;

l_uuid make_uuid(uint8_t seed) {
    l_uuid id;
    for (size_t i = 0; i < 16; ++i) {
        id.bytes[i] = static_cast<uint8_t>(seed + i);
    }
    return id;
}

TEST(WireV2Tests, RoundTripAllClientAndServerOpcodes) {
    const l_uuid u1 = l_uuid::from_string("00112233-4455-6677-8899-aabbccddeeff");
    const l_uuid u2 = l_uuid::from_string("11223344-5566-7788-99aa-bbccddeeff00");
    const l_uuid u3 = l_uuid::from_string("22334455-6677-8899-aabb-ccddeeff0011");
    const l_uuid u4 = l_uuid::from_string("33445566-7788-99aa-bbcc-ddeeff001122");

    std::vector<frame> frames;

    // 0x01 HELLO (bearer)
    {
        msg_hello m;
        m.mode = auth_mode::bearer;
        m.auth_token = "tok_live_abc123";
        m.client_id = "mac-01";
        m.actor_hash = 0x12345678u;
        m.schema_digest = {0xde, 0xad, 0xbe, 0xef};
        m.client_hlc = pack_hlc(1735689600000ULL, 7);
        m.capability_flags = kCapZstd | kCapIntern | kCapEphemeral;
        m.client_version = "LatticeCore/4.0.0";
        frames.push_back(frame{kFlagIntern, 1, m});
    }

    // 0x01 HELLO (transport_managed)
    {
        msg_hello m;
        m.mode = auth_mode::transport_managed;
        m.auth_token = "";
        m.client_id = "ios-02";
        m.actor_hash = 0x87654321u;
        m.schema_digest = {0x01, 0x02, 0x03, 0x04};
        m.client_hlc = pack_hlc(1735689600001ULL, 0);
        m.capability_flags = kCapIntern | kCapEphemeral;
        m.client_version = "LatticeCore/4.0.0";
        frames.push_back(frame{kFlagIntern, 2, m});
    }

    // 0x02 AUTH_REFRESH
    frames.push_back(frame{kFlagIntern, 3, msg_auth_refresh{auth_mode::bearer, "tok_refreshed_999"}});

    // 0x03 SUBSCRIBE
    frames.push_back(frame{kFlagIntern, 4, msg_subscribe{{{"catalog", 840}, {"room:quiet", 50}, {"room:cold", 0}}}});

    // 0x04 UNSUBSCRIBE
    frames.push_back(frame{kFlagIntern, 5, msg_unsubscribe{{"room:old", "room:archive"}}});

    // 0x05 UPLOAD_TX with ALL 12 instructions and ALL 9 value tags
    {
        msg_upload_tx m;
        m.tx_id = 7;
        m.scope_key = "room:inc-42";
        m.tx_hlc = pack_hlc(1735689600500ULL, 1);
        m.origin_actor = 0x12345678u;

        // 0x10 InsertObject exercising all 9 wire_value tags
        instr_insert_object ins;
        ins.table_id = 1;
        ins.global_id = u1;
        ins.insert_hlc = pack_hlc(1735689600500ULL, 1);
        ins.actor_hash = 0x12345678u;
        ins.columns = {
            {1, wire_value{nullptr}, ins.insert_hlc, ins.actor_hash},
            {2, wire_value{int64_t{-42}}, ins.insert_hlc, ins.actor_hash},
            {3, wire_value{3.25}, ins.insert_hlc, ins.actor_hash},
            {4, wire_value{std::string("Incident 42")}, ins.insert_hlc, ins.actor_hash},
            {5, wire_value{std::vector<uint8_t>{0xCA, 0xFE, 0xBA, 0xBE}}, ins.insert_hlc, ins.actor_hash},
            {6, wire_value{u2}, ins.insert_hlc, ins.actor_hash},
            {7, wire_value{float32_vec{{0.25f, -0.5f, 1.0f}}}, ins.insert_hlc, ins.actor_hash},
            {8, wire_value{timestamp_f64{1735689600.5}}, ins.insert_hlc, ins.actor_hash},
            {9, wire_value{geo_bounds{37.7, 37.8, -122.5, -122.4}}, ins.insert_hlc, ins.actor_hash},
        };
        m.instructions.push_back(instruction{ins});

        // 0x11 UpdateColumns
        m.instructions.push_back(instruction{instr_update_columns{
            1, u1, {{4, wire_value{std::string("Updated title")}, pack_hlc(1735689600501ULL, 0), 0x12345678u}}
        }});

        // 0x12 EraseObject
        m.instructions.push_back(instruction{instr_erase_object{
            1, u2, pack_hlc(1735689600502ULL, 0), 0x12345678u
        }});

        // 0x13 SetLink (set + clear)
        m.instructions.push_back(instruction{instr_set_link{
            10, u1, u3, 2, pack_hlc(1735689600503ULL, 0), 0x12345678u
        }});
        m.instructions.push_back(instruction{instr_set_link{
            10, u2, std::nullopt, 0, pack_hlc(1735689600504ULL, 0), 0x12345678u
        }});

        // 0x14 LinkListInsert
        m.instructions.push_back(instruction{instr_link_list_insert{
            11, u4, u1, u3, 0, "V", pack_hlc(1735689600505ULL, 0), 0x12345678u
        }});

        // 0x15 LinkListMove
        m.instructions.push_back(instruction{instr_link_list_move{
            11, u4, u1, "V0V", pack_hlc(1735689600506ULL, 0), 0x12345678u
        }});

        // 0x16 LinkListErase
        m.instructions.push_back(instruction{instr_link_list_erase{
            11, u4, u1, pack_hlc(1735689600507ULL, 0), 0x12345678u
        }});

        // 0x17 UnionUpsert
        m.instructions.push_back(instruction{instr_union_upsert{
            12, u3, "textMessage", pack_hlc(1735689600508ULL, 0), 0x12345678u,
            {{1, wire_value{std::string("hello")}, pack_hlc(1735689600508ULL, 0), 0x12345678u}}
        }});

        // 0x18 GeoListReplace
        m.instructions.push_back(instruction{instr_geo_list_replace{
            13, u1, pack_hlc(1735689600509ULL, 0), 0x12345678u,
            {geo_bounds{37.0, 38.0, -123.0, -122.0}, geo_bounds::point(40.7128, -74.0060)}
        }});

        // 0x19 ScopeEnter with sub-instruction
        instr_scope_enter enter;
        enter.table_id = 1;
        enter.global_id = u1;
        enter.from_scope_key = "local:private";
        enter.enter_hlc = pack_hlc(1735689600510ULL, 0);
        enter.actor_hash = 0x12345678u;
        enter.columns = {{4, wire_value{std::string("Shared")}, enter.enter_hlc, enter.actor_hash}};
        enter.sub_instructions.push_back(instruction{instr_set_link{
            10, u1, u3, 0, enter.enter_hlc, enter.actor_hash
        }});
        m.instructions.push_back(instruction{std::move(enter)});

        // 0x1A ScopeExit
        m.instructions.push_back(instruction{instr_scope_exit{
            1, u1, "local:private", pack_hlc(1735689600511ULL, 0), 0x12345678u
        }});

        // 0x1B AssertCondition
        m.instructions.push_back(instruction{instr_assert_condition{
            1, u1, 2, wire_value{int64_t{99}}
        }});

        frames.push_back(frame{kFlagIntern, 6, std::move(m)});
    }

    // 0x06 PING
    frames.push_back(frame{kFlagIntern, 7, msg_ping{1735689600999ULL}});

    // 0x07 EPHEMERAL_DELTA
    frames.push_back(frame{kFlagIntern, 0, msg_ephemeral_delta{
        "room:inc-42", u1, 42, {'H', 'e', 'l', 'l', 'o'}
    }});

    // 0x81 HELLO_ACK
    frames.push_back(frame{kFlagIntern, 1, msg_hello_ack{
        pack_hlc(1735689600100ULL, 2),
        0xCAFE0001u,
        kCapIntern | kCapEphemeral,
        kMaxUncompressedFrameBytes,
        {
            {1, "Room", table_kind::model, {{1, "title"}, {2, "summary"}}},
            {10, "_Room_Agent_owner", table_kind::link_to_one, {}},
        }
    }});

    // 0x82 SUB_ACK (STREAM + BOOTSTRAP + DENIED)
    frames.push_back(frame{kFlagIntern, 4, msg_sub_ack{{
        {"room:quiet", sub_status::stream, 50, ""},
        {"room:cold", sub_status::bootstrap, 912, ""},
        {"room:secret", sub_status::denied_auth, 0, "forbidden"},
    }}});

    // 0x83 BOOTSTRAP_BEGIN / 0x84 BOOTSTRAP_CHUNK / 0x85 BOOTSTRAP_END
    frames.push_back(frame{kFlagIntern, 0, msg_bootstrap_begin{"room:cold", 912, pack_hlc(1735689600200ULL, 0), 120}});
    frames.push_back(frame{kFlagIntern, 0, msg_bootstrap_chunk{
        "room:cold", 0,
        {instruction{instr_insert_object{
            1, u1, pack_hlc(1735689600200ULL, 0), 0xCAFE0001u,
            {{1, wire_value{std::string("Bootstrapped")}, pack_hlc(1735689600200ULL, 0), 0xCAFE0001u}}
        }}}
    }});
    frames.push_back(frame{kFlagIntern, 0, msg_bootstrap_end{"room:cold", 912}});

    // 0x86 STREAM_TX
    frames.push_back(frame{kFlagIntern, 0, msg_stream_tx{
        "room:inc-42", 913, pack_hlc(1735689600600ULL, 3), 0x12345678u,
        {instruction{instr_update_columns{
            1, u1, {{1, wire_value{std::string("Streamed")}, pack_hlc(1735689600600ULL, 3), 0x12345678u}}
        }}}
    }});

    // 0x87 ACK
    frames.push_back(frame{kFlagIntern, 6, msg_ack{7, "room:inc-42", 913, pack_hlc(1735689600601ULL, 0)}});

    // 0x88 NACK (all 5 codes)
    for (nack_code code : {nack_code::transient, nack_code::cas_conflict, nack_code::policy, nack_code::auth, nack_code::schema}) {
        frames.push_back(frame{kFlagIntern, 8, msg_nack{7, "room:inc-42", code, "nack detail", 250}});
    }

    // 0x89 SCOPE_REVOKED
    frames.push_back(frame{kFlagIntern, 0, msg_scope_revoked{"room:inc-42", scope_revoked_reason::access_revoked, "membership removed"}});

    // 0x8A PONG
    frames.push_back(frame{kFlagIntern, 7, msg_pong{1735689600999ULL, 1735689601005ULL, pack_hlc(1735689601005ULL, 1)}});

    for (size_t idx = 0; idx < frames.size(); ++idx) {
        const auto bytes = encode_frame(frames[idx]);
        ASSERT_GE(bytes.size(), kFrameHeaderBytes) << "frame index " << idx;
        EXPECT_EQ(bytes[0], kFrameMagic);
        EXPECT_EQ(bytes[1], static_cast<uint8_t>(kProtocolVersionNibble | kFlagIntern));
        EXPECT_EQ(bytes[2], static_cast<uint8_t>(frames[idx].opcode()));
        EXPECT_EQ(bytes[3], frames[idx].req_id);

        const frame decoded = decode_frame(bytes);
        EXPECT_EQ(decoded, frames[idx]) << "mismatch at frame index " << idx;
    }
}

TEST(WireV2Tests, RejectsMalformedAndOversizedFrames) {
    // Truncated header
    EXPECT_THROW(decode_frame(std::vector<uint8_t>{0x4C, 0x22, 0x06}), wire_error);

    // Wrong magic
    EXPECT_THROW(decode_frame(std::vector<uint8_t>{0x4D, 0x22, 0x06, 0x00, 0, 0, 0, 0, 0, 0, 0, 0}), wire_error);

    // Wrong version nibble (v1 instead of v2)
    EXPECT_THROW(decode_frame(std::vector<uint8_t>{0x4C, 0x12, 0x06, 0x00, 0, 0, 0, 0, 0, 0, 0, 0}), wire_error);

    // Non-zero reserved flag bits (0x04 or 0x08)
    EXPECT_THROW(decode_frame(std::vector<uint8_t>{0x4C, 0x26, 0x06, 0x00, 0, 0, 0, 0, 0, 0, 0, 0}), wire_error);

    // Unknown opcode
    EXPECT_THROW(decode_frame(std::vector<uint8_t>{0x4C, 0x22, 0x7F, 0x00}), wire_error);

    // Trailing unconsumed garbage byte on valid PING frame
    auto valid_ping = encode_frame(frame{kFlagIntern, 1, msg_ping{1234}});
    valid_ping.push_back(0xAA);
    EXPECT_THROW(decode_frame(valid_ping), wire_error);

    // Non-canonical uvarint [0x80, 0x00]
    std::vector<uint8_t> bad_varint = {0x4C, 0x22, 0x04, 0x00, 0x80, 0x00};
    EXPECT_THROW(decode_frame(bad_varint), wire_error);

    // Exceeds 4 MiB uncompressed limit on encode
    msg_ephemeral_delta huge;
    huge.scope_key = "room:big";
    huge.stream_id = make_uuid(1);
    huge.seq = 1;
    huge.payload.resize(kMaxUncompressedFrameBytes, 0x55);
    EXPECT_THROW(encode_frame(frame{kFlagIntern, 0, huge}), wire_error);

    // Zip-bomb guard: compressed frame claiming uncompressed length > 4 MiB is rejected BEFORE decompress
    std::vector<uint8_t> bomb = {0x4C, static_cast<uint8_t>(0x20 | kFlagZstd | kFlagIntern), 0x06, 0x00};
    // varint for 5,000,000 = 0x4C4B40 -> LEB128: 0xC0, 0x96, 0xB1, 0x02
    bomb.insert(bomb.end(), {0xC0, 0x96, 0xB1, 0x02, 0x00});
    bool decompressor_called = false;
    compression_codec spy_codec;
    spy_codec.decompress = [&](const uint8_t*, size_t, size_t) -> std::optional<std::vector<uint8_t>> {
        decompressor_called = true;
        return std::vector<uint8_t>{};
    };
    EXPECT_THROW(decode_frame(bomb, decode_options{kMaxUncompressedFrameBytes, &spy_codec}), wire_error);
    EXPECT_FALSE(decompressor_called);

    // max_uncompressed_bytes < 4 must throw cleanly without unsigned underflow
    EXPECT_THROW(decode_frame(bomb, decode_options{2, &spy_codec}), wire_error);
    EXPECT_FALSE(decompressor_called);

    // Oversized compressed input buffer exceeding limit is rejected BEFORE calling decompressor
    std::vector<uint8_t> huge_compressed = {0x4C, static_cast<uint8_t>(0x20 | kFlagZstd | kFlagIntern), 0x06, 0x00, 0x08};
    huge_compressed.resize(128, 0x00);
    EXPECT_THROW(decode_frame(huge_compressed, decode_options{64, &spy_codec}), wire_error);
    EXPECT_FALSE(decompressor_called);

    // Nested ScopeEnter inside ScopeEnter is rejected
    instr_scope_enter inner;
    inner.table_id = 1;
    inner.global_id = make_uuid(2);
    instr_scope_enter outer;
    outer.table_id = 1;
    outer.global_id = make_uuid(1);
    outer.sub_instructions.push_back(instruction{inner});
    EXPECT_THROW(encode_instructions({instruction{outer}}), wire_error);
}

TEST(WireV2Tests, PluggableZstdFlagRoundTrip) {
    // Mock RLE-like codec that shrinks a repeated payload to exercise FLAG_ZSTD envelope
    compression_codec mock_codec;
    mock_codec.compress = [](const uint8_t* data, size_t size) -> std::optional<std::vector<uint8_t>> {
        // Simple XOR + prefix tag mock (only shrinks for repeated 0x41 payload)
        std::vector<uint8_t> out;
        out.push_back(0xFE);
        out.push_back(size > 0 ? data[0] : 0);
        // Store actual raw bytes only if not compressible; here return small marker + last 16 bytes
        // Better: simple lossless RLE!
        out.clear();
        size_t i = 0;
        while (i < size) {
            uint8_t b = data[i];
            size_t run = 1;
            while (i + run < size && data[i + run] == b && run < 255) ++run;
            out.push_back(static_cast<uint8_t>(run));
            out.push_back(b);
            i += run;
        }
        return out;
    };
    mock_codec.decompress = [](const uint8_t* data, size_t size, size_t expected) -> std::optional<std::vector<uint8_t>> {
        std::vector<uint8_t> out;
        out.reserve(expected);
        for (size_t i = 0; i + 1 < size; i += 2) {
            out.insert(out.end(), data[i], data[i + 1]);
        }
        return out;
    };

    msg_ephemeral_delta delta;
    delta.scope_key = "room:stream";
    delta.stream_id = make_uuid(0x10);
    delta.seq = 9;
    delta.payload.assign(2048, 0x41);  // Highly compressible > 1 KiB

    encode_options eopts;
    eopts.allow_zstd = true;
    eopts.zstd_min_bytes = 1024;
    eopts.codec = &mock_codec;

    const frame original{kFlagIntern, 42, delta};
    const auto encoded = encode_frame(original, eopts);
    EXPECT_NE(encoded[1] & kFlagZstd, 0);
    EXPECT_LT(encoded.size(), 100u);

    // Without codec, decoding compressed frame throws
    EXPECT_THROW(decode_frame(encoded), wire_error);

    // With codec, round-trips losslessly
    decode_options dopts;
    dopts.codec = &mock_codec;
    const frame decoded = decode_frame(encoded, dopts);
    EXPECT_EQ(decoded.req_id, 42);
    EXPECT_EQ(decoded.flags, static_cast<uint8_t>(kFlagIntern | kFlagZstd));
    EXPECT_EQ(decoded.message, original.message);
}

TEST(WireV2Tests, FrozenGoldenHexVectors) {
    // Deterministic cross-language golden vectors shared with LatticePostgres (WireV2Codec.swift).
    const l_uuid u_obj = l_uuid::from_string("00112233-4455-6677-8899-aabbccddeeff");
    const l_uuid u_rhs = l_uuid::from_string("10203040-5060-7080-90a0-b0c0d0e0f001");
    const l_uuid u_lnk = l_uuid::from_string("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    const hlc_t h1 = pack_hlc(1735689600000ULL, 1);  // 0x01941f297c000001
    const uint32_t actor1 = 0x11223344u;

    struct GoldenCase {
        const char* name;
        frame f;
        const char* expected_hex;
    };

    // Exact frozen bytes verified against spec layout
    const std::vector<GoldenCase> cases = {
        {
            "HELLO_BEARER",
            frame{kFlagIntern, 0x01, msg_hello{
                auth_mode::bearer, "tok_abc", "dev-1", actor1,
                {0xde, 0xad, 0xbe, 0xef}, h1, kCapIntern | kCapEphemeral, "LatticeCore/4.0.0"
            }},
            "4c220101"
            "00"
            "07746f6b5f616263"
            "056465762d31"
            "44332211"
            "04deadbeef"
            "0100007c291f9401"
            "06"
            "114c617474696365436f72652f342e302e30"
        },
        {
            "HELLO_TRANSPORT_MANAGED",
            frame{kFlagIntern, 0x02, msg_hello{
                auth_mode::transport_managed, "", "dev-2", 0x55667788u,
                {0x01, 0x02}, h1, kCapIntern, "LatticeCore/4.0.0"
            }},
            "4c220102"
            "01"
            "00"
            "056465762d32"
            "88776655"
            "020102"
            "0100007c291f9401"
            "02"
            "114c617474696365436f72652f342e302e30"
        },
        {
            "HELLO_ACK",
            frame{kFlagIntern, 0x01, msg_hello_ack{
                h1, 0x99887766u, kCapIntern | kCapEphemeral, kMaxUncompressedFrameBytes,
                {{1, "Room", table_kind::model, {{1, "title"}, {2, "vec"}}}}
            }},
            "4c228101"
            "0100007c291f9401"
            "66778899"
            "06"
            "80808002"
            "01"
            "0104526f6f6d0002"
            "01057469746c65"
            "0203766563"
        },
        {
            "SUBSCRIBE",
            frame{kFlagIntern, 0x03, msg_subscribe{{{"room:42", 50}}}},
            "4c220303"
            "01"
            "07726f6f6d3a3432"
            "3200000000000000"
        },
        {
            "SUB_ACK",
            frame{kFlagIntern, 0x03, msg_sub_ack{{{"room:42", sub_status::stream, 50, ""}}}},
            "4c228203"
            "01"
            "07726f6f6d3a3432"
            "00"
            "3200000000000000"
            "00"
        },
        {
            "UPLOAD_TX_CORE_INSTRS",
            frame{kFlagIntern, 0x04, msg_upload_tx{
                7, "room:42", h1, actor1,
                {
                    instruction{instr_insert_object{
                        1, u_obj, h1, actor1,
                        {
                            {1, wire_value{std::string("Hi")}, h1, actor1},
                            {2, wire_value{float32_vec{{1.0f, -0.5f}}}, h1, actor1},
                        }
                    }},
                    instruction{instr_set_link{2, u_obj, u_rhs, 0, h1, actor1}},
                    instruction{instr_link_list_insert{3, u_lnk, u_obj, u_rhs, 0, "V", h1, actor1}},
                    instruction{instr_erase_object{1, u_rhs, h1, actor1}},
                }
            }},
            "4c220504"
            "0700000000000000"
            "07726f6f6d3a3432"
            "0100007c291f9401"
            "44332211"
            "04"
            // 0x10 InsertObject
            "1001"
            "00112233445566778899aabbccddeeff"
            "0100007c291f940144332211"
            "02"
            "01030248690100007c291f940144332211"
            "0206020000803f000000bf0100007c291f940144332211"
            // 0x13 SetLink
            "1302"
            "00112233445566778899aabbccddeeff"
            "01102030405060708090a0b0c0d0e0f001"
            "00"
            "0100007c291f940144332211"
            // 0x14 LinkListInsert
            "1403"
            "aaaaaaaabbbbccccddddeeeeeeeeeeee"
            "00112233445566778899aabbccddeeff"
            "102030405060708090a0b0c0d0e0f001"
            "00"
            "0156"
            "0100007c291f940144332211"
            // 0x12 EraseObject
            "1201"
            "102030405060708090a0b0c0d0e0f001"
            "0100007c291f940144332211"
        },
        {
            "ACK",
            frame{kFlagIntern, 0x04, msg_ack{7, "room:42", 51, h1}},
            "4c228704"
            "0700000000000000"
            "07726f6f6d3a3432"
            "3300000000000000"
            "0100007c291f9401"
        },
        {
            "NACK_CAS_CONFLICT",
            frame{kFlagIntern, 0x04, msg_nack{7, "room:42", nack_code::cas_conflict, "mismatch", 0}},
            "4c228804"
            "0700000000000000"
            "07726f6f6d3a3432"
            "02"
            "086d69736d61746368"
            "00000000"
        },
        {
            "EPHEMERAL_DELTA",
            frame{kFlagIntern, 0x00, msg_ephemeral_delta{"room:42", u_obj, 1, {'o', 'k'}}},
            "4c220700"
            "07726f6f6d3a3432"
            "00112233445566778899aabbccddeeff"
            "0100000000000000"
            "026f6b"
        },
        {
            "BOOTSTRAP_BEGIN",
            frame{kFlagIntern, 0x00, msg_bootstrap_begin{"room:42", 912, h1, 10}},
            "4c228300"
            "07726f6f6d3a3432"
            "9003000000000000"
            "0100007c291f9401"
            "0a"
        },
        {
            "BOOTSTRAP_END",
            frame{kFlagIntern, 0x00, msg_bootstrap_end{"room:42", 912}},
            "4c228500"
            "07726f6f6d3a3432"
            "9003000000000000"
        },
        {
            "STREAM_TX_EXTENDED_INSTRS",
            frame{kFlagIntern, 0x00, msg_stream_tx{
                "room:42", 52, h1, actor1,
                {
                    instruction{instr_update_columns{1, u_obj, {{1, wire_value{int64_t{-7}}, h1, actor1}}}},
                    instruction{instr_link_list_move{3, u_lnk, u_obj, "V0V", h1, actor1}},
                    instruction{instr_link_list_erase{3, u_lnk, u_obj, h1, actor1}},
                    instruction{instr_union_upsert{4, u_rhs, "ok", h1, actor1, {{1, wire_value{1.5}, h1, actor1}}}},
                    instruction{instr_geo_list_replace{5, u_obj, h1, actor1, {geo_bounds{1.0, 2.0, 3.0, 4.0}}}},
                }
            }},
            "4c228600"
            "07726f6f6d3a3432"
            "3400000000000000"
            "0100007c291f9401"
            "44332211"
            "05"
            "110100112233445566778899aabbccddeeff010101f9ffffffffffffff0100007c291f940144332211"
            "1503aaaaaaaabbbbccccddddeeeeeeeeeeee00112233445566778899aabbccddeeff035630560100007c291f940144332211"
            "1603aaaaaaaabbbbccccddddeeeeeeeeeeee00112233445566778899aabbccddeeff0100007c291f940144332211"
            "1704102030405060708090a0b0c0d0e0f001026f6b0100007c291f940144332211010102000000000000f83f0100007c291f940144332211"
            "180500112233445566778899aabbccddeeff0100007c291f94014433221101000000000000f03f000000000000004000000000000008400000000000001040"
        },
        {
            "UPLOAD_TX_SCOPE_AND_CAS",
            frame{kFlagIntern, 0x05, msg_upload_tx{
                8, "room:42", h1, actor1,
                {
                    instruction{instr_assert_condition{1, u_obj, 1, wire_value{int64_t{42}}}},
                    instruction{instr_scope_enter{
                        1, u_obj, "priv", h1, actor1,
                        {{1, wire_value{timestamp_f64{1.5}}, h1, actor1}},
                        {instruction{instr_set_link{2, u_obj, std::nullopt, 0, h1, actor1}}}
                    }},
                    instruction{instr_scope_exit{1, u_rhs, "priv", h1, actor1}},
                }
            }},
            "4c220505"
            "0800000000000000"
            "07726f6f6d3a3432"
            "0100007c291f9401"
            "44332211"
            "03"
            "1b0100112233445566778899aabbccddeeff01012a00000000000000"
            "190100112233445566778899aabbccddeeff04707269760100007c291f940144332211010107000000000000f83f0100007c291f94014433221101130200112233445566778899aabbccddeeff00000100007c291f940144332211"
            "1a01102030405060708090a0b0c0d0e0f00104707269760100007c291f940144332211"
        },
    };

    for (const auto& c : cases) {
        const auto encoded = encode_frame(c.f);
        EXPECT_EQ(to_hex(encoded), c.expected_hex) << "Golden hex mismatch for " << c.name;
        const auto decoded = decode_frame(from_hex(c.expected_hex));
        EXPECT_EQ(decoded, c.f) << "Golden decode mismatch for " << c.name;
    }
}

}  // namespace
