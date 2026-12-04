#include "lattice/schema.hpp"
#include <algorithm>
#include <cmath>
#include <cstdio>

namespace lattice {

schema_registry& schema_registry::instance() {
    static schema_registry registry;
    return registry;
}

void schema_registry::register_model(const std::type_info& type, model_schema schema) {
    type_to_table_[type.name()] = schema.table_name;
    schemas_by_name_[schema.table_name] = std::move(schema);
}

const model_schema* schema_registry::get_schema(const std::type_info& type) const {
    auto it = type_to_table_.find(type.name());
    if (it == type_to_table_.end()) {
        return nullptr;
    }
    return get_schema(it->second);
}

const model_schema* schema_registry::get_schema(const std::string& table_name) const {
    auto it = schemas_by_name_.find(table_name);
    if (it == schemas_by_name_.end()) {
        return nullptr;
    }
    return &it->second;
}

std::vector<const model_schema*> schema_registry::all_schemas() const {
    std::vector<const model_schema*> result;
    result.reserve(schemas_by_name_.size());
    for (const auto& [_, schema] : schemas_by_name_) {
        result.push_back(&schema);
    }
    return result;
}

namespace {

std::string encode_seed_value(const column_value_t& val) {
    return std::visit([](const auto& v) -> std::string {
        using T = std::decay_t<decltype(v)>;
        if constexpr (std::is_same_v<T, std::nullptr_t>) {
            return "N:";
        } else if constexpr (std::is_same_v<T, int64_t>) {
            return "I:" + std::to_string(v);
        } else if constexpr (std::is_same_v<T, double>) {
            const double normalized = (v == 0.0) ? 0.0 : v;
            char buf[64];
            std::snprintf(buf, sizeof(buf), "%.17g", normalized);
            return std::string("R:") + buf;
        } else if constexpr (std::is_same_v<T, std::string>) {
            return "T:" + std::to_string(v.size()) + ":" + v;
        } else {
            static constexpr char kHex[] = "0123456789abcdef";
            std::string out = "B:" + std::to_string(v.size()) + ":";
            out.reserve(out.size() + v.size() * 2);
            for (uint8_t byte : v) {
                out.push_back(kHex[(byte >> 4) & 0x0F]);
                out.push_back(kHex[byte & 0x0F]);
            }
            return out;
        }
    }, val);
}

} // namespace

std::string deterministic_upsert_global_id(
    const std::string& scope_key,
    const std::string& table_name,
    const std::vector<std::pair<std::string, column_value_t>>& unique_tuple) {
    const std::string effective_scope = scope_key.empty() ? std::string(kDefaultScopeKey) : scope_key;

    std::vector<std::pair<std::string, column_value_t>> sorted;
    sorted.reserve(unique_tuple.size());
    for (const auto& entry : unique_tuple) {
        if (entry.first == "scopeKey") continue;
        sorted.push_back(entry);
    }
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });

    std::string seed;
    if (effective_scope != kDefaultScopeKey) {
        seed.reserve(effective_scope.size() + 1 + table_name.size() + sorted.size() * 32);
        seed += effective_scope;
        seed.push_back('\x1e');
    } else {
        seed.reserve(table_name.size() + sorted.size() * 32);
    }
    seed += table_name;
    for (const auto& [col, val] : sorted) {
        seed.push_back('\x1f');
        seed += col;
        seed.push_back('=');
        seed += encode_seed_value(val);
    }

    return uuid_t::v5(uuid_t(uuid_t::upsert_namespace_bytes()), seed).to_string();
}

std::vector<std::string> normalize_scoped_conflict_columns(
    const std::vector<std::string>& conflict_columns) {
    if (conflict_columns.empty()) return {};
    if (conflict_columns.size() == 1 &&
        (conflict_columns[0] == "globalId" || conflict_columns[0] == "id")) {
        return conflict_columns;
    }
    for (const auto& col : conflict_columns) {
        if (col == "scopeKey") return conflict_columns;
    }
    std::vector<std::string> scoped;
    scoped.reserve(conflict_columns.size() + 1);
    scoped.emplace_back("scopeKey");
    scoped.insert(scoped.end(), conflict_columns.begin(), conflict_columns.end());
    return scoped;
}

std::string format_backfill_ord(int64_t rank) {
    if (rank < 0) rank = 0;
    char buf[32];
    // Trailing 'V' (base-62 midpoint) guarantees the key never ends in '0',
    // satisfying canonical fractional_index::is_valid_key for midpoint splits
    // even at ranks 10, 20, 100, ...
    std::snprintf(buf, sizeof(buf), "a%010lldV", static_cast<long long>(rank));
    return std::string(buf);
}

std::string next_ord_key(const std::string& current_max_ord) {
    if (current_max_ord.empty()) {
        return format_backfill_ord(1);
    }
    // Fast path for the canonical backfill shape `a0000000001V`..`a9999999998V`.
    if (current_max_ord.size() == 12 && current_max_ord[0] == 'a' && current_max_ord[11] == 'V') {
        bool all_digits = true;
        int64_t value = 0;
        for (size_t i = 1; i < 11; ++i) {
            const char c = current_max_ord[i];
            if (c < '0' || c > '9') {
                all_digits = false;
                break;
            }
            value = value * 10 + (c - '0');
        }
        if (all_digits && value < 9999999999LL) {
            return format_backfill_ord(value + 1);
        }
    }
    // General ASCII COLLATE BINARY / "C" successor in the base-62 alphabet `0-9A-Za-z`,
    // never emitting a trailing '0' so fractional_index::midpoint always succeeds.
    static constexpr std::string_view kAlphabet =
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    std::string next = current_max_ord;
    const unsigned char last = static_cast<unsigned char>(next.back());
    for (char candidate : kAlphabet) {
        if (candidate != '0' && static_cast<unsigned char>(candidate) > last) {
            next.back() = candidate;
            return next;
        }
    }
    // Last character is >= 'z': extending with 'V' is strictly greater in COLLATE BINARY / "C"
    // and leaves ample headroom on both sides for subsequent midpoint splits.
    next.push_back('V');
    return next;
}

std::string sql_escape_string_literal(std::string_view value) {
    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('\'');
    for (char c : value) {
        if (c == '\'') out.push_back('\'');
        out.push_back(c);
    }
    out.push_back('\'');
    return out;
}

std::string sql_scope_predicate(std::string_view scope_key,
                                std::string_view table_qualifier) {
    std::string out;
    if (!table_qualifier.empty()) {
        out.append(table_qualifier);
        out.push_back('.');
    }
    out += "scopeKey = ";
    out += sql_escape_string_literal(scope_key.empty() ? std::string_view(kDefaultScopeKey) : scope_key);
    return out;
}

std::string combine_sql_predicates(const std::string& lhs, const std::string& rhs) {
    if (lhs.empty()) return rhs;
    if (rhs.empty()) return lhs;
    return "(" + lhs + ") AND (" + rhs + ")";
}

} // namespace lattice
