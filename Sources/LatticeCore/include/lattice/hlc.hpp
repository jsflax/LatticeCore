#pragma once

#ifdef __cplusplus

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace lattice {

// ============================================================================
// Packed 64-bit Hybrid Logical Clock (HLC)
// ============================================================================
//
// Layout: hlc_t = (unix_ms_48b << 16) | logical_16b
//
// Bit 63 is kept 0 (physical_ms clamped to 47 bits, valid through year 6429 AD)
// so unsigned uint64_t and signed SQLite INTEGER / PostgreSQL BIGINT have
// identical numeric ordering.
//
// Total deterministic tie-breaking across peers uses (hlc_t raw, uint32_t actor_hash).

using hlc_t = uint64_t;

inline constexpr unsigned kHlcLogicalBits = 16;
inline constexpr uint64_t kHlcLogicalMask = 0xFFFFULL;
inline constexpr uint64_t kHlcMaxLogical = 0xFFFFULL;
// 47-bit physical ms cap guarantees bit 63 == 0 for signed 64-bit SQL compatibility.
inline constexpr uint64_t kHlcMaxPhysicalMs = (uint64_t{1} << 47) - 1;
// Maximum tolerated remote future clock skew (+5 minutes = +300,000 ms).
inline constexpr int64_t kHlcMaxFutureDriftMs = 300'000;

constexpr hlc_t pack_hlc(uint64_t physical_ms, uint16_t logical) noexcept {
    const uint64_t clamped_ms = physical_ms > kHlcMaxPhysicalMs ? kHlcMaxPhysicalMs : physical_ms;
    return (clamped_ms << kHlcLogicalBits) | static_cast<uint64_t>(logical);
}

constexpr uint64_t hlc_physical_ms(hlc_t raw) noexcept {
    return (raw >> kHlcLogicalBits) & kHlcMaxPhysicalMs;
}

constexpr uint16_t hlc_logical(hlc_t raw) noexcept {
    return static_cast<uint16_t>(raw & kHlcLogicalMask);
}

/// Deterministic 32-bit FNV-1a actor hash from a peer/client identifier string.
constexpr uint32_t hlc_actor_hash(std::string_view actor_id) noexcept {
    uint32_t hash = 2166136261u;
    for (unsigned char c : actor_id) {
        hash ^= static_cast<uint32_t>(c);
        hash *= 16777619u;
    }
    return hash;
}

/// Total-ordered HLC stamp pairing packed 64-bit HLC with 32-bit actor hash.
struct hlc_stamp {
    hlc_t raw = 0;
    uint32_t actor_hash = 0;

    constexpr bool is_zero() const noexcept { return raw == 0 && actor_hash == 0; }
    constexpr uint64_t physical_ms() const noexcept { return hlc_physical_ms(raw); }
    constexpr uint16_t logical() const noexcept { return hlc_logical(raw); }

    constexpr bool operator==(const hlc_stamp& o) const noexcept {
        return raw == o.raw && actor_hash == o.actor_hash;
    }
    constexpr bool operator!=(const hlc_stamp& o) const noexcept { return !(*this == o); }
    constexpr bool operator<(const hlc_stamp& o) const noexcept {
        return raw < o.raw || (raw == o.raw && actor_hash < o.actor_hash);
    }
    constexpr bool operator<=(const hlc_stamp& o) const noexcept { return !(o < *this); }
    constexpr bool operator>(const hlc_stamp& o) const noexcept { return o < *this; }
    constexpr bool operator>=(const hlc_stamp& o) const noexcept { return !(*this < o); }
};

/// Monotonic Hybrid Logical Clock with +300,000 ms remote future drift clamp.
/// Thread-safe; accepts an optional wall-clock source (unix ms) for deterministic testing.
class hlc_clock {
public:
    using wall_clock_fn = std::function<int64_t()>;

    explicit hlc_clock(uint32_t actor_hash = 0, wall_clock_fn wall_clock = {})
        : actor_hash_(actor_hash)
        , wall_clock_(wall_clock ? std::move(wall_clock) : default_wall_clock) {}

    explicit hlc_clock(std::string_view actor_id, wall_clock_fn wall_clock = {})
        : hlc_clock(hlc_actor_hash(actor_id), std::move(wall_clock)) {}

    /// Advance the clock for a local mutation. Strictly monotonic: every call
    /// returns a stamp strictly greater than all previous stamps from this clock.
    hlc_stamp tick_local() {
        std::lock_guard<std::mutex> lock(mutex_);
        const uint64_t pt = current_physical_ms_locked();
        const uint64_t last_pt = hlc_physical_ms(last_raw_);
        const uint16_t last_l = hlc_logical(last_raw_);

        uint64_t next_pt = pt;
        uint16_t next_l = 0;

        if (pt > last_pt) {
            next_pt = pt;
            next_l = 0;
        } else {
            next_pt = last_pt;
            if (last_l == kHlcMaxLogical) {
                if (next_pt < kHlcMaxPhysicalMs) {
                    ++next_pt;
                    next_l = 0;
                } else {
                    next_l = static_cast<uint16_t>(kHlcMaxLogical);
                }
            } else {
                next_l = static_cast<uint16_t>(last_l + 1);
            }
        }

        last_raw_ = pack_hlc(next_pt, next_l);
        return hlc_stamp{last_raw_, actor_hash_};
    }

    /// Observe a remote HLC and advance local clock monotonically while clamping
    /// remote physical time to at most (local_wall_ms + kHlcMaxFutureDriftMs).
    /// Sets *clamped_out = true if the remote timestamp exceeded the future drift cap.
    hlc_stamp observe_remote(hlc_t remote_raw, bool* clamped_out = nullptr) {
        std::lock_guard<std::mutex> lock(mutex_);
        const uint64_t pt = current_physical_ms_locked();
        const uint64_t last_pt = hlc_physical_ms(last_raw_);
        const uint16_t last_l = hlc_logical(last_raw_);

        // Extract unmasked 48-bit physical ms so a corrupted/malicious HLC with
        // bit 63 set cannot wrap past the +300,000 ms future drift clamp.
        uint64_t remote_pt = remote_raw >> kHlcLogicalBits;
        uint16_t remote_l = hlc_logical(remote_raw);

        const uint64_t max_allowed_pt = (pt <= kHlcMaxPhysicalMs - static_cast<uint64_t>(kHlcMaxFutureDriftMs))
            ? (pt + static_cast<uint64_t>(kHlcMaxFutureDriftMs))
            : kHlcMaxPhysicalMs;

        bool clamped = false;
        if (remote_pt > max_allowed_pt) {
            remote_pt = max_allowed_pt;
            remote_l = 0;
            clamped = true;
        }
        if (clamped_out) {
            *clamped_out = clamped;
        }

        const uint64_t max_pt = std::max({pt, last_pt, remote_pt});
        uint64_t next_pt = max_pt;
        uint16_t next_l = 0;

        auto increment_or_carry = [&](uint16_t base_l) {
            if (base_l == kHlcMaxLogical) {
                if (next_pt < kHlcMaxPhysicalMs) {
                    ++next_pt;
                    next_l = 0;
                } else {
                    next_l = static_cast<uint16_t>(kHlcMaxLogical);
                }
            } else {
                next_l = static_cast<uint16_t>(base_l + 1);
            }
        };

        if (max_pt == last_pt && max_pt == remote_pt) {
            increment_or_carry(std::max(last_l, remote_l));
        } else if (max_pt == last_pt) {
            increment_or_carry(last_l);
        } else if (max_pt == remote_pt) {
            increment_or_carry(remote_l);
        } else {
            // max_pt == pt strictly greater than both last_pt and remote_pt
            next_l = 0;
        }

        last_raw_ = pack_hlc(next_pt, next_l);
        return hlc_stamp{last_raw_, actor_hash_};
    }

    /// Restore clock floor from persisted local database HLC without regressing.
    /// Clamps any corrupted persisted HLC with bit 63 set to kHlcMaxPhysicalMs.
    void restore_floor(hlc_t persisted_raw) {
        std::lock_guard<std::mutex> lock(mutex_);
        const hlc_t sanitized = pack_hlc(persisted_raw >> kHlcLogicalBits,
                                         hlc_logical(persisted_raw));
        if (sanitized > last_raw_) {
            last_raw_ = sanitized;
        }
    }

    hlc_t now_raw() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return last_raw_;
    }

    hlc_stamp now_stamp() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return hlc_stamp{last_raw_, actor_hash_};
    }

    uint32_t actor_hash() const noexcept { return actor_hash_; }

    static int64_t default_wall_clock() {
        const auto now = std::chrono::system_clock::now().time_since_epoch();
        return std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
    }

private:
    uint64_t current_physical_ms_locked() const {
        const int64_t ms = wall_clock_();
        if (ms <= 0) return 0;
        const uint64_t u = static_cast<uint64_t>(ms);
        return u > kHlcMaxPhysicalMs ? kHlcMaxPhysicalMs : u;
    }

    mutable std::mutex mutex_;
    hlc_t last_raw_ = 0;
    uint32_t actor_hash_ = 0;
    wall_clock_fn wall_clock_;
};

// ============================================================================
// Lexicographic Fractional-Index Key Generator (ASCII COLLATE "C")
// ============================================================================
//
// Generates compact ASCII keys strictly ordered under bytewise `COLLATE "C"` /
// SQLite `BINARY` collation, suitable for LinkList `ord` columns.
//
// Alphabet: 62 strictly ascending ASCII characters:
//   '0'-'9' (48..57), 'A'-'Z' (65..90), 'a'-'z' (97..122).
//
// Canonical invariant: generated keys are non-empty and never end with '0'
// (the smallest alphabet character), ensuring there is ALWAYS a valid key
// strictly between any two canonical keys a < b.

namespace fractional_index {

inline constexpr std::string_view kAlphabet =
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
inline constexpr int kBase = 62;

inline int char_to_digit(char c) noexcept {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'A' && c <= 'Z') return 10 + (c - 'A');
    if (c >= 'a' && c <= 'z') return 36 + (c - 'a');
    return -1;
}

inline char digit_to_char(int d) {
    if (d < 0 || d >= kBase) {
        throw std::invalid_argument("fractional_index digit out of range");
    }
    return kAlphabet[static_cast<size_t>(d)];
}

inline bool is_valid_key(std::string_view key) noexcept {
    if (key.empty() || key.back() == '0') return false;
    for (char c : key) {
        if (char_to_digit(c) < 0) return false;
    }
    return true;
}

/// Generate a canonical fractional-index key strictly between `a` and `b`
/// under ASCII `COLLATE "C"` order:
///   - `a.empty()` means lower bound (before the first element).
///   - `b.empty()` means upper bound (after the last element).
///   - When both are non-empty, requires `a < b` and canonical `b` (no trailing '0').
inline std::string midpoint(std::string_view a, std::string_view b) {
    if (!a.empty()) {
        for (char c : a) {
            if (char_to_digit(c) < 0) {
                throw std::invalid_argument("fractional_index::midpoint: invalid character in lower bound");
            }
        }
    }
    if (!b.empty()) {
        for (char c : b) {
            if (char_to_digit(c) < 0) {
                throw std::invalid_argument("fractional_index::midpoint: invalid character in upper bound");
            }
        }
        if (b.back() == '0') {
            throw std::invalid_argument("fractional_index::midpoint: upper bound must not end with '0'");
        }
    }
    if (!a.empty() && !b.empty() && !(a < b)) {
        throw std::invalid_argument("fractional_index::midpoint: lower bound must be strictly less than upper bound");
    }

    std::string result;
    result.reserve(std::max(a.size(), b.size()) + 2);

    size_t i = 0;
    bool b_unbounded = b.empty();

    while (true) {
        const int da = (i < a.size()) ? char_to_digit(a[i]) : 0;
        const int db = b_unbounded ? kBase : ((i < b.size()) ? char_to_digit(b[i]) : 0);

        if (da == db) {
            result.push_back(digit_to_char(da));
            ++i;
            continue;
        }

        if (db - da > 1) {
            const int mid = (da + db) / 2;  // strictly in (da, db), so mid >= 1 (never '0')
            result.push_back(digit_to_char(mid));
            return result;
        }

        // db - da == 1: keep da (strictly below b at index i), so for all
        // subsequent positions b is effectively unbounded (virtual digit kBase).
        result.push_back(digit_to_char(da));
        b_unbounded = true;
        ++i;
    }
}

/// Generate a key strictly between `a` and `b` with a deterministic non-zero
/// actor-derived suffix so concurrent peers inserting into the same gap get
/// distinct keys while still strictly respecting `a < key < b`.
inline std::string midpoint_for_actor(std::string_view a, std::string_view b, uint32_t actor_hash) {
    std::string base = midpoint(a, b);
    // Appending any non-'0' suffix preserves `a < base < base + suffix < b`
    // because `base` already differs from `b` at or before `base.size() - 1`
    // with `base[k] < b[k]`, and `a < base` already holds before the suffix.
    // Wait: verify `base < b`: if `base` is shorter than or equal to `b`, the
    // last character of `base` was chosen strictly < `db` (where either
    // `db == b[k]` or `b` was already exceeded earlier when `da < db`!).
    // Therefore `base + suffix < b` ALWAYS holds, and `a < base < base + suffix`
    // ALWAYS holds!
    // Use 2 base-61 chars (digits 1..61, never '0') for 3,721 distinct suffixes.
    constexpr int kNonZeroBase = kBase - 1;  // 61
    const int d1 = 1 + static_cast<int>(actor_hash % static_cast<uint32_t>(kNonZeroBase));
    const int d2 = 1 + static_cast<int>((actor_hash / static_cast<uint32_t>(kNonZeroBase)) %
                                        static_cast<uint32_t>(kNonZeroBase));
    base.push_back(digit_to_char(d1));
    base.push_back(digit_to_char(d2));
    return base;
}

/// Generate `count` strictly increasing balanced keys between `a` and `b`
/// using recursive bisection (keeps key length O(log count) for bulk backfill).
inline std::vector<std::string> generate_n_between(std::string_view a,
                                                   std::string_view b,
                                                   size_t count) {
    std::vector<std::string> out;
    if (count == 0) return out;
    out.resize(count);

    std::function<void(size_t, size_t, std::string_view, std::string_view)> fill =
        [&](size_t lo, size_t hi, std::string_view left, std::string_view right) {
            if (lo >= hi) return;
            const size_t mid = lo + (hi - lo) / 2;
            out[mid] = midpoint(left, right);
            fill(lo, mid, left, out[mid]);
            fill(mid + 1, hi, out[mid], right);
        };

    fill(0, count, a, b);
    return out;
}

}  // namespace fractional_index

}  // namespace lattice

#endif  // __cplusplus
