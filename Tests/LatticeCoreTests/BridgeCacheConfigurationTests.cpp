// sqlite-vec.h is transitively imported by the bridge on Linux; this is an executable, not an extension.
#ifndef SQLITE_CORE
#define SQLITE_CORE 1
#endif
#include "TestHelpers.hpp"
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <map>
#include <set>
#include <lattice.hpp>
#include <dynamic_object.hpp>

// Exercise the cached bridge constructor Swift uses, on Linux as well as Apple platforms.
namespace {
lattice::SchemaVector cache_schemas() {
    lattice::property_descriptor value;
    value.name = "value";
    value.type = lattice::column_type::text;
    value.kind = lattice::property_kind::primitive;
    lattice::swift_schema_entry table;
    table.table_name = "CacheConfigurationProbe";
    table.properties["value"] = value;
    return {table};
}

void cache_insert(lattice::swift_lattice& store, const lattice::SchemaVector& schemas, const std::string& value) {
    lattice::swift_dynamic_object row;
    row.table_name = schemas[0].table_name;
    row.properties = schemas[0].properties;
    row.values["value"] = value;
    lattice::dynamic_object object(row);
    store.add(object);
}
}

TEST(BridgeCacheConfiguration, ReadOnlyAndWritableOrdersKeepAccessObserversAndCloseIndependent) {
    for (bool reader_first : {false, true}) {
        for (bool close_reader_first : {false, true}) {
            SCOPED_TRACE(reader_first ? "reader-first open" : "writer-first open");
            SCOPED_TRACE(close_reader_first ? "reader-first close" : "writer-first close");
            TempDB tmp{"bridge_cache_access"};
            const auto schemas = cache_schemas();
            lattice::swift_configuration writable_config(tmp.str());
            auto& cache = lattice::detail::LatticeCache::instance();
            {
                auto seed = cache.get_or_create(writable_config, schemas);
                cache_insert(*seed, schemas, "seed");
                seed->close();
            }
            auto readonly_config = writable_config;
            readonly_config.read_only = true;
            std::shared_ptr<lattice::swift_lattice> reader, writer;
            if (reader_first) {
                reader = cache.get_or_create(readonly_config, schemas);
                writer = cache.get_or_create(writable_config, schemas);
            } else {
                writer = cache.get_or_create(writable_config, schemas);
                reader = cache.get_or_create(readonly_config, schemas);
            }
            ASSERT_NE(reader.get(), writer.get());
            EXPECT_TRUE(reader->config().read_only);
            EXPECT_FALSE(writer->config().read_only);
            std::atomic<int> reader_fires{0}, writer_fires{0};
            const auto reader_token = static_cast<lattice::lattice_db&>(*reader).add_table_observer(schemas[0].table_name,
                [&](const auto&) { ++reader_fires; });
            const auto writer_token = static_cast<lattice::lattice_db&>(*writer).add_table_observer(schemas[0].table_name,
                [&](const auto&) { ++writer_fires; });

            EXPECT_ANY_THROW(cache_insert(*reader, schemas, "forbidden"));
            ASSERT_EQ(writer->objects(schemas[0].table_name).size(), 1u);
            cache_insert(*writer, schemas, "writer-one");
            EXPECT_EQ(reader->objects(schemas[0].table_name).size(), 2u);
            // Same-path commits intentionally fan out to both instances, including read-only ones.
            // Removing one instance's observer must not remove the other instance's registration.
            EXPECT_EQ(reader_fires.load(), 1);
            EXPECT_EQ(writer_fires.load(), 1);
            reader->remove_table_observer(schemas[0].table_name, reader_token);
            EXPECT_ANY_THROW(cache_insert(*reader, schemas, "still-forbidden"));
            cache_insert(*writer, schemas, "writer-two");
            EXPECT_EQ(reader->objects(schemas[0].table_name).size(), 3u);
            EXPECT_EQ(reader_fires.load(), 1);
            EXPECT_EQ(writer_fires.load(), 2);
            writer->remove_table_observer(schemas[0].table_name, writer_token);

            if (close_reader_first) {
                reader->close();
                cache_insert(*writer, schemas, "writer-survives");
                EXPECT_EQ(writer->objects(schemas[0].table_name).size(), 4u);
                writer->close();
            } else {
                writer->close();
                EXPECT_EQ(reader->objects(schemas[0].table_name).size(), 3u);
                EXPECT_ANY_THROW(cache_insert(*reader, schemas, "closed-writer-does-not-grant-write"));
                reader->close();
            }
        }
    }
}

TEST(BridgeCacheConfiguration, AuthorityFilterAndMaintenanceSettingsNeverAlias) {
    TempDB tmp{"bridge_cache_configuration"};
    const auto schemas = cache_schemas();
    lattice::swift_configuration base(tmp.str());
    auto& cache = lattice::detail::LatticeCache::instance();
    auto original = cache.get_or_create(base, schemas);
    EXPECT_EQ(original.get(), cache.get_or_create(base, schemas).get());

    // No endpoint is configured: these are local constructor/config tests, not network authentication tests.
    std::vector<lattice::swift_configuration> variants;
    auto token_a = base; token_a.authorization_token = "fixture-authority-A"; variants.push_back(token_a);
    auto token_b = base; token_b.authorization_token = "fixture-authority-B"; variants.push_back(token_b);
    auto identity_a = base; identity_a.set_websocket_sync_identity("wss://fixture.test/sync?schema=5"); variants.push_back(identity_a);
    auto identity_b = base; identity_b.set_websocket_sync_identity("wss://fixture.test/other?schema=5"); variants.push_back(identity_b);
    auto deferred = base; deferred.sync_autostart = false; variants.push_back(deferred);
    auto observer = base; observer.sync_is_observer = true; variants.push_back(observer);
    auto busy = base; busy.busy_timeout_ms = 111; variants.push_back(busy);
    auto retention = base; retention.audit_retention_seconds = 3600; variants.push_back(retention);
    auto empty_filter = base; empty_filter.sync_filter = std::vector<lattice::sync_filter_entry>{}; variants.push_back(empty_filter);
    auto all_rows = base; all_rows.sync_filter = std::vector<lattice::sync_filter_entry>{{"CacheConfigurationProbe", std::nullopt}};
    variants.push_back(all_rows);
    auto empty_predicate = base; empty_predicate.sync_filter = std::vector<lattice::sync_filter_entry>{{"CacheConfigurationProbe", std::string{}}};
    variants.push_back(empty_predicate);
    auto selected_rows = base; selected_rows.sync_filter = std::vector<lattice::sync_filter_entry>{{"CacheConfigurationProbe", "value = 'visible'"}};
    variants.push_back(selected_rows);
    auto delay_a = base; delay_a.tuning.base_delay_seconds = 1.0000001; variants.push_back(delay_a);
    auto delay_b = base; delay_b.tuning.base_delay_seconds = 1.0000002; variants.push_back(delay_b);

    std::vector<std::shared_ptr<lattice::swift_lattice>> stores{original};
    for (const auto& config : variants) {
        auto opened = cache.get_or_create(config, schemas);
        for (const auto& previous : stores) EXPECT_NE(opened.get(), previous.get());
        EXPECT_EQ(opened.get(), cache.get_or_create(config, schemas).get());
        EXPECT_EQ(opened->config().sync_is_observer, config.sync_is_observer);
        EXPECT_EQ(opened->config().sync_autostart, config.sync_autostart);
        EXPECT_EQ(opened->config().busy_timeout_ms, config.busy_timeout_ms);
        EXPECT_EQ(opened->config().audit_retention_seconds, config.audit_retention_seconds);
        EXPECT_TRUE(opened->config().authorization_token == config.authorization_token);
        EXPECT_EQ(opened->config().websocket_sync_identity, config.get_websocket_sync_identity());
        EXPECT_EQ(opened->config().sync_filter.has_value(), config.sync_filter.has_value());
        stores.push_back(std::move(opened));
    }
    for (auto& store : stores) store->close();
}

TEST(BridgeCacheConfiguration, FilterAndIPCEncodingPreserveOptionalBoundariesAndNarrowingPolicy) {
    // Pure key evidence: no IPC socket or synchronizer is started by these cases.
    TempDB tmp{"bridge_cache_filter_delimiters"};
    lattice::swift_configuration a(tmp.str()), b(tmp.str());
    a.sync_filter = std::vector<lattice::sync_filter_entry>{{"a:b", "c"}};
    b.sync_filter = std::vector<lattice::sync_filter_entry>{{"a", "b:c"}};
    auto& cache = lattice::detail::LatticeCache::instance();
    auto first = cache.get_or_create(a, cache_schemas());
    auto second = cache.get_or_create(b, cache_schemas());
    EXPECT_NE(first.get(), second.get());
    first->close(); second->close();

    lattice::configuration::ipc_target one, two;
    one.channel = "a@b"; one.socket_path = "c";
    two.channel = "a"; two.socket_path = "b@c";
    a.ipc_targets = {one}; b.ipc_targets = {two};
    EXPECT_FALSE(lattice::detail::ipc_targets_fingerprint(a) == lattice::detail::ipc_targets_fingerprint(b));
    b.ipc_targets = a.ipc_targets;
    EXPECT_TRUE(lattice::detail::ipc_targets_fingerprint(a) == lattice::detail::ipc_targets_fingerprint(b));
    b.ipc_targets[0].narrowing_emits_removals = false;
    EXPECT_FALSE(lattice::detail::ipc_targets_fingerprint(a) == lattice::detail::ipc_targets_fingerprint(b));
    b.ipc_targets = a.ipc_targets;
    b.ipc_targets[0].sync_filter = std::vector<lattice::sync_filter_entry>{};
    EXPECT_FALSE(lattice::detail::ipc_targets_fingerprint(a) == lattice::detail::ipc_targets_fingerprint(b));
    b.ipc_targets = a.ipc_targets;
    a.ipc_targets[0].socket_path = std::nullopt;
    b.ipc_targets[0].socket_path = "";
    EXPECT_FALSE(lattice::detail::ipc_targets_fingerprint(a) == lattice::detail::ipc_targets_fingerprint(b));
}

TEST(BridgeCacheConfiguration, TuningFingerprintPreservesEveryDoubleBitAndOptionalAbsence) {
    // Pure fingerprint checks: non-finite tuning is never supplied to a running synchronizer.
    const uint64_t representations[] = {
        0x0000000000000000ULL, 0x8000000000000000ULL, // positive and negative zero
        0x3ff0000000000000ULL, 0x3ff0000000000001ULL, // adjacent finite values
        0x7ff0000000000000ULL,                       // infinity
        0x7ff8000000000001ULL, 0x7ff8000000000002ULL, // distinct quiet NaN payloads
    };
    for (bool base_delay : {true, false}) {
        lattice::configuration config;
        std::vector<std::string> fingerprints{lattice::detail::sync_tuning_fingerprint(config)};
        auto& delay = base_delay ? config.tuning.base_delay_seconds : config.tuning.max_delay_seconds;
        delay.emplace(0.0);
        for (auto bits : representations) {
            std::memcpy(&*delay, &bits, sizeof(bits));
            EXPECT_EQ(lattice::detail::cache_double_bits(*delay), bits);
            const auto fingerprint = lattice::detail::sync_tuning_fingerprint(config);
            EXPECT_EQ(fingerprint, lattice::detail::sync_tuning_fingerprint(config));
            for (const auto& previous : fingerprints) EXPECT_NE(fingerprint, previous);
            fingerprints.push_back(fingerprint);
        }
    }
}

TEST(BridgeCacheConfiguration, DeferredSyncStartsAndRestartsWithoutReplacingLocalHandle) {
    const auto previous_factory = lattice::get_network_factory();
    struct Restore { std::shared_ptr<lattice::network_factory> value;
        ~Restore() { lattice::set_network_factory(value); } } restore{previous_factory};
    auto factory = std::make_shared<lattice::mock_network_factory>();
    lattice::set_network_factory(factory);
    TempDB tmp{"deferred_sync"};
    const auto schemas = cache_schemas();
    lattice::swift_configuration config(tmp.str(), "ws://fixture.invalid/local-first", "fixture");
    config.sync_autostart = false;
    auto store = lattice::detail::LatticeCache::instance().get_or_create(config, schemas);
    auto* primary = store->db().handle();
    EXPECT_EQ(factory->last_websocket(), nullptr);
    EXPECT_FALSE(store->is_sync_agent());
    std::atomic<int> changes{0};
    auto token = static_cast<lattice::lattice_db&>(*store).add_table_observer(schemas[0].table_name,
        [&](const auto&) { ++changes; });
    cache_insert(*store, schemas, "offline-before-start");
    ASSERT_EQ(store->objects(schemas[0].table_name).size(), 1u);
    store->connect_sync();
    ASSERT_NE(factory->last_websocket(), nullptr);
    EXPECT_TRUE(store->is_sync_connected());
    store->disconnect_sync();
    EXPECT_FALSE(store->is_sync_connected());
    cache_insert(*store, schemas, "offline-after-pause");
    EXPECT_EQ(changes.load(), 2);
    store->connect_sync();
    EXPECT_TRUE(store->is_sync_connected());
    store->reconnect_sync();
    EXPECT_TRUE(store->is_sync_connected());
    EXPECT_EQ(store->db().handle(), primary);
    EXPECT_EQ(store->objects(schemas[0].table_name).size(), 2u);
    store->remove_table_observer(schemas[0].table_name, token);
    store->disconnect_sync(); // Mock does not acknowledge uploads; avoid drain at close.
    store->close();
    store->connect_sync();
    EXPECT_TRUE(store->is_closed());
    EXPECT_FALSE(store->is_sync_agent());
}

TEST(BridgeCacheConfiguration, DeferredSetupFailureReleasesOwnershipForSameHandleRetry) {
    class FailingFactory : public lattice::mock_network_factory {
    public:
        bool fail = true;
        std::unique_ptr<lattice::sync_transport> create_sync_transport() override {
            if (fail) throw std::runtime_error("fixture transport setup failure");
            return lattice::mock_network_factory::create_sync_transport();
        }
    };
    struct Restore { std::shared_ptr<lattice::network_factory> value;
        ~Restore() { lattice::set_network_factory(value); } } restore{lattice::get_network_factory()};
    auto factory = std::make_shared<FailingFactory>();
    lattice::set_network_factory(factory);
    TempDB tmp{"deferred_sync_retry"};
    lattice::swift_configuration config(tmp.str(), "ws://fixture.invalid/retry", "fixture");
    config.sync_autostart = false;
    auto store = lattice::detail::LatticeCache::instance().get_or_create(config, cache_schemas());
    cache_insert(*store, cache_schemas(), "local-survives");
    auto* primary = store->db().handle();
    EXPECT_THROW(store->connect_sync(), std::runtime_error);
    EXPECT_FALSE(store->is_sync_agent());
    EXPECT_EQ(store->objects("CacheConfigurationProbe").size(), 1u);
    factory->fail = false;
    store->connect_sync();
    EXPECT_TRUE(store->is_sync_connected());
    EXPECT_EQ(store->db().handle(), primary);
    store->disconnect_sync();
    store->close();
}

TEST(BridgeCacheConfiguration, DestroyedInstancesEvictPtrCacheAndKeyCacheWithoutLeaking) {
    TempDB tmp{"bridge_cache_ptr_reclaim"};
    const auto schemas = cache_schemas();
    auto& cache = lattice::detail::LatticeCache::instance();

    // Seed an on-disk database so read-only / dynamic / strict-admission paths succeed.
    {
        lattice::swift_configuration seed_cfg(tmp.str());
        auto seed = cache.get_or_create(seed_cfg, schemas);
        cache_insert(*seed, schemas, "seed");
        seed->close();
    }

    const size_t baseline_ptr = cache.ptr_cache_size();
    const size_t baseline_key = cache.key_cache_size();

    for (int i = 0; i < 64; ++i) {
        // 1. Uncached independent connection (Swift attaching() / independentFor:)
        {
            lattice::swift_configuration cfg(tmp.str());
            cfg.read_only = true;
            auto uncached = cache.create_uncached(cfg, schemas);
            ASSERT_EQ(cache.get_by_pointer(uncached.get()).get(), uncached.get());
        }
        // 2. Cached on-disk handle that drops out of scope
        {
            lattice::swift_configuration cfg(tmp.str());
            cfg.busy_timeout_ms = 1000 + i;
            auto cached = cache.get_or_create(cfg, schemas);
            ASSERT_EQ(cache.get_by_pointer(cached.get()).get(), cached.get());
        }
        // 3. In-memory handle
        {
            lattice::swift_configuration mem_cfg(":memory:");
            auto mem = cache.get_or_create(mem_cfg, schemas);
            ASSERT_EQ(cache.get_by_pointer(mem.get()).get(), mem.get());
        }
        // 4. Dynamic read-only handle
        {
            lattice::swift_configuration dyn_cfg(tmp.str());
            dyn_cfg.read_only = true;
            lattice::cxx_error err(std::runtime_error(""));
            auto dyn = lattice::swift_lattice_ref::create_dynamic(dyn_cfg, err);
            ASSERT_TRUE(err.msg.empty()) << err.msg;
#if LATTICE_HAS_FRT
            ASSERT_NE(dyn, nullptr);
            ASSERT_NE(cache.get_by_pointer(dyn->get()), nullptr);
            delete dyn;
#else
            ASSERT_NE(cache.get_by_pointer(dyn.get()), nullptr);
#endif
        }
    }

    EXPECT_EQ(cache.ptr_cache_size(), baseline_ptr);
    EXPECT_EQ(cache.key_cache_size(), baseline_key);
}

// Regression (4.0.2): since 4.0.1 frees destroyed swift_lattice storage, a new
// instance can be allocated at a destroyed instance's address. Identity used by
// Swift (`swift_lattice_ref::hash_value()` -> `identityHash`, which keys
// read-scope shape caches and generation coordinators) must never be recycled,
// or a fresh handle inherits a destroyed handle's cached query results.
TEST(BridgeCacheConfiguration, InstanceIdentityIsNeverReusedAfterAddressReuse) {
    TempDB tmp{"bridge_cache_identity_reuse"};
    const auto schemas = cache_schemas();
    auto& cache = lattice::detail::LatticeCache::instance();
    {
        lattice::swift_configuration seed_cfg(tmp.str());
        auto seed = cache.get_or_create(seed_cfg, schemas);
        cache_insert(*seed, schemas, "seed");
        seed->close();
    }

    std::set<uint64_t> seen_ids;
    std::map<const void*, uint64_t> destroyed_by_address;
    bool observed_address_reuse = false;
    for (int i = 0; i < 256; ++i) {
        lattice::swift_configuration cfg(tmp.str());
        cfg.read_only = true;
        auto inst = cache.create_uncached(cfg, schemas);
        const void* address = inst.get();
        const uint64_t id = inst->instance_id();
        ASSERT_NE(id, 0u);
        EXPECT_TRUE(seen_ids.insert(id).second) << "instance id " << id << " was reused";
        auto prior = destroyed_by_address.find(address);
        if (prior != destroyed_by_address.end()) {
            observed_address_reuse = true;
            EXPECT_NE(prior->second, id) << "reused address inherited a destroyed instance's identity";
        }
        destroyed_by_address[address] = id;
    }
    // Not required for correctness, but logged so the test's power is visible.
    std::cout << "[identity-reuse] observed address reuse: " << (observed_address_reuse ? "yes" : "no") << std::endl;

    // The Swift-facing ref reports the instance id, and every ref to the same
    // instance agrees.
    lattice::swift_configuration ref_cfg(tmp.str());
    auto* a = lattice::swift_lattice_ref::create(ref_cfg, schemas);
    auto* b = lattice::swift_lattice_ref::create(ref_cfg, schemas);
#if LATTICE_HAS_FRT
    ASSERT_NE(a, nullptr);
    ASSERT_NE(b, nullptr);
    EXPECT_EQ(a->hash_value(), static_cast<int64_t>(a->get()->instance_id()));
    EXPECT_EQ(a->hash_value(), b->hash_value());
    a->get()->close();
    delete a;
    delete b;
#else
    EXPECT_EQ(a.hash_value(), static_cast<int64_t>(a.get()->instance_id()));
    EXPECT_EQ(a.hash_value(), b.hash_value());
    a.get()->close();
#endif
}

// Regression (4.0.3 / 3.1.6): LatticeCache::evict() locks weak_ptrs while
// iterating key_cache_ under recursive mutex_. If another thread drops the
// last external shared_ptr to an unrelated swift_lattice during that lock
// window, dropping the temporary shared_ptr inside the loop runs
// ~swift_lattice() -> unregister_pointer() -> key_cache_.erase(remove_if...),
// shrinking key_cache_ underneath the active iterator and walking past end().
TEST(BridgeCacheConfiguration, EvictConcurrentWithDestructionDoesNotCorruptKeyCache) {
    TempDB tmp{"bridge_cache_evict_race"};
    const auto schemas = cache_schemas();
    auto& cache = lattice::detail::LatticeCache::instance();
    {
        lattice::swift_configuration seed_cfg(tmp.str());
        auto seed = cache.get_or_create(seed_cfg, schemas);
        cache_insert(*seed, schemas, "seed");
        seed->close();
    }

    const size_t baseline_ptr = cache.ptr_cache_size();
    const size_t baseline_key = cache.key_cache_size();

    std::atomic<bool> stop{false};
    std::vector<std::thread> workers;
    // Drop cached handles rapidly while evict() scans key_cache_ end-to-end.
    for (int t = 0; t < 3; ++t) {
        workers.emplace_back([&, t]() {
            for (int i = 0; i < 80; ++i) {
                lattice::swift_configuration cfg(tmp.str());
                cfg.read_only = true;
                cfg.busy_timeout_ms = 2000 + t * 1000 + i;
                auto inst = cache.get_or_create(cfg, schemas);
                ASSERT_NE(inst, nullptr);
                // Yield briefly so evict() overlaps with the last shared_ptr drop.
                if ((i & 3) == 0) std::this_thread::yield();
                inst.reset();
            }
        });
    }

    std::thread evictor([&]() {
        while (!stop.load(std::memory_order_relaxed)) {
            cache.evict(nullptr);
            std::this_thread::yield();
        }
    });

    // Also hammer concurrent open failures to verify thread-safe last_error_.
    std::vector<std::thread> failers;
    for (int t = 0; t < 2; ++t) {
        failers.emplace_back([&, t]() {
            for (int i = 0; i < 40; ++i) {
                lattice::swift_configuration bad_cfg("/nonexistent_lattice_dir_403/sub/db_" +
                                                     std::to_string(t) + "_" + std::to_string(i) + ".sqlite");
                lattice::cxx_error err(std::runtime_error(""));
                auto ref = lattice::swift_lattice_ref::create(bad_cfg, schemas, err);
                EXPECT_FALSE(err.msg.empty());
#if LATTICE_HAS_FRT
                delete ref;
#endif
            }
        });
    }

    for (auto& w : workers) w.join();
    stop.store(true, std::memory_order_relaxed);
    evictor.join();
    for (auto& f : failers) f.join();

    EXPECT_EQ(cache.ptr_cache_size(), baseline_ptr);
    EXPECT_EQ(cache.key_cache_size(), baseline_key);
}

// Regression (4.0.4 / 3.1.7): lattice_db constructors called
// instance_registry::register_instance(path, this, guard_) BEFORE
// setup_cross_process_notifier() (which queries AuditLog and throws db_error
// on an uninitialized/empty file opened read_only) and start_audit_maintenance().
// Because C++ does not run ~lattice_db() when a constructor throws, the freed
// `this` stayed in instance_registry forever with guard_->alive == true. The
// next writer commit on that path then walked for_each_alive() and called
// pthread_mutex_lock(&invalidation_hooks_mutex_) on freed/reallocated heap
// memory, simultaneously deadlocking the writer and corrupting the heap.
TEST(BridgeCacheConfiguration, FailedReadOnlyOpenOnUninitializedFileDoesNotLeakInstanceRegistry) {
    TempDB tmp{"bridge_failed_ro_open_uaf"};
    const auto schemas = cache_schemas();
    // Create a 0-byte file on disk (as happens right after a concurrent writer's
    // sqlite3_open_v2 before ensure_tables() commits AuditLog).
    {
        std::FILE* f = std::fopen(tmp.str().c_str(), "wb");
        ASSERT_NE(f, nullptr);
        std::fclose(f);
    }

    const int64_t alive_before = lattice::lattice_db::alive_count().load(std::memory_order_relaxed);

    for (int i = 0; i < 8; ++i) {
        lattice::configuration core_ro(tmp.str());
        core_ro.read_only = true;
        core_ro.busy_timeout_ms = 500;
        EXPECT_THROW((lattice::lattice_db(core_ro)), lattice::db_error);

        lattice::swift_configuration ro_cfg(tmp.str());
        ro_cfg.read_only = true;
        ro_cfg.busy_timeout_ms = 500;
        lattice::cxx_error err(std::runtime_error(""));
        auto ref = lattice::swift_lattice_ref::create(ro_cfg, schemas, err);
        EXPECT_FALSE(err.msg.empty());
#if LATTICE_HAS_FRT
        delete ref;
#endif
    }

    // Overwrite recently freed heap slots with non-zero bytes so any dangling
    // lattice_db* in instance_registry hits garbage at invalidation_hooks_mutex_.
    std::vector<std::vector<uint8_t>> poison;
    poison.reserve(32);
    for (int i = 0; i < 32; ++i) {
        poison.emplace_back(sizeof(lattice::swift_lattice), 0xA5);
    }

    int zombie_entries = 0;
    lattice::instance_registry::instance().for_each_alive(
        tmp.str(), [&](lattice::lattice_db*) { ++zombie_entries; });
    EXPECT_EQ(zombie_entries, 0) << "failed constructor leaked dangling lattice_db* into instance_registry";
    EXPECT_EQ(lattice::lattice_db::alive_count().load(std::memory_order_relaxed), alive_before)
        << "failed constructor leaked alive_count()";

    // Opening a real writer on the same path and committing must not touch freed
    // memory or deadlock in fire_invalidation_hooks_local().
    if (zombie_entries == 0) {
        auto& cache = lattice::detail::LatticeCache::instance();
        lattice::swift_configuration rw_cfg(tmp.str());
        auto writer = cache.get_or_create(rw_cfg, schemas);
        ASSERT_NE(writer, nullptr);
        cache_insert(*writer, schemas, "after_failed_ro");
        writer->close();
    }
}

TEST(BridgeCacheConfiguration, ConcurrentReadOnlyProbeDuringInitialWriteOpenDoesNotLeakOrCorrupt) {
    const auto schemas = cache_schemas();
    auto& cache = lattice::detail::LatticeCache::instance();
    const int64_t alive_before = lattice::lattice_db::alive_count().load(std::memory_order_relaxed);

    for (int round = 0; round < 16; ++round) {
        TempDB tmp{"bridge_concurrent_ro_probe_" + std::to_string(round)};
        std::atomic<bool> writer_done{false};

        std::thread reader([&]() {
            while (!writer_done.load(std::memory_order_acquire)) {
                if (std::filesystem::exists(tmp.str())) {
                    lattice::swift_configuration ro_cfg(tmp.str());
                    ro_cfg.read_only = true;
                    ro_cfg.busy_timeout_ms = 500;
                    lattice::cxx_error err(std::runtime_error(""));
                    auto ref = lattice::swift_lattice_ref::create(ro_cfg, schemas, err);
#if LATTICE_HAS_FRT
                    delete ref;
#endif
                }
                std::this_thread::yield();
            }
        });

        {
            struct JoinGuard {
                std::atomic<bool>& done;
                std::thread& t;
                ~JoinGuard() {
                    done.store(true, std::memory_order_release);
                    if (t.joinable()) t.join();
                }
            } join_guard{writer_done, reader};

            lattice::swift_configuration rw_cfg(tmp.str());
            rw_cfg.busy_timeout_ms = 2000;
            std::shared_ptr<lattice::swift_lattice> writer;
            // A concurrent read-only open on a 0-byte file can transiently fail
            // SQLite's initial `PRAGMA journal_mode = WAL` with SQLITE_IOERR/BUSY
            // (which also exercises ctor rollback on the writer side). Retry until
            // WAL bootstrap settles.
            for (int attempt = 0; attempt < 20 && !writer; ++attempt) {
                try {
                    writer = cache.get_or_create(rw_cfg, schemas);
                } catch (const lattice::db_error&) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            ASSERT_NE(writer, nullptr);
            cache_insert(*writer, schemas, "hello_" + std::to_string(round));
            writer_done.store(true, std::memory_order_release);
            reader.join();
            writer->close();
        }

        int leaked = 0;
        lattice::instance_registry::instance().for_each_alive(
            tmp.str(), [&](lattice::lattice_db*) { ++leaked; });
        EXPECT_EQ(leaked, 0) << "round " << round << " leaked instance_registry entry";
    }

    EXPECT_EQ(lattice::lattice_db::alive_count().load(std::memory_order_relaxed), alive_before);
}
