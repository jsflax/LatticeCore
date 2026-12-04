cmake_minimum_required(VERSION 3.16)
project(LatticeCore VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# For Android, we need to bundle SQLite3
if(ANDROID)
    include(FetchContent)
    FetchContent_Declare(
        sqlite3
        URL https://www.sqlite.org/2024/sqlite-amalgamation-3450000.zip
        URL_HASH SHA256=bde30d13ebdf84926ddd5e8b6df145be03a577a48fd075a087a5dd815bcdf740
    )
    FetchContent_MakeAvailable(sqlite3)

    # Create SQLite3 library from amalgamation
    add_library(sqlite3_bundled STATIC ${sqlite3_SOURCE_DIR}/sqlite3.c)
    target_include_directories(sqlite3_bundled PUBLIC ${sqlite3_SOURCE_DIR})
    target_compile_definitions(sqlite3_bundled PRIVATE
        SQLITE_ENABLE_FTS5
        SQLITE_ENABLE_JSON1
        SQLITE_ENABLE_RTREE
    )
    # SQLITE_CORE must be PUBLIC so all consumers (including SqliteVec) use sqlite3.h not sqlite3ext.h
    target_compile_definitions(sqlite3_bundled PUBLIC SQLITE_CORE)

    # Create alias to match FindSQLite3 target name
    add_library(SQLite::SQLite3 ALIAS sqlite3_bundled)
else()
    # Find system SQLite3
    find_package(SQLite3 REQUIRED)
endif()

# =============================================================================
# SqliteVec - SQLite vector extension (C library)
# =============================================================================
add_library(SqliteVec STATIC
    Sources/SqliteVec/src/sqlite-vec.c
)
target_include_directories(SqliteVec PUBLIC
    Sources/SqliteVec/include
    PRIVATE Sources/SqliteVec/src
)
target_compile_definitions(SqliteVec PRIVATE
    SQLITE_CORE
    SQLITE_VEC_STATIC
    SQLITE_VEC_EXPERIMENTAL_IVF_ENABLE
)
# Enable NEON on ARM — Clang only: sqlite-vec's NEON kernels rely on Clang's
# lax int8x16_t/uint8x16_t conversions and do not compile under GCC's strict
# intrinsic signatures (seen on aarch64 Linux). The SwiftPM build always uses
# Clang; keep the CMake path aligned rather than forking behavior.
if(CMAKE_SYSTEM_PROCESSOR MATCHES "arm64|aarch64"
   AND CMAKE_C_COMPILER_ID MATCHES "Clang")
    target_compile_definitions(SqliteVec PRIVATE SQLITE_VEC_ENABLE_NEON)
endif()
target_link_libraries(SqliteVec PRIVATE SQLite::SQLite3)

# =============================================================================
# LatticeCore - Core C++ ORM implementation
# =============================================================================
add_library(LatticeCore STATIC
    Sources/LatticeCore/src/db.cpp
    Sources/LatticeCore/src/schema.cpp
    Sources/LatticeCore/src/scheduler.cpp
    Sources/LatticeCore/src/sync.cpp
    Sources/LatticeCore/src/wire_v2.cpp
    Sources/LatticeCore/src/sync_v2.cpp
    Sources/LatticeCore/src/network.cpp
    Sources/LatticeCore/src/ipc.cpp
    Sources/LatticeCore/src/lattice.cpp
    Sources/LatticeCore/src/cross_process_notifier_darwin.cpp
    Sources/LatticeCore/src/cross_process_notifier_linux.cpp
    Sources/LatticeCore/src/cross_process_notifier_noop.cpp
)
target_include_directories(LatticeCore PUBLIC
    Sources/LatticeCore/include
)
# Parity with Package.swift's LatticeCore cxxSettings: without SQLITE_CORE,
# sqlite-vec.h (included by db.cpp) switches to sqlite3ext.h extension mode
# and every sqlite3_* call expands to the undefined sqlite3_api thunk table
# (bites on Linux, where libsqlite3-dev ships sqlite3ext.h).
target_compile_definitions(LatticeCore PRIVATE SQLITE_CORE)
target_link_libraries(LatticeCore PUBLIC
    SqliteVec
    SQLite::SQLite3
)

# =============================================================================
# LatticeSwiftCppBridge - Bridge layer (used by CAPI, despite "Swift" name)
# =============================================================================
add_library(LatticeSwiftCppBridge STATIC
    Sources/LatticeSwiftCppBridge/src/lattice.cpp
    Sources/LatticeSwiftCppBridge/src/dynamic_object.cpp
    Sources/LatticeSwiftCppBridge/src/managed_object.cpp
    Sources/LatticeSwiftCppBridge/src/unmanaged_object.cpp
    Sources/LatticeSwiftCppBridge/src/list.cpp
)
target_include_directories(LatticeSwiftCppBridge PUBLIC
    Sources/LatticeSwiftCppBridge/include
)
target_link_libraries(LatticeSwiftCppBridge PUBLIC LatticeCore)

# For non-Apple platforms, we need to stub out Swift bridging macros
if(NOT APPLE)
    target_compile_definitions(LatticeSwiftCppBridge PUBLIC
        "SWIFT_SHARED_REFERENCE(retain,release)="
        "SWIFT_UNSAFE_REFERENCE="
        "SWIFT_CONFORMS_TO_PROTOCOL(x)="
        "SWIFT_NAME(x)="
        "SWIFT_COMPUTED_PROPERTY="
        "SWIFT_RETURNS_INDEPENDENT_VALUE="
    )
endif()

# =============================================================================
# LatticeCAPI - C API shared library (main output for Python/other bindings)
# =============================================================================
add_library(LatticeCAPI SHARED
    Sources/LatticeCAPI/src/lattice.cpp
)
target_include_directories(LatticeCAPI PUBLIC
    Sources/LatticeCAPI/include
)
target_link_libraries(LatticeCAPI PRIVATE LatticeSwiftCppBridge)
# Disable Objective-C blocks in C API to use standard C function pointer callbacks
# (blocks are Apple-only and not compatible with ctypes/JNI callers)
# Note: -fno-blocks removed; using observer_ctx approach in lattice.cpp instead

# Set output name and properties
set_target_properties(LatticeCAPI PROPERTIES
    OUTPUT_NAME "LatticeCAPI"
    VERSION ${PROJECT_VERSION}
    SOVERSION 0
)

# Default-hidden visibility (docs/CAPI-STABILITY.md rule 8): only the
# LATTICE_EXPORT-annotated C surface leaves the shared library. Applied to the
# static libs it absorbs too — their default-visibility symbols would
# otherwise re-export through the .so.
set(_lattice_hidden_targets LatticeCore LatticeSwiftCppBridge LatticeCAPI SqliteVec)
if(TARGET sqlite3_bundled)
    list(APPEND _lattice_hidden_targets sqlite3_bundled)
endif()
foreach(tgt ${_lattice_hidden_targets})
    set_target_properties(${tgt} PROPERTIES
        C_VISIBILITY_PRESET hidden
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN ON
    )
endforeach()

# On macOS, set install name for proper dylib loading
if(APPLE)
    set_target_properties(LatticeCAPI PROPERTIES
        INSTALL_RPATH "@loader_path"
        BUILD_WITH_INSTALL_RPATH TRUE
    )
endif()

# =============================================================================
# Installation
# =============================================================================
install(TARGETS LatticeCAPI
    LIBRARY DESTINATION lib
    ARCHIVE DESTINATION lib
    RUNTIME DESTINATION bin  # For Windows DLLs
)
install(FILES Sources/LatticeCAPI/include/lattice.h
    DESTINATION include
)

# =============================================================================
# GoogleTest (vendored)
# =============================================================================
enable_testing()

add_library(gtest STATIC Sources/GoogleTest/src/gtest-all.cc)
target_include_directories(gtest PUBLIC Sources/GoogleTest/include)
target_include_directories(gtest PRIVATE Sources/GoogleTest)
target_link_libraries(gtest PRIVATE pthread)

add_library(gtest_main STATIC Sources/GoogleTest/src/gtest_main.cc)
target_link_libraries(gtest_main PUBLIC gtest)

# =============================================================================
# LatticeTests - GoogleTest-based test suite
# =============================================================================
add_executable(LatticeCoreTests
    Tests/LatticeCoreTests/Vec0Tests.cpp
    Tests/LatticeCoreTests/MultiConnectionTests.cpp
    Tests/LatticeCoreTests/SyncUnitTests.cpp
    Tests/LatticeCoreTests/SyncFloorResetTests.cpp
    Tests/LatticeCoreTests/SyncOversizedRowTests.cpp
    Tests/LatticeCoreTests/StartupSyncRepairTests.cpp
    Tests/LatticeCoreTests/GlobalIdentityConcurrencyTests.cpp
    Tests/LatticeCoreTests/SyncImmediateSchedulerTests.cpp
    Tests/LatticeCoreTests/GenericSchedulerLifetimeTests.cpp
    Tests/LatticeCoreTests/CascadeDeleteTests.cpp
    Tests/LatticeCoreTests/SchemaTests.cpp
    Tests/LatticeCoreTests/QueryTests.cpp
    Tests/LatticeCoreTests/DatabaseTextTests.cpp
    Tests/LatticeCoreTests/DatabaseQueryStatementLifetimeTests.cpp
    Tests/LatticeCoreTests/DatabaseCommittedAuditPayloadTests.cpp
    Tests/LatticeCoreTests/LocalMetadataTests.cpp
    Tests/LatticeCoreTests/ManagedDoubleFallbackTests.cpp
    Tests/LatticeCoreTests/KeeperInitializationTests.cpp
    Tests/LatticeCoreTests/QuotedAttachmentTests.cpp
    Tests/LatticeCoreTests/LegacyReadOnlyAttachmentTests.cpp
    Tests/LatticeCoreTests/ReadOnlyAttachmentWriteTests.cpp
    Tests/LatticeCoreTests/ObservationTests.cpp
    Tests/LatticeCoreTests/LinuxNotifierTests.cpp
    Tests/LatticeCoreTests/ObserverCursorRegressionTests.cpp
    Tests/LatticeCoreTests/ObserverRemovalRegressionTests.cpp
    Tests/LatticeCoreTests/ReaderLifetimeTests.cpp
    Tests/LatticeCoreTests/InstanceLifecycleTests.cpp
    Tests/LatticeCoreTests/BridgeTests.cpp
    Tests/LatticeCoreTests/BridgeLinkSnapshotTests.cpp
    Tests/LatticeCoreTests/BridgeCacheConfigurationTests.cpp
    Tests/LatticeCoreTests/ExistingSchemaAccessTests.cpp
    Tests/LatticeCoreTests/NoCreateOpenTests.cpp
    Tests/LatticeCoreTests/MainFileCurrentnessTests.cpp
    Tests/LatticeCoreTests/SyncOutboxMigrationTests.cpp
    Tests/LatticeCoreTests/DetachedReadTests.cpp
    Tests/LatticeCoreTests/FiniteSyncCycleTests.cpp
    Tests/LatticeCoreTests/ManagedBackgroundSyncTests.cpp
    Tests/LatticeCoreTests/BackgroundSyncSuspensionCharacterizationTests.cpp
    Tests/LatticeCoreTests/NoHistoryNullTests.cpp
    Tests/LatticeCoreTests/FilteredSyncWindowDurabilityTests.cpp
    Tests/LatticeCoreTests/FilterRemovalGateTests.cpp
    Tests/LatticeCoreTests/MultiChannelSyncSetTests.cpp
    Tests/LatticeCoreTests/TransportAuthenticationTests.cpp
    Tests/LatticeCoreTests/DynamicMigrationTests.cpp
    Tests/LatticeCoreTests/AttachKnnCrossArmTests.cpp
    Tests/LatticeCoreTests/SyncOnlyVecReconcileTests.cpp
    Tests/LatticeCoreTests/Vec0MaintenanceTests.cpp
    Tests/LatticeCoreTests/AttachViewIntegrityTests.cpp
    Tests/LatticeCoreTests/AuditHygieneTests.cpp
    Tests/LatticeCoreTests/AuditRetentionTests.cpp
    Tests/LatticeCoreTests/AuditMaintenanceOwnershipTests.cpp
    Tests/LatticeCoreTests/AuditedWritesPreparationTests.cpp
    Tests/LatticeCoreTests/HistoryGenerationOwnershipTests.cpp
    Tests/LatticeCoreTests/AuditReadFenceTests.cpp
    Tests/LatticeCoreTests/SyncPerfBench.cpp
    Tests/LatticeCoreTests/hlc_tests.cpp
    Tests/LatticeCoreTests/wire_v2_tests.cpp
    Tests/LatticeCoreTests/sync_v2_convergence_tests.cpp
    Tests/LatticeCoreTests/sync_v2_integration_tests.cpp
    Tests/LatticeCoreTests/CAPISurfaceTests.cpp
    Tests/LatticeCoreTests/scoped_storage_tests.cpp
    Tests/LatticeCAPIHeaderCheck/capi_header_compiles.c
)
target_link_libraries(LatticeCoreTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)
target_include_directories(LatticeCoreTests PRIVATE
    Tests/LatticeCoreTests
    Tests/LatticeCAPIHeaderCheck/include
    Sources/LatticeCAPI/include)

# Small real-Core regression target, without the unrelated suite's global
# fixed-path logging environment. TMPDIR selects all fixture output locations.
add_executable(LatticeStartupSyncRepairTests Tests/LatticeCoreTests/StartupSyncRepairTests.cpp)
target_link_libraries(LatticeStartupSyncRepairTests PRIVATE LatticeCore gtest_main)

# Focused transaction/receipt qualification without compiling every bridge test.
add_executable(LatticeLocalMetadataTests Tests/LatticeCoreTests/LocalMetadataTests.cpp)
target_link_libraries(LatticeLocalMetadataTests PRIVATE LatticeCore gtest_main)

# Audited-writer admission and the suppression/ownership paths it shares.
add_executable(LatticeAuditedWritesPreparationTests
    Tests/LatticeCoreTests/AuditedWritesPreparationTests.cpp
    Tests/LatticeCoreTests/AuditMaintenanceOwnershipTests.cpp
    Tests/LatticeCoreTests/HistoryGenerationOwnershipTests.cpp
    Tests/LatticeCoreTests/AuditHygieneTests.cpp)
target_link_libraries(LatticeAuditedWritesPreparationTests PRIVATE LatticeCore gtest_main)
# Focused dynamic-schema migration regressions, with no unrelated model registry.
add_executable(LatticeDynamicMigrationTests Tests/LatticeCoreTests/DynamicMigrationTests.cpp)
target_link_libraries(LatticeDynamicMigrationTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)

# Focused no-history transport tests, using synthetic real-Core stores only.
add_executable(LatticeNoHistoryNullTests Tests/LatticeCoreTests/NoHistoryNullTests.cpp)
target_link_libraries(LatticeNoHistoryNullTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)

# Focused exact-open and scalar-cursor regressions. TestHelpers requires caller-owned TMPDIR and
# LATTICE_TEST_LOG_PATH for isolated runs; no full unrelated test suite needs to compile.
add_executable(LatticeExistingSchemaAccessTests Tests/LatticeCoreTests/ExistingSchemaAccessTests.cpp)
target_link_libraries(LatticeExistingSchemaAccessTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)
# Bounded pending-write rescue and selected audit export; synthetic stores only.
add_executable(LatticePendingImportTests Tests/LatticeCoreTests/PendingImportTests.cpp)
target_link_libraries(LatticePendingImportTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)

# Explicit transport authentication defaults and cache identity; synthetic stores only.
add_executable(LatticeTransportAuthenticationTests Tests/LatticeCoreTests/TransportAuthenticationTests.cpp)
target_link_libraries(LatticeTransportAuthenticationTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)

# This exit-order oracle must run as its own process, outside the test runner.
if(UNIX)
    add_executable(LatticeCacheExitProbe EXCLUDE_FROM_ALL Tests/Regression/LatticeCacheExitProbe.cpp)
    target_compile_definitions(LatticeCacheExitProbe PRIVATE SQLITE_CORE)
    target_link_libraries(LatticeCacheExitProbe PRIVATE LatticeSwiftCppBridge)
endif()

# Focused Epoch 10 scoped storage, migration, header ring, and eviction tests.
add_executable(LatticeScopedStorageTests Tests/LatticeCoreTests/scoped_storage_tests.cpp)
target_link_libraries(LatticeScopedStorageTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)
target_include_directories(LatticeScopedStorageTests PRIVATE Tests/LatticeCoreTests)

# Focused actual-Core statement-lifetime regressions; no global TestHelpers log.
add_executable(LatticeQueryStatementLifetimeTests Tests/LatticeCoreTests/DatabaseQueryStatementLifetimeTests.cpp
    Tests/LatticeCoreTests/DatabaseCommittedAuditPayloadTests.cpp)
target_link_libraries(LatticeQueryStatementLifetimeTests PRIVATE LatticeCore gtest_main)
# The header-compile pin must be built as pure C11 (docs/CAPI-STABILITY.md).
set_source_files_properties(Tests/LatticeCAPIHeaderCheck/capi_header_compiles.c
    PROPERTIES COMPILE_OPTIONS "-std=c11")

include(GoogleTest)
gtest_discover_tests(LatticeCoreTests)
gtest_discover_tests(LatticeExistingSchemaAccessTests TEST_PREFIX "Focused.")
gtest_discover_tests(LatticePendingImportTests)

# Focused Sync v2 engine suite (HLC, binary wire_v2, outbox coalescer, convergence).
add_executable(LatticeSyncV2Tests
    Tests/LatticeCoreTests/hlc_tests.cpp
    Tests/LatticeCoreTests/wire_v2_tests.cpp
    Tests/LatticeCoreTests/sync_v2_convergence_tests.cpp
)
target_link_libraries(LatticeSyncV2Tests PRIVATE LatticeCore gtest_main)
gtest_discover_tests(LatticeSyncV2Tests TEST_PREFIX "SyncV2.")

# Focused end-to-end Wave 1A + 1B integration suite (scoped storage + Sync v2 + bridge).
add_executable(LatticeSyncV2IntegrationTests
    Tests/LatticeCoreTests/sync_v2_integration_tests.cpp
)
target_link_libraries(LatticeSyncV2IntegrationTests PRIVATE LatticeCore LatticeSwiftCppBridge gtest_main)
target_include_directories(LatticeSyncV2IntegrationTests PRIVATE Tests/LatticeCoreTests)
gtest_discover_tests(LatticeSyncV2IntegrationTests TEST_PREFIX "Integration.")
gtest_discover_tests(LatticeScopedStorageTests TEST_PREFIX "ScopedStorage.")

# Focused C11 header + CAPI surface freeze verification target.
add_executable(LatticeCAPISurfaceTests
    Tests/LatticeCoreTests/CAPISurfaceTests.cpp
    Tests/LatticeCAPIHeaderCheck/capi_header_compiles.c
)
target_link_libraries(LatticeCAPISurfaceTests PRIVATE gtest_main)
target_include_directories(LatticeCAPISurfaceTests PRIVATE
    Tests/LatticeCAPIHeaderCheck/include
    Sources/LatticeCAPI/include)
gtest_discover_tests(LatticeCAPISurfaceTests TEST_PREFIX "Surface.")

# =============================================================================
# LatticeCAPITests - behavioral tests against the C ABI (links the C surface)
# =============================================================================
add_executable(LatticeCAPITests
    Tests/LatticeCAPITests/CAPIBehaviorTests.cpp
)
target_link_libraries(LatticeCAPITests PRIVATE LatticeCAPI gtest_main)
target_include_directories(LatticeCAPITests PRIVATE
    Sources/LatticeCAPI/include
    # Test-side JSON verifier only (nlohmann) — to_json output is parsed,
    # never string-compared (key order is unspecified).
    Sources/LatticeCore/include)
gtest_discover_tests(LatticeCAPITests)
