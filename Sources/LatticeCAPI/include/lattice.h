#ifndef LATTICE_C_API_H
#define LATTICE_C_API_H

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

// =============================================================================
// Export annotation (docs/CAPI-STABILITY.md rule 8)
// =============================================================================
// The shared library builds with default-hidden visibility; every public
// function carries LATTICE_EXPORT so the export list is exactly the declared
// surface (enforced by the nm diff against lattice_capi.symbols in CI).

#if defined(_WIN32)
  #define LATTICE_EXPORT __declspec(dllexport)
#elif defined(__GNUC__) || defined(__clang__)
  #define LATTICE_EXPORT __attribute__((visibility("default")))
#else
  #define LATTICE_EXPORT
#endif

// =============================================================================
// Opaque Types
// =============================================================================

typedef struct lattice_db lattice_db_t;
typedef struct lattice_object lattice_object_t;
typedef struct lattice_results lattice_results_t;
typedef struct lattice_link_list lattice_link_list_t;
typedef struct lattice_union_value lattice_union_value_t;
typedef struct lattice_sync_cancellation lattice_sync_cancellation_t;
typedef struct lattice_scoped lattice_scoped_t;

// =============================================================================
// Versioning & Introspection
// =============================================================================

// The C ABI compatibility version is independent of the LatticeCore package version.
// The surface becomes additive-only at 1.0 (see docs/CAPI-STABILITY.md).
#define LATTICE_CAPI_VERSION_MAJOR 1
#define LATTICE_CAPI_VERSION_MINOR 3
#define LATTICE_CAPI_VERSION_PATCH 0

// Single-integer encoding: MAJOR*1000000 + MINOR*1000 + PATCH (sqlite-style).
#define LATTICE_CAPI_VERSION \
    (LATTICE_CAPI_VERSION_MAJOR * 1000000 + \
     LATTICE_CAPI_VERSION_MINOR * 1000 + \
     LATTICE_CAPI_VERSION_PATCH)

#define LATTICE_CAPI_VERSION_STRING "1.3.0"

// Runtime version of the linked library (compare against LATTICE_CAPI_VERSION
// to detect header/library skew).
LATTICE_EXPORT uint32_t lattice_capi_version(void);

// Runtime version string of the linked library ("MAJOR.MINOR.PATCH", static
// storage - do NOT free).
LATTICE_EXPORT const char* lattice_capi_version_string(void);

// The on-disk schema-format epoch this library writes/expects
// (lattice_db::kLatticeSchemaFormatEpoch). Bumped when internal DDL templates
// change; consumers sharing database files must agree on the epoch.
LATTICE_EXPORT int32_t lattice_schema_format_epoch(void);

// Query whether a named feature is available in this build of the C ABI.
// Returns false for unknown/NULL names, so callers can probe features that
// do not exist yet.
//
// Feature strings that return true today:
//   "attach", "checkpoint", "cross_process_observation", "detach", "fts",
//   "geo_query", "ipc", "knn", "migration", "observation", "rollback",
//   "row_cache", "statement_counters", "sync", "sync_filter",
//   "sync_progress", "sync_tuning", "to_json", "transactions"
// Reserved strings that will return true when the feature lands (planned):
//   "read_generations", "unified_open" (deferred to 1.1 —
//   docs/design-unified-open.md)
LATTICE_EXPORT bool lattice_capi_has_feature(const char* feature);

// =============================================================================
// Logging
// =============================================================================

/// Set global log level: 0=off, 1=error, 2=warn, 3=info, 4=debug
LATTICE_EXPORT void lattice_set_log_level(int level);

// =============================================================================
// Error Handling
// =============================================================================

typedef enum {
    LATTICE_OK = 0,
    LATTICE_ERROR_NULL_POINTER = -1,
    LATTICE_ERROR_INVALID_ARGUMENT = -2,
    LATTICE_ERROR_NOT_FOUND = -3,
    LATTICE_ERROR_DATABASE = -4,
} lattice_status_t;

// Get the last error message (thread-local)
LATTICE_EXPORT const char* lattice_last_error(void);

// =============================================================================
// Schema Types (must be defined before database creation functions)
// =============================================================================

typedef enum {
    LATTICE_TYPE_INTEGER = 0,
    LATTICE_TYPE_REAL = 1,
    LATTICE_TYPE_TEXT = 2,
    LATTICE_TYPE_BLOB = 3,
} lattice_column_type_t;

typedef enum {
    LATTICE_KIND_PRIMITIVE = 0,
    LATTICE_KIND_LINK = 1,
    LATTICE_KIND_LINK_LIST = 2,
    LATTICE_KIND_VIRTUAL_LIST = 3,
    LATTICE_KIND_VIRTUAL_LINK = 4,
    LATTICE_KIND_UNION = 5,
} lattice_property_kind_t;

typedef struct {
    const char* name;
    lattice_column_type_t type;
    lattice_property_kind_t kind;
    const char* target_table;   // For links (NULL if primitive)
    const char* link_table;     // For link lists (NULL otherwise)
    bool nullable;
    // Index and constraint flags
    bool is_indexed;            // Create non-unique index on this column
    bool is_unique;             // Create unique constraint on this column
    bool is_full_text;          // Create FTS5 virtual table for this column
    bool is_vector;             // Create vec0 virtual table for this column
    bool is_geo_bounds;         // Create R*Tree virtual table for this column
    const char* column_name;    // Custom column name mapping (NULL = use field name)
} lattice_property_t;

// Compound unique constraint (across multiple columns)
typedef struct {
    const char* table_name;
    const char** property_names;
    size_t property_count;
    bool allows_upsert;
} lattice_unique_constraint_t;

typedef struct {
    const char* table_name;
    const lattice_property_t* properties;
    size_t property_count;
} lattice_schema_t;

// =============================================================================
// Database Creation
// =============================================================================

// Create an in-memory database (no schema - use for simple key-value style)
LATTICE_EXPORT lattice_db_t* lattice_db_create_in_memory(void);

// Create/open a database at the given path (no schema)
LATTICE_EXPORT lattice_db_t* lattice_db_create_at_path(const char* path);

// Create a database with schemas (tables are created/migrated automatically)
LATTICE_EXPORT lattice_db_t* lattice_db_create_with_schemas(
    const char* path,           // NULL or ":memory:" for in-memory
    const lattice_schema_t* schemas,
    size_t schema_count
);

// Retain a reference to the database
LATTICE_EXPORT void lattice_db_retain(lattice_db_t* db);

// Release a reference to the database (frees when ref_count hits 0)
LATTICE_EXPORT void lattice_db_release(lattice_db_t* db);

// Explicitly close database connections and stop background services.
// Call before release to ensure clean shutdown. Safe to call multiple times.
LATTICE_EXPORT void lattice_db_close(lattice_db_t* db);

// Check if the sync WebSocket connection is established.
LATTICE_EXPORT bool lattice_db_is_sync_connected(lattice_db_t* db);

// =============================================================================
// Object Lifecycle
// =============================================================================

// Create a new object for a table (without schema - not recommended)
LATTICE_EXPORT lattice_object_t* lattice_object_create(const char* table_name);

// Create a new object with explicit schema (like Swift's _defaultCxxLatticeObject)
// This is the preferred way to create standalone objects without a db reference
LATTICE_EXPORT lattice_object_t* lattice_object_create_with_schema(
    const char* table_name,
    const lattice_property_t* properties,
    size_t property_count
);

// Create a new object with schema from the database's registered schemas
LATTICE_EXPORT lattice_object_t* lattice_db_create_object(lattice_db_t* db, const char* table_name);

// Retain a reference
LATTICE_EXPORT void lattice_object_retain(lattice_object_t* obj);

// Release a reference
LATTICE_EXPORT void lattice_object_release(lattice_object_t* obj);

// =============================================================================
// Object Field Access
// =============================================================================

// Getters (return default value if field not set or wrong type)
LATTICE_EXPORT int64_t lattice_object_get_int(lattice_object_t* obj, const char* field);
LATTICE_EXPORT double lattice_object_get_double(lattice_object_t* obj, const char* field);
LATTICE_EXPORT const char* lattice_object_get_string(lattice_object_t* obj, const char* field);
LATTICE_EXPORT size_t lattice_object_get_blob(lattice_object_t* obj, const char* field,
                                uint8_t* buffer, size_t buffer_size);

// Check if field has a value
LATTICE_EXPORT bool lattice_object_has_value(lattice_object_t* obj, const char* field);

// Setters
LATTICE_EXPORT void lattice_object_set_int(lattice_object_t* obj, const char* field, int64_t value);
LATTICE_EXPORT void lattice_object_set_double(lattice_object_t* obj, const char* field, double value);
LATTICE_EXPORT void lattice_object_set_string(lattice_object_t* obj, const char* field, const char* value);
LATTICE_EXPORT void lattice_object_set_blob(lattice_object_t* obj, const char* field,
                             const uint8_t* data, size_t size);
LATTICE_EXPORT void lattice_object_set_null(lattice_object_t* obj, const char* field);

// Object identity (for managed objects)
LATTICE_EXPORT int64_t lattice_object_get_id(lattice_object_t* obj);
LATTICE_EXPORT const char* lattice_object_get_global_id(lattice_object_t* obj);
LATTICE_EXPORT const char* lattice_object_get_table_name(lattice_object_t* obj);

// =============================================================================
// CRUD Operations
// =============================================================================

// Add an object to the database (returns managed object, caller must release)
LATTICE_EXPORT lattice_object_t* lattice_db_add(lattice_db_t* db, lattice_object_t* obj);

// Find an object by primary key (returns NULL if not found, caller must release)
LATTICE_EXPORT lattice_object_t* lattice_db_find(lattice_db_t* db, const char* table_name, int64_t id);

// Find an object by global ID (returns NULL if not found, caller must release)
LATTICE_EXPORT lattice_object_t* lattice_db_find_by_global_id(lattice_db_t* db, const char* table_name,
                                                const char* global_id);

// Remove an object from the database
LATTICE_EXPORT lattice_status_t lattice_db_remove(lattice_db_t* db, lattice_object_t* obj);

// =============================================================================
// Query Operations
// =============================================================================

// Query objects from a table
// where_clause: SQL WHERE clause (NULL for all objects)
// order_by: SQL ORDER BY clause (NULL for default order)
// limit: Maximum number of results (0 for unlimited)
// offset: Number of results to skip (0 for none)
LATTICE_EXPORT lattice_results_t* lattice_db_query(
    lattice_db_t* db,
    const char* table_name,
    const char* where_clause,
    const char* order_by,
    int64_t limit,
    int64_t offset
);

// Get count of objects matching query
LATTICE_EXPORT size_t lattice_db_count(
    lattice_db_t* db,
    const char* table_name,
    const char* where_clause
);

// Delete objects matching where clause
LATTICE_EXPORT size_t lattice_db_delete_where(
    lattice_db_t* db,
    const char* table_name,
    const char* where_clause
);

// =============================================================================
// Results Iteration
// =============================================================================

// Get number of results
LATTICE_EXPORT size_t lattice_results_count(lattice_results_t* results);

// Get object at index (caller must release the returned object)
LATTICE_EXPORT lattice_object_t* lattice_results_get(lattice_results_t* results, size_t index);

// Free results (does not free individual objects you've retrieved)
LATTICE_EXPORT void lattice_results_free(lattice_results_t* results);

// =============================================================================
// Transactions
// =============================================================================

LATTICE_EXPORT lattice_status_t lattice_db_begin_transaction(lattice_db_t* db);
LATTICE_EXPORT lattice_status_t lattice_db_commit(lattice_db_t* db);
LATTICE_EXPORT lattice_status_t lattice_db_rollback(lattice_db_t* db);

// =============================================================================
// Scheduler (required for observer callbacks)
// =============================================================================

typedef struct lattice_scheduler lattice_scheduler_t;

// Callback type for scheduler invoke - called when observer notifications fire
typedef void (*lattice_invoke_fn)(void* context, void (*callback)(void*), void* callback_context);

// Create a scheduler with custom invoke function
// invoke_fn: Called to dispatch observer callbacks. The function should call
//            callback(callback_context) on the appropriate thread/context.
// context: User context passed to invoke_fn
// destroy_fn: Called when scheduler is destroyed (can be NULL)
LATTICE_EXPORT lattice_scheduler_t* lattice_scheduler_create(
    void* context,
    lattice_invoke_fn invoke_fn,
    void (*destroy_fn)(void*)
);

// Release a scheduler
LATTICE_EXPORT void lattice_scheduler_release(lattice_scheduler_t* scheduler);

// Create a database with schemas and scheduler
// The scheduler is used to dispatch observer callbacks
LATTICE_EXPORT lattice_db_t* lattice_db_create_with_scheduler(
    const char* path,
    const lattice_schema_t* schemas,
    size_t schema_count,
    lattice_scheduler_t* scheduler
);

// Create a database with schemas, scheduler, and sync configuration
// wss_endpoint: WebSocket URL for sync (e.g., "wss://api.example.com/sync")
// authorization_token: Bearer token for sync authentication
// Pass NULL for wss_endpoint to disable sync
LATTICE_EXPORT lattice_db_t* lattice_db_create_with_sync(
    const char* path,
    const lattice_schema_t* schemas,
    size_t schema_count,
    lattice_scheduler_t* scheduler,
    const char* wss_endpoint,
    const char* authorization_token
);

// =============================================================================
// Observation
// =============================================================================

typedef void (*lattice_table_observer_fn)(
    void* context,
    const char* operation,  // "INSERT", "UPDATE", or "DELETE"
    int64_t row_id,
    const char* global_id
);

typedef void (*lattice_object_observer_fn)(void* context);

// Add a table observer (returns observer token, 0 on failure)
LATTICE_EXPORT uint64_t lattice_db_observe_table(
    lattice_db_t* db,
    const char* table_name,
    void* context,
    lattice_table_observer_fn callback
);

// Add an object observer
LATTICE_EXPORT uint64_t lattice_db_observe_object(
    lattice_db_t* db,
    const char* table_name,
    int64_t row_id,
    void* context,
    lattice_object_observer_fn callback
);

// Remove observers
LATTICE_EXPORT void lattice_db_remove_table_observer(lattice_db_t* db, const char* table_name, uint64_t token);
LATTICE_EXPORT void lattice_db_remove_object_observer(lattice_db_t* db, const char* table_name,
                                        int64_t row_id, uint64_t token);

// =============================================================================
// Object Relationships (same as Swift's set_object/get_object)
// =============================================================================

// Set an object link - wraps dynamic_object_ref::set_object()
LATTICE_EXPORT void lattice_object_set_object(lattice_object_t* obj, const char* field, lattice_object_t* value);

// Get a linked object - wraps dynamic_object_ref::get_object()
// Returns NULL if no link or the linked row no longer exists. Caller must release a non-NULL result.
LATTICE_EXPORT lattice_object_t* lattice_object_get_object(lattice_object_t* obj, const char* field);

// =============================================================================
// Link Lists (one-to-many relationships, same as Swift's List<T>)
// =============================================================================

// Get a link list from an object - wraps dynamic_object_ref::get_link_list()
// An unmanaged object with no staged list for the field returns an empty list not attached to the object.
// Returns NULL on error. Caller must release non-NULL results with lattice_link_list_release.
LATTICE_EXPORT lattice_link_list_t* lattice_object_get_link_list(lattice_object_t* obj, const char* field);

// Release a link list
LATTICE_EXPORT void lattice_link_list_release(lattice_link_list_t* list);

// Get number of elements in the list
LATTICE_EXPORT size_t lattice_link_list_size(lattice_link_list_t* list);

// Get element at index (caller must release the returned object)
LATTICE_EXPORT lattice_object_t* lattice_link_list_get(lattice_link_list_t* list, size_t index);

// Append an element to the list
LATTICE_EXPORT void lattice_link_list_push_back(lattice_link_list_t* list, lattice_object_t* obj);

// Remove element at index
LATTICE_EXPORT void lattice_link_list_erase(lattice_link_list_t* list, size_t index);

// Remove all elements
LATTICE_EXPORT void lattice_link_list_clear(lattice_link_list_t* list);

// =============================================================================
// Sync Operations
// =============================================================================

// Opaque type for audit log entry
typedef struct lattice_audit_log_entry lattice_audit_log_entry_t;

// Opaque type for audit log entry vector
typedef struct lattice_audit_log_vector lattice_audit_log_vector_t;

// Receive sync data from server (JSON-encoded ServerSentEvent)
// Applies entries with per-entry error isolation (same core path the Swift
// bridge uses): an entry that fails to apply is skipped and the remaining
// entries are still applied.
// Returns the array of global IDs that were SUCCESSFULLY applied (JSON array
// string, caller must free with lattice_string_free) - entries missing from
// the returned array were not applied and must not be acked.
// Returns NULL on total failure (malformed payload, database-level error);
// see lattice_last_error() for details.
LATTICE_EXPORT char* lattice_db_receive_sync_data(
    lattice_db_t* db,
    const uint8_t* data,
    size_t data_size
);

// Get pending (unsynchronized) audit log entries as JSON
// Returns JSON array of audit log entries (caller must free)
// Returns NULL on error
LATTICE_EXPORT char* lattice_db_get_pending_audit_log(lattice_db_t* db);

// Get audit log entries after a checkpoint (for server-side sync)
// checkpoint_global_id: NULL to get all entries, or the globalId to get entries after
// Returns JSON array of audit log entries (caller must free)
LATTICE_EXPORT char* lattice_db_events_after(lattice_db_t* db, const char* checkpoint_global_id);

// Create a sync message from audit log entries (for server-side sync)
// entries_json: JSON array of audit log entries (from events_after)
// Returns properly formatted server_sent_event JSON: {"kind":"auditLog","auditLog":[...]}
// Returns NULL on error or if entries array is empty (caller must free)
LATTICE_EXPORT char* lattice_create_sync_message(const char* entries_json);

// Create an ack message for sync (for server-side sync)
// global_ids_json: JSON array of globalId strings
// Returns properly formatted server_sent_event JSON: {"kind":"ack","ack":[...]}
// Returns NULL on error (caller must free)
LATTICE_EXPORT char* lattice_create_ack_message(const char* global_ids_json);

// Mark audit log entries as synchronized
// global_ids_json: JSON array of globalId strings to mark as synced
LATTICE_EXPORT void lattice_db_mark_synced(lattice_db_t* db, const char* global_ids_json);

// Compact the audit log by replacing all entries with INSERT records
// representing the current state of all objects. Drops all history.
// Returns number of INSERT entries created. Since 1.5.0 the AuditLog id
// sequence is KEPT (regenerated rows take ids above the old maximum, so
// sibling processes' cursors keep working) and link tables are regenerated.
LATTICE_EXPORT int64_t lattice_db_compact_audit_log(lattice_db_t* db);

// Cursor-safe, age-based history prune (1.5.0): deletes AuditLog entries
// that existed at least retention_seconds ago (by recorded watermarks, not
// the row's own timestamp), capped by the floor of non-observer replication
// slots. Never renumbers ids. Returns rows removed, or -1 on error.
LATTICE_EXPORT int64_t lattice_db_prune_audit_log(lattice_db_t* db, int64_t retention_seconds);

// Record a (now, MAX(id)) watermark for lattice_db_prune_audit_log (the
// automatic thread does this when audit_retention_seconds is configured).
LATTICE_EXPORT lattice_status_t lattice_db_record_audit_watermark(lattice_db_t* db);

// VACUUM + TRUNCATE checkpoint in the order WAL mode needs so the main file
// actually shrinks. Returns the page count after, or -1 on error (message via
// lattice_last_error).
LATTICE_EXPORT int64_t lattice_db_reclaim_space(lattice_db_t* db);

// Flag one of this database's OWN replication slots as an observer (a
// read-only dial whose floor never advances; excluded from compaction bounds).
LATTICE_EXPORT lattice_status_t lattice_db_set_slot_observer(lattice_db_t* db, const char* sync_id, int32_t is_observer);

// Generate audit log INSERT entries for objects not already in the audit log.
// Preserves existing entries and only adds entries for missing objects.
// Useful for initial migration when enabling sync on existing data.
// Returns number of INSERT entries created.
LATTICE_EXPORT int64_t lattice_db_generate_history(lattice_db_t* db);

// Free a string returned by sync operations
LATTICE_EXPORT void lattice_string_free(char* str);

// =============================================================================
// WebSocket Client (for platform-specific WebSocket injection)
// =============================================================================

// Opaque type for WebSocket client
typedef struct lattice_websocket_client lattice_websocket_client_t;

// WebSocket state enum (matches C++ websocket_state)
typedef enum {
    LATTICE_WS_CONNECTING = 0,
    LATTICE_WS_OPEN = 1,
    LATTICE_WS_CLOSING = 2,
    LATTICE_WS_CLOSED = 3
} lattice_websocket_state_t;

// WebSocket message type
typedef enum {
    LATTICE_WS_MSG_TEXT = 0,
    LATTICE_WS_MSG_BINARY = 1
} lattice_websocket_msg_type_t;

// Callback function pointers for operations (platform calls these)
// Note: headers is passed as JSON object string "{\"key\":\"value\",...}"
typedef void (*lattice_ws_connect_fn)(void* user_data, const char* url, const char* headers_json);
typedef void (*lattice_ws_disconnect_fn)(void* user_data);
typedef lattice_websocket_state_t (*lattice_ws_state_fn)(void* user_data);
typedef void (*lattice_ws_send_fn)(void* user_data, lattice_websocket_msg_type_t type,
                                    const uint8_t* data, size_t data_size);

// Callback function pointers for events (C++ calls these when events happen)
typedef void (*lattice_ws_on_open_fn)(void* user_data);
typedef void (*lattice_ws_on_message_fn)(void* user_data, lattice_websocket_msg_type_t type,
                                          const uint8_t* data, size_t data_size);
typedef void (*lattice_ws_on_error_fn)(void* user_data, const char* error);
typedef void (*lattice_ws_on_close_fn)(void* user_data, int code, const char* reason);
typedef bool (*lattice_ws_configure_pin_fn)(void* user_data, const char* sha256_hex);
typedef void (*lattice_ws_on_destroy_fn)(void* user_data);

// Create a WebSocket client with platform-provided callbacks
// Returns opaque pointer that must be released with lattice_websocket_client_release
// user_data: Context passed to all callbacks
// connect_fn: Called when C++ wants to connect
// disconnect_fn: Called when C++ wants to disconnect
// state_fn: Called when C++ queries current state
// send_fn: Called when C++ wants to send a message
LATTICE_EXPORT lattice_websocket_client_t* lattice_websocket_client_create(
    void* user_data,
    lattice_ws_connect_fn connect_fn,
    lattice_ws_disconnect_fn disconnect_fn,
    lattice_ws_state_fn state_fn,
    lattice_ws_send_fn send_fn
);

// Release a WebSocket client
LATTICE_EXPORT void lattice_websocket_client_release(lattice_websocket_client_t* client);

// Set event handlers (C++ will call these when it receives events from the network layer)
// These are called by C++ code when it wants to notify the platform of events
LATTICE_EXPORT void lattice_websocket_client_set_on_open(lattice_websocket_client_t* client,
                                           void* user_data, lattice_ws_on_open_fn fn);
LATTICE_EXPORT void lattice_websocket_client_set_on_message(lattice_websocket_client_t* client,
                                              void* user_data, lattice_ws_on_message_fn fn);
LATTICE_EXPORT void lattice_websocket_client_set_on_error(lattice_websocket_client_t* client,
                                            void* user_data, lattice_ws_on_error_fn fn);
LATTICE_EXPORT void lattice_websocket_client_set_on_close(lattice_websocket_client_t* client,
                                            void* user_data, lattice_ws_on_close_fn fn);
// Configure TLS leaf-certificate SHA-256 hex pin on this WebSocket client.
// Invoked by C++ synchronizer before connect() whenever a non-empty pin is configured;
// return true if the platform WebSocket client enforces the pin (or sha256_hex is empty).
LATTICE_EXPORT void lattice_websocket_client_set_configure_pin(lattice_websocket_client_t* client,
                                                 void* user_data, lattice_ws_configure_pin_fn fn);
// Optional destructor hook invoked when C++ destroys this WebSocket client instance.
LATTICE_EXPORT void lattice_websocket_client_set_on_destroy(lattice_websocket_client_t* client,
                                              void* user_data, lattice_ws_on_destroy_fn fn);

// Trigger events from platform to C++ (platform calls these when WebSocket events occur)
// Call these from your platform WebSocket implementation when events happen
LATTICE_EXPORT void lattice_websocket_client_trigger_on_open(lattice_websocket_client_t* client);
LATTICE_EXPORT void lattice_websocket_client_trigger_on_message(lattice_websocket_client_t* client,
                                                  lattice_websocket_msg_type_t type,
                                                  const uint8_t* data, size_t data_size);
LATTICE_EXPORT void lattice_websocket_client_trigger_on_error(lattice_websocket_client_t* client, const char* error);
LATTICE_EXPORT void lattice_websocket_client_trigger_on_close(lattice_websocket_client_t* client,
                                                int code, const char* reason);

// =============================================================================
// Network Factory (registers WebSocket implementation with database)
// =============================================================================

// Opaque type for network factory
typedef struct lattice_network_factory lattice_network_factory_t;

// Callback to create a new WebSocket client instance
// Returns raw pointer that will be managed by C++
typedef lattice_websocket_client_t* (*lattice_create_websocket_fn)(void* user_data);

// Create a network factory with a custom WebSocket creator
// user_data: Context passed to creator callback
// create_ws_fn: Called when C++ needs a new WebSocket client
// destroy_fn: Called when factory is destroyed (can be NULL)
LATTICE_EXPORT lattice_network_factory_t* lattice_network_factory_create(
    void* user_data,
    lattice_create_websocket_fn create_ws_fn,
    void (*destroy_fn)(void* user_data)
);

// Release a network factory
LATTICE_EXPORT void lattice_network_factory_release(lattice_network_factory_t* factory);

// Register a network factory globally (used by all databases)
LATTICE_EXPORT void lattice_set_network_factory(lattice_network_factory_t* factory);

// Attach a network factory to a specific database
LATTICE_EXPORT void lattice_db_set_network_factory(lattice_db_t* db, lattice_network_factory_t* factory);

// =============================================================================
// Query Extensions (FTS5, Vector Search, Geospatial, Distinct/Group)
// =============================================================================

// Distance metric for vector search
typedef enum {
    LATTICE_DISTANCE_L2 = 0,       // Euclidean distance (default)
    LATTICE_DISTANCE_COSINE = 1,   // Cosine distance
    LATTICE_DISTANCE_L1 = 2,       // Manhattan distance
} lattice_distance_metric_t;

// KNN result: globalId + distance
typedef struct {
    const char* global_id;  // Caller must free with lattice_string_free()
    double distance;
} lattice_knn_result_t;

// Perform KNN (K-Nearest Neighbors) vector search
// Returns array of results, caller must free each global_id and the array itself
// result_count is set to the number of results returned
LATTICE_EXPORT lattice_knn_result_t* lattice_db_query_nearest(
    lattice_db_t* db,
    const char* table_name,
    const char* column_name,
    const uint8_t* query_vector,
    size_t vector_size,
    int k,
    lattice_distance_metric_t metric,
    const char* where_clause        // NULL for no filtering
);
// Get count from last nearest query
LATTICE_EXPORT size_t lattice_knn_results_count(lattice_knn_result_t* results);
// Free KNN results
LATTICE_EXPORT void lattice_knn_results_free(lattice_knn_result_t* results, size_t count);

// Full-text search query
// Returns results matching the FTS5 MATCH expression on the given column
LATTICE_EXPORT lattice_results_t* lattice_db_query_fts(
    lattice_db_t* db,
    const char* table_name,
    const char* column_name,
    const char* match_expression,
    const char* order_by,           // NULL for rank order
    int64_t limit                   // 0 for unlimited
);

// Geospatial bounding box query (R*Tree)
// Returns objects within the given bounding box
LATTICE_EXPORT lattice_results_t* lattice_db_query_within_bounds(
    lattice_db_t* db,
    const char* table_name,
    const char* column_name,
    double min_lat,
    double max_lat,
    double min_lon,
    double max_lon,
    const char* where_clause,       // NULL for no additional filtering
    int64_t limit                   // 0 for unlimited
);

// Query with DISTINCT or GROUP BY
LATTICE_EXPORT lattice_results_t* lattice_db_query_distinct(
    lattice_db_t* db,
    const char* table_name,
    const char* distinct_by,        // Column name for DISTINCT (GROUP BY)
    const char* where_clause,
    const char* order_by,
    int64_t limit,
    int64_t offset
);

// Count with DISTINCT/GROUP BY support
LATTICE_EXPORT size_t lattice_db_count_distinct(
    lattice_db_t* db,
    const char* table_name,
    const char* where_clause,
    const char* group_by,
    const char* distinct_by
);

// =============================================================================
// Database Attachment (cross-database queries)
// =============================================================================

// Attach another database for cross-DB queries (UNION ALL)
LATTICE_EXPORT lattice_status_t lattice_db_attach(lattice_db_t* db, lattice_db_t* other);

// =============================================================================
// Migration Support
// =============================================================================

// Opaque migration context
typedef struct lattice_migration_context lattice_migration_context_t;

// Migration callback: called for each row during migration
// old_values/new_values are JSON objects mapping column names to values
typedef void (*lattice_migration_row_fn)(
    void* context,
    const char* old_values_json,
    char** new_values_json           // Caller sets this to transformed JSON (must be malloc'd)
);

// Create a database with schema version and migration support
//
// LIMITATION - BLOB columns: the JSON row round-trip used by
// lattice_migration_row_fn cannot represent BLOB values (including vector
// columns, which are stored as BLOBs). Requesting a row migration
// (migration_fn + migration_table) for a table that contains BLOB columns
// FAILS EXPLICITLY: this function returns NULL and lattice_last_error()
// describes the offending column. Previously such migrations silently
// dropped the BLOB data. BLOB-capable row migration arrives with the
// unified-open migration ABI (see docs/CAPI-STABILITY.md).
LATTICE_EXPORT lattice_db_t* lattice_db_create_with_migration(
    const char* path,
    const lattice_schema_t* schemas,
    size_t schema_count,
    lattice_scheduler_t* scheduler,
    int32_t target_schema_version,
    void* migration_context,
    lattice_migration_row_fn migration_fn,
    const char* migration_table      // Table name to migrate (NULL = no row migration)
);

// =============================================================================
// Add with preserved global ID (for sync / cross-DB identity)
// =============================================================================

// Add an object with a specific globalId (preserving identity across databases)
LATTICE_EXPORT lattice_object_t* lattice_db_add_with_global_id(
    lattice_db_t* db,
    lattice_object_t* obj,
    const char* global_id
);

// =============================================================================
// IPC Sync Configuration
// =============================================================================

// Create a database with IPC sync targets
LATTICE_EXPORT lattice_db_t* lattice_db_create_with_ipc(
    const char* path,
    const lattice_schema_t* schemas,
    size_t schema_count,
    lattice_scheduler_t* scheduler,
    const char** ipc_channels,
    size_t ipc_channel_count
);

// =============================================================================
// Sync Filter
// =============================================================================

// Set sync filter for upload (per-table predicates)
// filter_json: JSON array of {"table": "...", "predicate": "..."} objects.
// "predicate" is a SQL WHERE-clause fragment; omit it (or pass "") to sync
// ALL rows of the table. The key "where_clause" is accepted as a legacy
// alias for "predicate" (older callers targeted the core field name; both
// keys are parsed, "predicate" wins when both are present and non-empty).
LATTICE_EXPORT lattice_status_t lattice_db_set_sync_filter(lattice_db_t* db, const char* filter_json);

// Clear sync filter (upload everything)
LATTICE_EXPORT lattice_status_t lattice_db_clear_sync_filter(lattice_db_t* db);

// =============================================================================
// Cross-Process Observation
// =============================================================================

// Register a cross-process observer (fires when another process modifies the DB).
//
// Delivery rides the core cross-process notifier: writes committed by OTHER
// processes are detected by tailing the audit log and dispatched through the
// same batched change pipeline as local flushes. Consequently the callback
// also fires for writes made through THIS handle - callers needing
// other-process-only events should filter out their own writes (e.g. by
// global_id). Callbacks are dispatched via the database's scheduler, once per
// changed row.
//
// Returns an observer token (0 on failure). Remove with
// lattice_db_remove_cross_process_observer.
LATTICE_EXPORT uint64_t lattice_db_observe_cross_process(
    lattice_db_t* db,
    const char* table_name,
    void* context,
    lattice_table_observer_fn callback
);

// Remove a cross-process observer previously registered with
// lattice_db_observe_cross_process (no-op for unknown tokens).
LATTICE_EXPORT void lattice_db_remove_cross_process_observer(lattice_db_t* db, uint64_t token);

// =============================================================================
// Sync Options (size-prefixed struct; docs/CAPI-STABILITY.md rule 3)
// =============================================================================

// Sync-tuning + sync-configuration options for
// lattice_db_create_with_sync_options.
//
// SIZE-PREFIXED: struct_size is the first member and MUST be initialized —
// always via lattice_sync_options_init(), which also fills every knob with
// its "keep the library default" sentinel:
//
//   lattice_sync_options_t opts;
//   lattice_sync_options_init(&opts);
//   opts.chunk_size = 512;                 // override only what you need
//
// The implementation reads min(struct_size, sizeof(lattice_sync_options_t))
// bytes, so binaries compiled against an older (shorter) version of this
// struct keep working as fields are appended at the tail.
//
// VALIDATION mirrors the Swift bridge setters: nonsensical values are
// IGNORED (the knob keeps the library default) rather than failing the open
// — chunk_size <= 0, delays <= 0, negative windows/intervals. 0 stays valid
// where it means "disabled": max_reconnect_attempts 0 = retry forever,
// upload_coalesce_ms 0 = legacy immediate dispatch, checkpoint interval
// 0 = that checkpoint cadence off.
typedef struct {
    size_t struct_size;                      // set by lattice_sync_options_init()

    // Sync-tuning knobs (sentinel = keep the library default).
    int64_t chunk_size;                      // audit entries per upload chunk; applies when > 0 (sentinel 0)
    int32_t max_reconnect_attempts;          // applies when >= 0 (0 = retry forever); sentinel -1
    double  base_delay_seconds;              // reconnect backoff base; applies when > 0 (sentinel 0)
    double  max_delay_seconds;               // reconnect backoff cap; applies when > 0 (sentinel 0)
    int64_t stable_connection_ms;            // stable-connection window before backoff reset; applies when >= 0; sentinel -1
    int32_t upload_coalesce_ms;              // applies when >= 0 (0 = immediate dispatch); sentinel -1
    int32_t checkpoint_passive_interval_ms;  // applies when >= 0 (0 = off); sentinel -1
    int32_t checkpoint_truncate_interval_ms; // applies when >= 0 (0 = off); sentinel -1
    int32_t use_upload_floor;                // tri-state: 1 = on, 0 = off, -1 = keep default

    // Upload sync filter, same JSON contract as lattice_db_set_sync_filter:
    // array of {"table": "...", "predicate": "..."} objects ("where_clause"
    // accepted as legacy alias). NULL = sync everything. NOTE: an empty
    // array means sync NOTHING (explicit empty whitelist).
    const char* sync_filter_json;

    // RESERVED for the unified-open work: must be NULL. Sync ids are
    // currently always derived by the library ("wss:<wss_endpoint>",
    // "ipc:<channel>" — see lattice_db_read_upload_floor); a non-NULL value
    // fails the open with LATTICE_ERROR_INVALID_ARGUMENT so that a future
    // override cannot be silently ignored by older libraries.
    const char* sync_id;

    // --- appended in 1.5.0 (older callers' struct_size stops before here) ---

    // Audit-history retention in seconds: applies when >= 0 (0 = keep
    // forever, the pre-1.5 behavior); sentinel -1 = keep the library default.
    int64_t audit_retention_seconds;

    // This database's own sync connections register as OBSERVER slots
    // (read-only dials excluded from compaction floors). Tri-state:
    // 1 = on, 0 = off, -1 = keep default.
    int32_t sync_is_observer;

    // --- appended in 3.1.2 / CAPI 1.1.0 (older callers' struct_size stops before here) ---

    int32_t target_schema_version;               // applies when >= 1; sentinel -1 (= 1)
    int32_t busy_timeout_ms;                     // applies when > 0; sentinel -1 (= 30000)
    int32_t uploads_enabled;                     // tri-state: 1 = on, 0 = download-only, -1 = keep default (1)
    int32_t sync_authentication_mode;            // 0 = bearer_token, 1 = transport_managed, -1 = keep default
    const char* websocket_sync_identity;         // stable peer identity (< 4092 bytes), NULL = derive from URL
    const char* pinned_server_certificate_sha256; // lowercase 64-hex SHA-256 of leaf DER, NULL = none
    int32_t create_if_missing;                   // tri-state: 1 = true, 0 = false, -1 = keep default (1)
    int32_t read_only;                           // tri-state: 1 = read-only, 0 = writable, -1 = keep default (0)

    // --- appended in 3.1.3 / CAPI 1.2.0 (older callers' struct_size stops before here) ---

    int32_t background_sync_managed;             // tri-state: 1 = managed (starts suspended), 0 = unmanaged, -1 = keep default (0)
    int32_t sync_autostart;                      // tri-state: 1 = autostart WSS on open, 0 = deferred until resume/connect, -1 = keep default (1)

    // --- appended in 4.0.0 / CAPI 1.3.0 (older callers' struct_size stops before here) ---

    int32_t local_history_mode;                  // 0 = none, 1 = bounded_header_ring, 2 = full_audit_log, -1 = keep default
    int64_t local_history_max_rows;              // ring cap (> 0) when local_history_mode == 1; sentinel -1 (= 8192)
} lattice_sync_options_t;

// Fill defaults: struct_size = sizeof(lattice_sync_options_t), every knob at
// its "keep the library default" sentinel, pointers NULL. No-op on NULL.
LATTICE_EXPORT void lattice_sync_options_init(lattice_sync_options_t* options);

// Create a database with schemas, scheduler, sync endpoint AND sync options.
// Identical to lattice_db_create_with_sync (which stays as-is per the
// additive policy) plus a trailing options struct. options may be NULL
// (all defaults — then this behaves exactly like create_with_sync).
// Pass NULL for wss_endpoint to disable WSS sync (tuning still applies to
// any IPC synchronizers created through other configuration).
// Returns NULL on failure; see lattice_last_error().
LATTICE_EXPORT lattice_db_t* lattice_db_create_with_sync_options(
    const char* path,
    const lattice_schema_t* schemas,
    size_t schema_count,
    lattice_scheduler_t* scheduler,
    const char* wss_endpoint,
    const char* authorization_token,
    const lattice_sync_options_t* options
);

// =============================================================================
// Sync Progress & Sync Observers
// =============================================================================

// Snapshot of sync progress, aggregated over ALL synchronizers attached to
// the database's path (WSS + IPC; the synchronizer may live on a sibling
// instance).
//
// SIZE-PREFIXED OUT-STRUCT: set struct_size to
// sizeof(lattice_sync_progress_t) before calling; the implementation writes
// min(struct_size, its own sizeof) bytes and sets struct_size to the number
// of bytes written.
typedef struct {
    size_t struct_size;
    int64_t pending_upload;  // entries awaiting upload in the current batch
    int64_t total_upload;    // total-upload snapshot at start of the batch
    int64_t acked;           // entries acknowledged by the peer
    int64_t received;        // cumulative downloaded entries applied
} lattice_sync_progress_t;

// Read current sync progress. A database with no sync configured returns
// LATTICE_OK with all counters zero.
LATTICE_EXPORT lattice_status_t lattice_db_get_sync_progress(lattice_db_t* db,
                                              lattice_sync_progress_t* progress);

// Sync observer callbacks. All fire on the synchronizer's own thread — do
// not block; marshal to your own thread/queue. The progress pointer is only
// valid for the duration of the callback (copy it out).
typedef void (*lattice_sync_progress_fn)(void* context,
                                         const lattice_sync_progress_t* progress);
typedef void (*lattice_sync_state_fn)(void* context, bool connected);
typedef void (*lattice_sync_error_fn)(void* context, const char* message);

// Register sync observers (established context + fn-pointer + destroy
// pattern). Returns an observer token (0 on failure). Multiple observers may
// be registered per database; tokens are shared across the three kinds and
// are removed with lattice_db_remove_sync_observer. destroy(context) is
// called when the observer is removed or the database is closed (it is NOT
// called if the last handle is released without lattice_db_close — remove
// observers or close the database before the final release).
//
// NOTE: sync callbacks are a single slot per underlying database instance;
// the C observers multiplex over that slot. Registering C observers replaces
// any callback installed directly on the same instance through another
// binding layer.
LATTICE_EXPORT uint64_t lattice_db_observe_sync_progress(
    lattice_db_t* db,
    void* context,
    lattice_sync_progress_fn callback,
    void (*destroy)(void*)
);

// connected=true when the sync transport connects, false when it drops.
LATTICE_EXPORT uint64_t lattice_db_observe_sync_state(
    lattice_db_t* db,
    void* context,
    lattice_sync_state_fn callback,
    void (*destroy)(void*)
);

// message is NUL-terminated and only valid for the duration of the callback.
LATTICE_EXPORT uint64_t lattice_db_observe_sync_error(
    lattice_db_t* db,
    void* context,
    lattice_sync_error_fn callback,
    void (*destroy)(void*)
);

// Remove a sync observer registered by any of the three functions above
// (no-op for unknown tokens). Calls the observer's destroy(context).
LATTICE_EXPORT void lattice_db_remove_sync_observer(lattice_db_t* db, uint64_t token);

// =============================================================================
// Database Detachment & Attach Errors
// =============================================================================

// Detach a previously attached database (inverse of lattice_db_attach).
// Idempotent: detaching a database that is not attached succeeds. Returns
// LATTICE_ERROR_DATABASE on failure with the reason in lattice_last_error()
// (also readable via lattice_db_last_attach_error).
LATTICE_EXPORT lattice_status_t lattice_db_detach(lattice_db_t* db, lattice_db_t* other);

// Reason for the most recent FAILED attach/detach on this database (a copy
// of the core's mutex-guarded accessor). Returns NULL when the most recent
// attach/detach succeeded (success clears it) or none has been attempted.
// The returned buffer is thread-local — copy it before the next C-API call
// on the same thread.
LATTICE_EXPORT const char* lattice_db_last_attach_error(lattice_db_t* db);

// =============================================================================
// Row Cache & Atomic Field Increment (per-object)
// =============================================================================

// Row cache: one-statement materialization of a MANAGED object's full row —
// field reads hit the snapshot instead of issuing one SELECT per column.
// The snapshot is as-of hydration/refresh; concurrent writers are invisible
// until lattice_object_refresh_row_cache. Writes through this object are
// write-through (read-your-writes holds). Any cache miss or type mismatch
// falls through to the live read — slower, never wrong. Enabling on an
// UNMANAGED object is a no-op (unmanaged objects are already value
// snapshots; is_row_cache_enabled stays false).
LATTICE_EXPORT lattice_status_t lattice_object_enable_row_cache(lattice_object_t* obj);
LATTICE_EXPORT lattice_status_t lattice_object_disable_row_cache(lattice_object_t* obj);
// Re-fetch the full row in one statement (the staleness escape hatch).
LATTICE_EXPORT lattice_status_t lattice_object_refresh_row_cache(lattice_object_t* obj);
LATTICE_EXPORT bool lattice_object_is_row_cache_enabled(lattice_object_t* obj);

// SQL-side atomic increment of an integer field: `SET field = field + delta`
// under the write lock — no read-modify-write race between concurrent
// writers. On an unmanaged object the in-memory value is incremented
// instead. `field` must be a schema column name, not user input (same
// interpolation convention as the query layer's filter clauses).
LATTICE_EXPORT lattice_status_t lattice_object_increment_int(lattice_object_t* obj,
                                              const char* field,
                                              int64_t delta);

// =============================================================================
// Statement Counters
// =============================================================================

// Process-global count of SQL statements issued through the database layer's
// public funnels, across ALL connections and databases. For statement-budget
// regression tests in bindings.
LATTICE_EXPORT uint64_t lattice_db_total_statement_count(void);

// Thread-local twin — exact budgets on single-threaded read paths.
LATTICE_EXPORT uint64_t lattice_db_thread_statement_count(void);

// =============================================================================
// WAL Checkpoint
// =============================================================================

// Checkpoint the WAL file. mode: 0 = PASSIVE (checkpoint what can be done
// without blocking readers/writers), 1 = TRUNCATE (checkpoint everything and
// truncate the WAL; silently partial under concurrent readers — the outcome
// is logged). Any other mode returns LATTICE_ERROR_INVALID_ARGUMENT.
LATTICE_EXPORT lattice_status_t lattice_db_checkpoint(lattice_db_t* db, int32_t mode);

// =============================================================================
// Sync Upload Floor (conformance/debug hook)
// =============================================================================

// Read the per-slot upload floor for a sync id from
// _lattice_replication_slots — the scan bound with the invariant that no
// entry pending for this sync_id has id <= floor. Sync ids are derived by
// the library: "wss:<wss_endpoint>" for the WSS synchronizer,
// "ipc:<channel>" for IPC synchronizers. Returns 0 when the slot does not
// exist (no floor advanced yet), -1 on invalid arguments or database error
// (see lattice_last_error()).
LATTICE_EXPORT int64_t lattice_db_read_upload_floor(lattice_db_t* db, const char* sync_id);

// =============================================================================
// Object-graph -> JSON (Detached snapshot backing)
// =============================================================================

// Serialize an object's data view - and its link graph, followed to
// max_depth hops - to a JSON string. This is the primitive a binding's
// Detached/detached(maxDepth) is built on.
//
// The output contract is PINNED to Swift's
// DynamicObject.jsonObject(maxDepth:) so all SDKs produce the same shape:
// - "globalId" / "id" keys when present.
// - primitives by declared column type: INTEGER -> number (bools are 0/1),
//   REAL -> number, BLOB -> base64 string, TEXT -> inlined as JSON when the
//   string's first character is '[' or '{' and it parses, else the raw
//   string. NULL/absent values omit the key. Vector columns are OMITTED.
// - geo_bounds: {"lat","lon"} for a point, else
//   {"minLat","maxLat","minLon","maxLon"}.
// - to-one links: recursed while max_depth > 0; at the boundary (or on a
//   revisit of an already-serialized object) they collapse to a
//   {"globalId": "..."} stub; absent links omit the key.
// - to-many lists: arrays of recursed elements while max_depth > 0, else a
//   {"count": n} summary; geo-bounds lists are {"geoBoundsCount": n}.
// - unions: {"unionRef": "<union row globalId>"}.
// - cycle-safe: revisited objects (keyed table:globalId) become stubs.
// - key ORDER within objects is unspecified; parse, don't string-compare.
//
// max_depth <= 0 serializes scalars only (links/lists collapse as above).
// Returns a malloc'd NUL-terminated string - free with lattice_string_free.
// Returns NULL on error (see lattice_last_error()).
LATTICE_EXPORT char* lattice_object_to_json(lattice_object_t* obj, int32_t max_depth);

// =============================================================================
// Extended Schema v2 (@NoHistory, @Union, Compound Constraints) & Union Access
// =============================================================================
//
// NOTE (docs/CAPI-STABILITY.md rule 3): lattice_property_t and lattice_schema_t
// are frozen without struct_size and are indexed as contiguous C arrays; NEVER
// append fields to them. Extended attributes (no_history, union_desc, compound
// constraints) ride these size-prefixed, stride-indexed v2 descriptors instead.

typedef struct {
    size_t struct_size;             // sizeof(lattice_union_case_value_t)
    const char* param_name;         // NULL or "" for unlabeled single payload
    lattice_column_type_t type;     // SQL column type (TEXT for embedded/links, native for scalars)
    bool is_link;                   // true = globalId reference to link_target
    const char* link_target;        // Target model table if is_link (else NULL)
} lattice_union_case_value_t;

typedef struct {
    size_t struct_size;             // sizeof(lattice_union_case_t)
    const char* case_name;
    const lattice_union_case_value_t* values;
    size_t value_count;
    size_t value_stride;            // sizeof(lattice_union_case_value_t)
} lattice_union_case_t;

typedef struct {
    size_t struct_size;             // sizeof(lattice_union_descriptor_t)
    const char* union_table_name;   // e.g. "_RoutingSignal", "_DistributedExecutionState"
    const lattice_union_case_t* cases;
    size_t case_count;
    size_t case_stride;             // sizeof(lattice_union_case_t)
} lattice_union_descriptor_t;

typedef struct {
    size_t struct_size;                         // sizeof(lattice_property_ext_t)
    lattice_property_t base;                    // Frozen v1 prefix
    bool no_history;                            // Maps to property_descriptor::no_history
    const lattice_union_descriptor_t* union_desc; // Non-NULL when base.kind == LATTICE_KIND_UNION
} lattice_property_ext_t;

typedef struct {
    size_t struct_size;                         // sizeof(lattice_schema_ext_t)
    const char* table_name;
    const lattice_property_ext_t* properties;   // Indexed via idx * property_stride
    size_t property_count;
    size_t property_stride;                     // sizeof(lattice_property_ext_t)
    const lattice_unique_constraint_t* constraints; // Optional compound / allows_upsert constraints
    size_t constraint_count;
} lattice_schema_ext_t;

typedef void (*lattice_migration_table_row_fn)(
    void* context,
    const char* table_name,
    const char* old_values_json,
    char** new_values_json
);

LATTICE_EXPORT void lattice_union_case_value_init(lattice_union_case_value_t* val);
LATTICE_EXPORT void lattice_union_case_init(lattice_union_case_t* uc);
LATTICE_EXPORT void lattice_union_descriptor_init(lattice_union_descriptor_t* desc);
LATTICE_EXPORT void lattice_property_ext_init(lattice_property_ext_t* prop);
LATTICE_EXPORT void lattice_schema_ext_init(lattice_schema_ext_t* schema);

LATTICE_EXPORT lattice_db_t* lattice_db_open_v2(
    const char* path,
    const lattice_schema_ext_t* schemas,
    size_t schema_count,
    size_t schema_stride,
    lattice_scheduler_t* scheduler,
    const char* wss_endpoint,
    const char* authorization_token,
    const lattice_sync_options_t* sync_options,
    const char* const* migration_tables,
    size_t migration_table_count,
    void* migration_context,
    lattice_migration_table_row_fn migration_fn
);

LATTICE_EXPORT lattice_object_t* lattice_object_create_with_schema_v2(
    const char* table_name,
    const lattice_property_ext_t* properties,
    size_t property_count,
    size_t property_stride
);

// Opaque union value builder & snapshot accessor (executes a single query per union read/write)
LATTICE_EXPORT lattice_union_value_t* lattice_union_value_create(const char* case_name);
LATTICE_EXPORT void lattice_union_value_release(lattice_union_value_t* uv);
LATTICE_EXPORT const char* lattice_union_value_get_case(const lattice_union_value_t* uv);
LATTICE_EXPORT bool lattice_union_value_has_field(const lattice_union_value_t* uv, const char* key);
LATTICE_EXPORT int64_t lattice_union_value_get_int(const lattice_union_value_t* uv, const char* key);
LATTICE_EXPORT double lattice_union_value_get_double(const lattice_union_value_t* uv, const char* key);
LATTICE_EXPORT const char* lattice_union_value_get_string(const lattice_union_value_t* uv, const char* key);
LATTICE_EXPORT size_t lattice_union_value_get_blob(const lattice_union_value_t* uv, const char* key,
                                                   uint8_t* buffer, size_t buffer_size);
LATTICE_EXPORT lattice_object_t* lattice_union_value_get_link(const lattice_union_value_t* uv, const char* key);
LATTICE_EXPORT void lattice_union_value_set_int(lattice_union_value_t* uv, const char* key, int64_t value);
LATTICE_EXPORT void lattice_union_value_set_double(lattice_union_value_t* uv, const char* key, double value);
LATTICE_EXPORT void lattice_union_value_set_string(lattice_union_value_t* uv, const char* key, const char* value);
LATTICE_EXPORT void lattice_union_value_set_blob(lattice_union_value_t* uv, const char* key,
                                                 const uint8_t* data, size_t size);
LATTICE_EXPORT void lattice_union_value_set_link(lattice_union_value_t* uv, const char* key, lattice_object_t* obj);

// Returns a newly allocated union value snapshot (NULL if unset / empty case_name); free with lattice_union_value_release.
LATTICE_EXPORT lattice_union_value_t* lattice_object_get_union(lattice_object_t* obj, const char* field);
LATTICE_EXPORT lattice_status_t lattice_object_set_union(lattice_object_t* obj, const char* field,
                                                         const lattice_union_value_t* uv);
LATTICE_EXPORT lattice_status_t lattice_object_clear_union(lattice_object_t* obj, const char* field);

// =============================================================================
// Managed Background Sync Lifecycle & Finite Sync (3.1.3 / CAPI 1.2.0)
// =============================================================================

// Outcome of one bounded finite sync attempt (`lattice_db_sync_once`).
typedef enum {
    LATTICE_SYNC_ONCE_COMPLETED = 0,         // Upload prefix + initial server catch-up replay confirmed
    LATTICE_SYNC_ONCE_BUDGET_EXHAUSTED = 1,  // Deadline expired or cancelled before confirmation (partial work may commit)
    LATTICE_SYNC_ONCE_ALREADY_RUNNING = 2,   // An active continuous or finite sync session already owns sync
    LATTICE_SYNC_ONCE_UNAVAILABLE = 3,       // Store closed or sync ownership currently held elsewhere
} lattice_sync_once_result_t;

// Create/cancel/release a thread-safe cancellation token for `lattice_db_sync_once`.
// Cancelling a token interrupts setup or an in-flight finite cycle immediately and
// still waits for native transport/SQLite settlement before `lattice_db_sync_once` returns.
LATTICE_EXPORT lattice_sync_cancellation_t* lattice_sync_cancellation_create(void);
LATTICE_EXPORT void lattice_sync_cancellation_cancel(lattice_sync_cancellation_t* token);
LATTICE_EXPORT bool lattice_sync_cancellation_is_cancelled(const lattice_sync_cancellation_t* token);
LATTICE_EXPORT void lattice_sync_cancellation_release(lattice_sync_cancellation_t* token);

// Returns true when `db` was opened with `background_sync_managed = 1`.
LATTICE_EXPORT bool lattice_db_is_background_sync_managed(lattice_db_t* db);

// Returns the currently active native background sync generation (0 when suspended or unmanaged).
LATTICE_EXPORT uint64_t lattice_db_current_background_sync_generation(lattice_db_t* db);

// Perform one bounded finite sync cycle (`maximum_duration_seconds` > 0 and finite).
// `cancellation` may be NULL when external cancellation is not needed.
// Always settles any owned private WSS transport and SQLite resources before returning.
LATTICE_EXPORT lattice_status_t lattice_db_sync_once(
    lattice_db_t* db,
    double maximum_duration_seconds,
    lattice_sync_cancellation_t* cancellation,
    lattice_sync_once_result_t* out_result
);

// Shorthand for `lattice_db_sync_once(db, maximum_duration_seconds, NULL, out_result)`.
LATTICE_EXPORT lattice_status_t lattice_sync_once(
    lattice_db_t* db,
    double maximum_duration_seconds,
    lattice_sync_once_result_t* out_result
);

// Suspend background/foreground WebSocket sync on `db`, settling any active managed
// generation and releasing sync file locks while preserving the open primary database handle.
LATTICE_EXPORT lattice_status_t lattice_db_suspend_background_sync(lattice_db_t* db);

// Resume continuous foreground WebSocket sync (and local managed maintenance) on `db`.
// If a finite `sync_once` cycle is currently active on `db`, settles it first before taking over.
LATTICE_EXPORT lattice_status_t lattice_db_resume_background_sync(lattice_db_t* db);

// Request cancellation of the currently active background sync generation on `db` (returns true if active).
LATTICE_EXPORT bool lattice_db_cancel_background_sync(lattice_db_t* db);

// =============================================================================
// ScopedLattice & Binary Sync v2 (4.0.0 / CAPI 1.3.0)
// =============================================================================
//
// Additive C11 surface for flattened single-store ScopedLattice views, dynamic
// scope subscription/eviction, binary `lattice.sync.v2` session control, and
// unlogged ephemeral sideband streaming (20 Hz LLM token deltas).
//
// All new pointer-structs carry `size_t struct_size` as their first member
// (docs/CAPI-STABILITY.md rule 3); always initialize them with the matching
// `_init()` helper.

// Local AuditLog history mode (Epoch 10 / 4.0.0, matches lattice::local_history_mode).
typedef enum {
    LATTICE_LOCAL_HISTORY_NONE = 0,
    LATTICE_LOCAL_HISTORY_BOUNDED_HEADER_RING = 1,
    LATTICE_LOCAL_HISTORY_FULL_AUDIT_LOG = 2,
} lattice_local_history_mode_t;

// Sync v2 authentication mode (matches wire_v2::auth_mode).
typedef enum {
    LATTICE_SYNC_V2_AUTH_BEARER = 0,
    LATTICE_SYNC_V2_AUTH_TRANSPORT_MANAGED = 1,
} lattice_sync_v2_auth_mode_t;

// Per-scope subscription state persisted in `_lattice_scopes.state`.
typedef enum {
    LATTICE_SCOPE_UNSUBSCRIBED = 0,
    LATTICE_SCOPE_SUBSCRIBING = 1,
    LATTICE_SCOPE_ACTIVE = 2,
    LATTICE_SCOPE_BOOTSTRAPPING = 3,
    LATTICE_SCOPE_DENIED = 4,
} lattice_scope_state_t;

// Configuration for enabling Sync v2 on an open database handle.
typedef struct {
    size_t struct_size;                           // set by lattice_sync_v2_options_init()
    const char* wss_endpoint;                     // WebSocket URL (e.g. "wss://.../sync/v2")
    int32_t auth_mode;                            // lattice_sync_v2_auth_mode_t (default bearer)
    const char* auth_token;                       // Bearer token (NULL/empty when transport_managed)
    const char* client_id;                        // Stable client/device identifier
    uint32_t actor_hash;                          // 0 = derive FNV-1a from client_id
    const uint8_t* schema_digest;                 // Optional schema digest bytes
    size_t schema_digest_size;                    // Byte length of schema_digest
    const char* pinned_server_certificate_sha256; // Optional lowercase 64-hex leaf cert pin
    uint32_t max_frame_bytes;                     // 0 = default (4 MiB)
    bool enable_zstd;                             // false by default
    bool enable_intern;                           // true by default
    bool auto_reconnect;                          // true by default
} lattice_sync_v2_options_t;

// Unlogged ephemeral delta payload (20 Hz LLM token / stdout streaming).
typedef struct {
    size_t struct_size;                           // set by lattice_ephemeral_delta_init()
    const char* scope_key;                        // Scope identifier (NUL-terminated)
    uint8_t stream_id[16];                        // Raw 16-byte RFC 4122 UUID
    uint64_t seq;                                 // Monotonic per-stream sequence number
    const uint8_t* payload;                       // Raw payload bytes
    size_t payload_size;                          // Byte length of payload
} lattice_ephemeral_delta_t;

// Snapshot of a single scope's local Sync v2 status.
typedef struct {
    size_t struct_size;                           // set by lattice_scope_status_init()
    uint64_t watermark_seq;                       // Highest contiguous applied server scope_seq
    int32_t state;                                // lattice_scope_state_t
    bool pinned;                                  // True if exempt from cold-scope LRU eviction
} lattice_scope_status_t;

// Callback invoked when an inbound EPHEMERAL_DELTA arrives on the Sync v2 transport.
// `delta` and its pointers are valid only for the duration of the callback.
typedef void (*lattice_ephemeral_delta_fn)(
    void* context,
    const lattice_ephemeral_delta_t* delta
);

// Struct initializers (no-op on NULL).
LATTICE_EXPORT void lattice_sync_v2_options_init(lattice_sync_v2_options_t* options);
LATTICE_EXPORT void lattice_ephemeral_delta_init(lattice_ephemeral_delta_t* delta);
LATTICE_EXPORT void lattice_scope_status_init(lattice_scope_status_t* status);

// Create a lightweight ScopedLattice view bound to `scope_key` (retains `db`).
// Caller must release with `lattice_scoped_release`. Returns NULL on error.
LATTICE_EXPORT lattice_scoped_t* lattice_scoped_create(lattice_db_t* db, const char* scope_key);
LATTICE_EXPORT void lattice_scoped_release(lattice_scoped_t* scoped);
LATTICE_EXPORT const char* lattice_scoped_get_scope_key(const lattice_scoped_t* scoped);
// Returns a retained handle to the underlying database; caller must release with lattice_db_release.
LATTICE_EXPORT lattice_db_t* lattice_scoped_get_db(lattice_scoped_t* scoped);

// Add an unmanaged object stamped into `scoped->scope_key`.
// Returns a retained handle to `obj` (caller releases), or NULL on error.
LATTICE_EXPORT lattice_object_t* lattice_scoped_add(lattice_scoped_t* scoped, lattice_object_t* obj);
LATTICE_EXPORT lattice_object_t* lattice_scoped_add_preserving_global_id(
    lattice_scoped_t* scoped,
    lattice_object_t* obj,
    const char* global_id
);

// Scoped query and count: automatically filters rows by `scopeKey = <scoped->scope_key>`
// whenever the target table carries a `scopeKey` column.
LATTICE_EXPORT lattice_results_t* lattice_scoped_query(
    lattice_scoped_t* scoped,
    const char* table_name,
    const char* where_clause,
    const char* order_by,
    int64_t limit,
    int64_t offset
);
LATTICE_EXPORT size_t lattice_scoped_count(
    lattice_scoped_t* scoped,
    const char* table_name,
    const char* where_clause
);

// Attach and start (or stop and detach) the binary Sync v2 engine on `db`.
// Uses the registered network factory (per-db or global) to obtain the WebSocket transport.
LATTICE_EXPORT lattice_status_t lattice_db_enable_sync_v2(
    lattice_db_t* db,
    const lattice_sync_v2_options_t* options
);
LATTICE_EXPORT lattice_status_t lattice_db_disable_sync_v2(lattice_db_t* db);

// Dynamically subscribe/unsubscribe one or more `scope_key`s on `db`.
// Works both when Sync v2 is active (transmits SUBSCRIBE/UNSUBSCRIBE) and offline
// (updates `_lattice_scopes` so subscriptions activate on connect).
LATTICE_EXPORT lattice_status_t lattice_sync_v2_subscribe(
    lattice_db_t* db,
    const char* const* scope_keys,
    size_t scope_count
);
LATTICE_EXPORT lattice_status_t lattice_sync_v2_unsubscribe(
    lattice_db_t* db,
    const char* const* scope_keys,
    size_t scope_count
);

// Outbox-suppressed local eviction of a cold scope (`EVICT != DELETE`):
// deletes local rows for `scope_key` across scoped tables, resets watermark to 0,
// and unsubscribes if active without emitting upstream deletes.
LATTICE_EXPORT lattice_status_t lattice_evict_scope(lattice_db_t* db, const char* scope_key);

// Send an unlogged EPHEMERAL_DELTA frame over Sync v2 (zero SQLite / outbox writes).
LATTICE_EXPORT lattice_status_t lattice_sync_v2_send_ephemeral(
    lattice_db_t* db,
    const lattice_ephemeral_delta_t* delta
);

// Observe inbound EPHEMERAL_DELTA frames (returns observer token, 0 on error).
LATTICE_EXPORT uint64_t lattice_sync_v2_observe_ephemeral(
    lattice_db_t* db,
    void* context,
    lattice_ephemeral_delta_fn callback,
    void (*destroy)(void*)
);
LATTICE_EXPORT void lattice_sync_v2_remove_ephemeral_observer(lattice_db_t* db, uint64_t token);

// Inspect persisted local watermark & state for `scope_key`.
LATTICE_EXPORT lattice_status_t lattice_sync_v2_get_scope_status(
    lattice_db_t* db,
    const char* scope_key,
    lattice_scope_status_t* out_status
);

// Mark or unmark `scope_key` as pinned (exempt from cold-scope LRU eviction).
LATTICE_EXPORT lattice_status_t lattice_sync_v2_set_scope_pinned(
    lattice_db_t* db,
    const char* scope_key,
    bool pinned
);

// Rotate credentials in-place without dropping the Sync v2 WebSocket connection.
LATTICE_EXPORT lattice_status_t lattice_sync_v2_refresh_auth(
    lattice_db_t* db,
    int32_t auth_mode,
    const char* auth_token
);

#ifdef __cplusplus
}
#endif

#endif // LATTICE_C_API_H
