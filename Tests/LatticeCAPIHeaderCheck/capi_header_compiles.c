// capi_header_compiles.c — pins the C-ABI header to pure C11.
//
// lattice.h is consumed by ctypes (Python) and JNI/cinterop (Kotlin) callers
// that compile it as plain C. This translation unit is compiled as C11 (NOT
// C++) in its own C-only target (LatticeCAPIHeaderCheck — SwiftPM applies a
// C++ target's -std=c++20 unsafeFlags to C sources too, so the pin cannot
// live inside LatticeCoreTests directly); if anyone adds C++-isms, a
// C++-only type, or a missing include to the public header, the test suite
// stops building. The CAPISurface gtest calls the probe so a silently-dropped
// target would also fail at link time.
//
// (docs/CAPI-STABILITY.md — "header compiles as pure C11" policy.)

#include "capi_header_check.h"
#include "lattice.h"

#ifdef __cplusplus
#error "capi_header_compiles.c must be compiled as C, not C++"
#endif

#if !defined(__STDC_VERSION__) || __STDC_VERSION__ < 201112L
#error "lattice.h must compile under C11 (or newer)"
#endif

#if UINTPTR_MAX == 0xffffffffffffffffULL
_Static_assert(sizeof(lattice_property_t) == 48, "Frozen v1 lattice_property_t size changed");
_Static_assert(sizeof(lattice_unique_constraint_t) == 32, "Frozen v1 lattice_unique_constraint_t size changed");
_Static_assert(sizeof(lattice_schema_t) == 24, "Frozen v1 lattice_schema_t size changed");
_Static_assert(sizeof(lattice_knn_result_t) == 16, "Frozen v1 lattice_knn_result_t size changed");
#endif
_Static_assert(offsetof(lattice_sync_v2_options_t, struct_size) == 0, "CAPI 1.3.0 struct_size must be first");
_Static_assert(offsetof(lattice_ephemeral_delta_t, struct_size) == 0, "CAPI 1.3.0 struct_size must be first");
_Static_assert(offsetof(lattice_scope_status_t, struct_size) == 0, "CAPI 1.3.0 struct_size must be first");

int lattice_capi_header_compiles_as_c11(void) {
    // Touch representative public surface so the compiler fully type-checks
    // it. No lattice_* function is CALLED — this target does not link
    // LatticeCAPI; the header alone must be self-contained.
    lattice_property_t prop = {0};
    lattice_unique_constraint_t constraint = {0};
    lattice_schema_t schema = {0};
    lattice_knn_result_t knn = {0};
    lattice_union_case_value_t ucv = {0};
    lattice_union_case_t uc = {0};
    lattice_union_descriptor_t udesc = {0};
    lattice_property_ext_t prop_ext = {0};
    lattice_schema_ext_t schema_ext = {0};
    lattice_sync_v2_options_t v2_opts = {0};
    lattice_ephemeral_delta_t ephem = {0};
    lattice_scope_status_t scope_st = {0};
    lattice_sync_options_t sync_opts = {0};
    sync_opts.local_history_mode = LATTICE_LOCAL_HISTORY_BOUNDED_HEADER_RING;
    sync_opts.local_history_max_rows = 8192;

    lattice_status_t status = LATTICE_OK;
    lattice_column_type_t col = LATTICE_TYPE_BLOB;
    lattice_property_kind_t kind = LATTICE_KIND_UNION;
    lattice_distance_metric_t metric = LATTICE_DISTANCE_L1;
    lattice_websocket_state_t ws_state = LATTICE_WS_CLOSED;
    lattice_websocket_msg_type_t ws_msg = LATTICE_WS_MSG_BINARY;
    lattice_sync_once_result_t sync_res = LATTICE_SYNC_ONCE_COMPLETED;
    lattice_local_history_mode_t lh_mode = LATTICE_LOCAL_HISTORY_NONE;
    lattice_sync_v2_auth_mode_t v2_auth = LATTICE_SYNC_V2_AUTH_TRANSPORT_MANAGED;
    lattice_scope_state_t sc_state = LATTICE_SCOPE_ACTIVE;

    lattice_invoke_fn invoke = 0;
    lattice_table_observer_fn table_obs = 0;
    lattice_object_observer_fn object_obs = 0;
    lattice_migration_row_fn migration = 0;
    lattice_migration_table_row_fn migration_v2 = 0;
    lattice_create_websocket_fn create_ws = 0;
    lattice_ws_on_message_fn on_message = 0;
    lattice_ws_configure_pin_fn cfg_pin = 0;
    lattice_ws_on_destroy_fn on_destroy = 0;
    lattice_ephemeral_delta_fn on_ephem = 0;

    lattice_db_t* db = 0;
    lattice_object_t* obj = 0;
    lattice_results_t* results = 0;
    lattice_link_list_t* list = 0;
    lattice_union_value_t* uval = 0;
    lattice_scheduler_t* sched = 0;
    lattice_websocket_client_t* ws = 0;
    lattice_network_factory_t* factory = 0;
    lattice_sync_cancellation_t* sync_cancel = 0;
    lattice_scoped_t* scoped = 0;

    (void)prop; (void)constraint; (void)schema; (void)col; (void)kind;
    (void)ucv; (void)uc; (void)udesc; (void)prop_ext; (void)schema_ext;
    (void)v2_opts; (void)ephem; (void)scope_st; (void)sync_opts; (void)lh_mode; (void)v2_auth; (void)sc_state;
    (void)metric; (void)ws_state; (void)ws_msg; (void)db; (void)obj;
    (void)results; (void)list; (void)uval; (void)sched; (void)ws; (void)factory;
    (void)migration_v2; (void)cfg_pin; (void)on_destroy; (void)on_ephem;
    (void)sync_res; (void)sync_cancel; (void)scoped;

    int ok = (status == 0)
        && (LATTICE_ERROR_DATABASE == -4)
        && (LATTICE_CAPI_VERSION ==
            LATTICE_CAPI_VERSION_MAJOR * 1000000 +
            LATTICE_CAPI_VERSION_MINOR * 1000 +
            LATTICE_CAPI_VERSION_PATCH)
        && (sizeof(LATTICE_CAPI_VERSION_STRING) > 1)
        && !invoke && !table_obs && !object_obs && !migration
        && !create_ws && !on_message
        && (schema.property_count == 0)
        && (knn.distance == 0.0);
    return ok;
}
