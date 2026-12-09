# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
include("${CMAKE_CURRENT_LIST_DIR}/cmake/LeidenEnabled.cmake")
set(SPLINK_TEST_DIR "${CMAKE_CURRENT_LIST_DIR}/test/sql")
if(SPLINK_ENABLE_LEIDEN)
    # Include both test/sql and test/sql_native (DuckDB expects a /test/sql prefix).
    set(SPLINK_TEST_DIR "${CMAKE_CURRENT_LIST_DIR}/test")
endif()
duckdb_extension_load(splink_udfs
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
    TEST_DIR ${SPLINK_TEST_DIR}
)

# Any extra extensions that should be built
# e.g.: duckdb_extension_load(json)