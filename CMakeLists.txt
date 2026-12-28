cmake_minimum_required(VERSION 3.12)
project(splink_udfs LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# DuckDB helper macros (defined by the extension toolchain)
add_extension_definitions()

# ---- vendored deps ----
add_subdirectory(third_party/rapidfuzz EXCLUDE_FROM_ALL)

# Make headers under src/include available
include_directories(src/include)

# ---- sources ----
set(EXTENSION_SOURCES src/splink_udfs_extension.cpp)
include(cmake/LeidenEnabled.cmake)
if(SPLINK_ENABLE_LEIDEN)
  include(cmake/Leiden.cmake)
  list(APPEND EXTENSION_SOURCES src/leiden/leiden_scalar.cpp
       src/leiden/leiden_kernel.cpp src/leiden/memory.cpp)
endif()

# ---- build targets ----
build_static_extension(splink_udfs ${EXTENSION_SOURCES})

# Bake utf8proc into the side module and match DuckDB-WASM's i64 ABI.
if(EMSCRIPTEN)
  set(DUCKDB_EXTENSION_SPLINK_UDFS_LINKED_LIBS
      "$<TARGET_FILE:duckdb_utf8proc> -sWASM_BIGINT")

endif()

# Loadable (.so/.dylib/.duckdb_extension.wasm)
build_loadable_extension(splink_udfs "-warnings" ${EXTENSION_SOURCES})

# ---- link for native builds (non-WASM) ----
# Use the plain signature to stay consistent with DuckDB's macros.
target_link_libraries(splink_udfs_extension rapidfuzz::rapidfuzz
                      duckdb_utf8proc)
target_link_libraries(splink_udfs_loadable_extension rapidfuzz::rapidfuzz
                      duckdb_utf8proc)

if(SPLINK_ENABLE_LEIDEN)
  option(SPLINK_LEIDEN_DIAGNOSTICS
         "Expose test-only Leiden concurrency counters" OFF)
  foreach(target splink_udfs_extension splink_udfs_loadable_extension)
    target_link_libraries(${target} igraph)
    target_compile_definitions(
      ${target}
      PRIVATE SPLINK_ENABLE_LEIDEN
              $<$<BOOL:${SPLINK_LEIDEN_DIAGNOSTICS}>:SPLINK_LEIDEN_DIAGNOSTICS>)
  endforeach()
endif()

# ---- install ----
# Also install/export the rapidfuzz target so the export set is complete. (The
# real library target name exported by RapidFuzz is usually 'rapidfuzz'.)
install(
  TARGETS splink_udfs_extension rapidfuzz
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")

# Synthetic versions are exclusively for local ownership/delta tests.
set(SPLINK_NICKNAME_TEST_HEADER
    ""
    CACHE FILEPATH "Generated test-only nickname header")
if(SPLINK_NICKNAME_TEST_HEADER)
  target_compile_definitions(
    splink_udfs_extension
    PRIVATE SPLINK_NICKNAME_TEST_HEADER="${SPLINK_NICKNAME_TEST_HEADER}")
  target_compile_definitions(
    splink_udfs_loadable_extension
    PRIVATE SPLINK_NICKNAME_TEST_HEADER="${SPLINK_NICKNAME_TEST_HEADER}")
endif()
