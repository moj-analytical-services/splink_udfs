set(BUILD_SHARED_LIBS OFF)
set(BUILD_TESTING OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(IGRAPH_ENABLE_TLS ON)
set(IGRAPH_INTEGER_SIZE 64)
foreach(dep ARPACK BLAS LAPACK GMP PLFIT)
  set(IGRAPH_USE_INTERNAL_${dep} ON)
endforeach()
foreach(feature OPENMP GRAPHML GLPK INFOMAP)
  set(IGRAPH_${feature}_SUPPORT OFF)
endforeach()
add_subdirectory("${splink_igraph_SOURCE_DIR}" "${splink_igraph_BINARY_DIR}" EXCLUDE_FROM_ALL)

# Its bundled object libraries are already in libigraph. Export the dependency
# chain with DuckDB so an installed duckdb_static needs no separate igraph package.
install(
  TARGETS igraph bliss cliquer cxsparse_vendored pcg prpack qhull_vendored
  EXPORT "${DUCKDB_EXPORT_SET}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
install(
  DIRECTORY "${splink_igraph_SOURCE_DIR}/include/" "${splink_igraph_BINARY_DIR}/include/"
  DESTINATION include/igraph
  FILES_MATCHING PATTERN "*.h")
