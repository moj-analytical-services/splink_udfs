include(FetchContent)

# Use a separate directory scope for igraph's build settings.
FetchContent_Declare(
  splink_igraph
  URL https://github.com/igraph/igraph/releases/download/1.0.1/igraph-1.0.1.tar.gz
  URL_HASH SHA256=969f2d7d22f67e788d8638c9a8c96615f50d7819c08978b3ef4a787bb6daa96c)
FetchContent_GetProperties(splink_igraph)
if(NOT splink_igraph_POPULATED)
  cmake_policy(PUSH)
  if(POLICY CMP0169)
    cmake_policy(SET CMP0169 OLD)
  endif()
  FetchContent_Populate(splink_igraph)
  cmake_policy(POP)
endif()
add_subdirectory(cmake/igraph)
