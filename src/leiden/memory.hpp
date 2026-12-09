#pragma once
#include <cstddef>

namespace sg {
struct Config {
	std::size_t max_edges, max_vertices;
};
const Config &config();
} // namespace sg
