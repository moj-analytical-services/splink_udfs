#include "memory.hpp"
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <string>

namespace sg {
namespace {
size_t env_limit(const char *name, size_t fallback) {
	auto s = std::getenv(name);
	if (!s) {
		return fallback;
	}
	std::string v(s);
	size_t end = 0;
	if (v.empty() || v[0] == '-') {
		throw std::runtime_error(std::string(name) + " must be a positive integer");
	}
	auto x = std::stoull(v, &end);
	if (!x || end != v.size() || x > std::numeric_limits<size_t>::max()) {
		throw std::runtime_error(std::string(name) + " must be a positive integer");
	}
	return size_t(x);
}
} // namespace
const Config &config() {
	static const Config c {env_limit("SPLINK_GRAPH_MAX_EDGES", 2000000),
	                       env_limit("SPLINK_GRAPH_MAX_VERTICES", 200000)};
	return c;
}
} // namespace sg
