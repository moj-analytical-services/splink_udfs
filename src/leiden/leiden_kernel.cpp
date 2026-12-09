#include "leiden_kernel.hpp"
#include "igraph_raii.hpp"
#include "memory.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>
#include <utility>
namespace sg {
// SplitMix64, fixed modulo-2^64 arithmetic; conversion of signed IDs preserves all bits.
uint64_t mix64(uint64_t x) {
	x += UINT64_C(0x9e3779b97f4a7c15);
	x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
	x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
	return x ^ (x >> 31);
}
uint64_t component_seed(int64_t seed, int64_t minimum_node) {
	return mix64(static_cast<uint64_t>(seed) ^ mix64(static_cast<uint64_t>(minimum_node)));
}
void validate_options(const Options &o) {
	if (!std::isfinite(o.resolution) || o.resolution <= 0) {
		throw std::invalid_argument("resolution must be finite and strictly positive");
	}
}
void validate_edge(const Edge &e) {
	if (e.src == e.dst) {
		throw std::invalid_argument("self-loops are not allowed");
	}
	if (!std::isfinite(e.weight) || e.weight < 0 || e.weight > 1) {
		throw std::invalid_argument("weight must be finite and in [0,1]");
	}
}
Result leiden(const Edge *input, size_t count, const Options &o) {
	validate_options(o);
	if (count > config().max_edges) {
		throw std::invalid_argument("component edge limit exceeded");
	}
	if (count > size_t(std::numeric_limits<igraph_int_t>::max() / 2)) {
		throw std::invalid_argument("igraph edge index overflow");
	}
	std::vector<Edge> edges;
	if (count) {
		edges.assign(input, input + count);
	}
	std::vector<int64_t> ids;
	ids.reserve(2 * count);
	for (auto &e : edges) {
		validate_edge(e);
		if (e.dst < e.src) {
			std::swap(e.src, e.dst);
		}
		ids.push_back(e.src);
		ids.push_back(e.dst);
	}
	std::sort(ids.begin(), ids.end());
	ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
	if (ids.size() > config().max_vertices || ids.size() > size_t(std::numeric_limits<igraph_int_t>::max())) {
		throw std::invalid_argument("component vertex limit exceeded");
	}
	std::sort(edges.begin(), edges.end(),
	          [](auto &a, auto &b) { return std::pair(a.src, a.dst) < std::pair(b.src, b.dst); });
	for (size_t i = 1; i < edges.size(); ++i) {
		if (edges[i].src == edges[i - 1].src && edges[i].dst == edges[i - 1].dst) {
			throw std::invalid_argument("duplicate undirected edge");
		}
	}
	Result result;
	if (ids.empty()) {
		return result;
	}
	ErrorScope errors;
	RngScope rng(component_seed(o.seed, ids.front()));
	IntVector endpoints(static_cast<igraph_int_t>(2 * count)), membership;
	RealVector weights(static_cast<igraph_int_t>(count));
	for (size_t i = 0; i < count; ++i) {
		VECTOR(endpoints.v)
		[2 * i] = static_cast<igraph_int_t>(std::lower_bound(ids.begin(), ids.end(), edges[i].src) - ids.begin());
		VECTOR(endpoints.v)
		[2 * i + 1] = static_cast<igraph_int_t>(std::lower_bound(ids.begin(), ids.end(), edges[i].dst) - ids.begin());
		VECTOR(weights.v)[i] = edges[i].weight;
	}
	Graph graph(endpoints, static_cast<igraph_int_t>(ids.size()));
	igraph_int_t clusters = 0;
	check(igraph_community_leiden_simple(&graph.g, &weights.v, IGRAPH_LEIDEN_OBJECTIVE_CPM, o.resolution, BETA, false,
	                                     ITERATIONS, &membership.v, &clusters, nullptr));
	if (igraph_vector_int_size(&membership.v) != static_cast<igraph_int_t>(ids.size())) {
		throw std::runtime_error("igraph returned invalid membership size");
	}
	std::vector<int64_t> minima(ids.size(), std::numeric_limits<int64_t>::max());
	for (size_t i = 0; i < ids.size(); ++i) {
		const auto c = VECTOR(membership.v)[i];
		if (c < 0 || static_cast<size_t>(c) >= ids.size()) {
			throw std::runtime_error("igraph returned invalid membership label");
		}
		minima[c] = std::min(minima[c], ids[i]);
	}
	result.members.reserve(ids.size());
	for (size_t i = 0; i < ids.size(); ++i) {
		result.members.push_back({ids[i], minima[VECTOR(membership.v)[i]]});
	}
	return result;
}
} // namespace sg
