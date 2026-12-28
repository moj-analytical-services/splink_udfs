#pragma once
#include <cstdint>
#include <vector>
#include <cstddef>

namespace sg {
struct Edge {
	int64_t src, dst;
	double weight;
};
struct Member {
	int64_t node_id, cluster_id;
};
struct Options {
	double resolution = 0.5;
	int64_t seed = 42;
};
struct Result {
	std::vector<Member> members;
};
constexpr double BETA = 0.01;
constexpr int ITERATIONS = 2;
uint64_t mix64(uint64_t x);
uint64_t component_seed(int64_t seed, int64_t minimum_node);
void validate_options(const Options &options);
void validate_edge(const Edge &edge);
Result leiden(const Edge *edges, size_t count, const Options &options);
} // namespace sg
