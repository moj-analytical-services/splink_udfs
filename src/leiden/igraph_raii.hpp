#pragma once
#include <igraph.h>
#include <stdexcept>
#include <string>
#if IGRAPH_THREAD_SAFE != 1
#error "splink_graph requires a TLS-enabled thread-safe igraph build"
#endif
namespace sg {
inline void check(igraph_error_t err) {
	if (err != IGRAPH_SUCCESS) {
		throw std::runtime_error(std::string("igraph: ") + igraph_strerror(err));
	}
}
struct ErrorScope {
	igraph_error_handler_t *previous;
	ErrorScope() : previous(igraph_set_error_handler(igraph_error_handler_ignore)) {
	}
	~ErrorScope() {
		igraph_set_error_handler(previous);
	}
	ErrorScope(const ErrorScope &) = delete;
};
struct RngScope {
	igraph_rng_t rng {};
	igraph_rng_t *previous = nullptr;
	explicit RngScope(uint64_t seed) {
		check(igraph_rng_init(&rng, &igraph_rngtype_pcg32));
		try {
			check(igraph_rng_seed(&rng, static_cast<igraph_uint_t>(seed)));
		} catch (...) {
			igraph_rng_destroy(&rng);
			throw;
		}
		previous = igraph_rng_set_default(&rng);
		// setup operates on our already-seeded RNG, never on the shared default.
		try {
			check(igraph_setup());
		} catch (...) {
			igraph_rng_set_default(previous);
			igraph_rng_destroy(&rng);
			throw;
		}
	}
	~RngScope() {
		igraph_rng_set_default(previous);
		igraph_rng_destroy(&rng);
	}
	RngScope(const RngScope &) = delete;
};
struct IntVector {
	igraph_vector_int_t v {};
	explicit IntVector(igraph_int_t n = 0) {
		check(igraph_vector_int_init(&v, n));
	}
	~IntVector() {
		igraph_vector_int_destroy(&v);
	}
	IntVector(const IntVector &) = delete;
};
struct RealVector {
	igraph_vector_t v {};
	explicit RealVector(igraph_int_t n = 0) {
		check(igraph_vector_init(&v, n));
	}
	~RealVector() {
		igraph_vector_destroy(&v);
	}
	RealVector(const RealVector &) = delete;
};
struct Graph {
	igraph_t g {};
	Graph(const IntVector &edges, igraph_int_t n) {
		check(igraph_create(&g, &edges.v, n, IGRAPH_UNDIRECTED));
	}
	~Graph() {
		igraph_destroy(&g);
	}
	Graph(const Graph &) = delete;
};
} // namespace sg
