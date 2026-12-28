#include "leiden_kernel.hpp"
#include "memory.hpp"

#include "duckdb.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar_function.hpp"

#include <limits>
#include <stdexcept>
#ifdef SPLINK_LEIDEN_DIAGNOSTICS
#include <atomic>
#endif

namespace duckdb {
namespace {

#ifdef SPLINK_LEIDEN_DIAGNOSTICS
std::atomic<int64_t> active {0}, peak {0};
struct ActiveCall {
	ActiveCall() {
		const auto current = ++active;
		auto previous = peak.load();
		while (previous < current && !peak.compare_exchange_weak(previous, current)) {
		}
	}
	~ActiveCall() {
		--active;
	}
};

void PeakCalls(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(Value::BIGINT(peak.exchange(0)), count_t(args.size()));
}
#endif

unique_ptr<FunctionData> BindLeiden(BindScalarFunctionInput &input) {
	auto fold = [&](const Expression &expr) {
		if (expr.HasParameter()) {
			throw ParameterNotResolvedException();
		}
		if (!expr.IsFoldable()) {
			throw BinderException("resolution and seed must be non-NULL query constants");
		}
		auto value = ExpressionExecutor::EvaluateScalar(input.GetClientContext(), expr);
		if (value.IsNull()) {
			throw BinderException("resolution and seed must be non-NULL query constants");
		}
		return value;
	};
	const auto &args = input.GetArguments();
	try {
		sg::validate_options({fold(*args[1]).GetValue<double>(), fold(*args[2]).GetValue<int64_t>()});
	} catch (const std::invalid_argument &error) {
		throw InvalidInputException("%s", error.what());
	}
	return nullptr;
}

void ExecuteLeiden(DataChunk &args, ExpressionState &, Vector &result) {
	if (args.size() == 0) {
		return;
	}
	const auto &lists = args.data[0];
	RecursiveUnifiedVectorFormat input;
	Vector::RecursiveToUnifiedFormat(lists, input);
	const auto &edges = input.children[0];
	const auto &src = edges.children[0].unified;
	const auto &dst = edges.children[1].unified;
	const auto &weight = edges.children[2].unified;
	const auto edge_count = ListVector::GetListSize(lists);
	const auto entries = UnifiedVectorFormat::GetData<list_entry_t>(input.unified);
	const auto sources = UnifiedVectorFormat::GetData<int64_t>(src);
	const auto destinations = UnifiedVectorFormat::GetData<int64_t>(dst);
	const auto weights = UnifiedVectorFormat::GetData<double>(weight);
	const sg::Options options {args.data[1].GetValue(0).GetValue<double>(),
	                           args.data[2].GetValue(0).GetValue<int64_t>()};

	result.SetVectorType(VectorType::FLAT_VECTOR);
	FlatVector::SetSize(result, args.size());
	auto output = FlatVector::GetDataMutable<list_entry_t>(result);
	idx_t total = 0;
	for (idx_t row = 0; row < args.size(); ++row) {
		const auto list_idx = input.unified.sel->get_index(row);
		output[row] = {total, 0};
		if (!input.unified.validity.RowIsValid(list_idx) || !entries[list_idx].length) {
			continue;
		}
		const auto entry = entries[list_idx];
		if (entry.length > sg::config().max_edges) {
			throw InvalidInputException("component edge limit exceeded");
		}
		if (entry.offset > edge_count || entry.length > edge_count - entry.offset) {
			throw InvalidInputException("invalid edge list bounds");
		}
		std::vector<sg::Edge> component;
		component.reserve(entry.length);
		for (idx_t i = entry.offset; i < entry.offset + entry.length; ++i) {
			const auto edge_idx = edges.unified.sel->get_index(i);
			// A sliced struct slices its children too. Use each child's own
			// selection with logical row i, not the struct validity index.
			const auto s = src.sel->get_index(i);
			const auto d = dst.sel->get_index(i);
			const auto w = weight.sel->get_index(i);
			if (!edges.unified.validity.RowIsValid(edge_idx) || !src.validity.RowIsValid(s) ||
			    !dst.validity.RowIsValid(d) || !weight.validity.RowIsValid(w)) {
				throw InvalidInputException("src, dst and weight must be non-NULL");
			}
			component.push_back({sources[s], destinations[d], weights[w]});
		}
		sg::Result membership;
		try {
#ifdef SPLINK_LEIDEN_DIAGNOSTICS
			const ActiveCall active_call;
#endif
			membership = sg::leiden(component.data(), component.size(), options);
		} catch (const std::invalid_argument &error) {
			throw InvalidInputException("%s", error.what());
		}
		const idx_t count = membership.members.size();
		if (count > std::numeric_limits<idx_t>::max() - total) {
			throw InvalidInputException("membership output size overflow");
		}
		const auto end = total + count;
		ListVector::Reserve(result, end);
		ListVector::SetListSize(result, end);
		auto &children = StructVector::GetEntries(ListVector::GetChildMutable(result));
		auto nodes = FlatVector::GetDataMutable<int64_t>(children[0]);
		auto clusters = FlatVector::GetDataMutable<int64_t>(children[1]);
		output[row].length = count;
		for (const auto &member : membership.members) {
			nodes[total] = member.node_id;
			clusters[total++] = member.cluster_id;
		}
	}
	ListVector::SetListSize(result, total);
}

} // namespace

void RegisterLeiden(ExtensionLoader &loader) {
	(void)sg::config();
	auto edges = LogicalType::LIST(LogicalType::STRUCT(
	    {{"src", LogicalType::BIGINT}, {"dst", LogicalType::BIGINT}, {"weight", LogicalType::DOUBLE}}));
	auto members =
	    LogicalType::LIST(LogicalType::STRUCT({{"node_id", LogicalType::BIGINT}, {"cluster_id", LogicalType::BIGINT}}));
	ScalarFunction function("leiden_cpm_list", {edges, LogicalType::DOUBLE, LogicalType::BIGINT}, members,
	                        ExecuteLeiden, BindLeiden);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	loader.RegisterFunction(function);
#ifdef SPLINK_LEIDEN_DIAGNOSTICS
	ScalarFunction diagnostic("leiden_take_peak_concurrent_calls", {}, LogicalType::BIGINT, PeakCalls);
	diagnostic.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(diagnostic);
#endif
}

} // namespace duckdb
