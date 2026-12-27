#pragma once

#include "duckdb.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/scalar_function.hpp"
// DuckDB 2.0 defines the input and state types in table_function.hpp.
#if __has_include("duckdb/function/table_function_input.hpp")
#include "duckdb/function/table_function_input.hpp"
#endif
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "utf8proc_wrapper.hpp"
#ifdef SPLINK_NICKNAME_TEST_HEADER
#include SPLINK_NICKNAME_TEST_HEADER
#else
#include "nicknames/nickname_data.hpp"
#endif

#include <algorithm>
#include <cstring>
#include <iterator>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>

namespace duckdb {
namespace nicknames {

// Case and whitespace tables are frozen. Tiered dictionaries use utf8proc for NFC.
static uint32_t Decode(const char *data, idx_t size, idx_t &pos) {
	auto first = uint8_t(data[pos++]);
	if (first < 128) {
		return first;
	}
	idx_t count = first >= 0xc2 && first <= 0xdf   ? 1
	              : first <= 0xef && first >= 0xe0 ? 2
	              : first >= 0xf0 && first <= 0xf4 ? 3
	                                               : 0;
	if (!count || pos + count > size) {
		throw InvalidInputException("invalid UTF-8 input");
	}
	uint32_t cp = first & (0x7f >> (count + 1));
	for (idx_t i = 0; i < count; i++) {
		auto next = uint8_t(data[pos++]);
		if ((next & 0xc0) != 0x80) {
			throw InvalidInputException("invalid UTF-8 input");
		}
		cp = (cp << 6) | (next & 0x3f);
	}
	if (cp < (count == 1 ? 128U : count == 2 ? 2048U : 65536U) || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) {
		throw InvalidInputException("invalid UTF-8 input");
	}
	return cp;
}

static void Encode(uint32_t cp, string &out) {
	if (cp < 128) {
		out.push_back(char(cp));
	} else if (cp < 2048) {
		out.push_back(char(0xc0 | (cp >> 6)));
		out.push_back(char(0x80 | (cp & 63)));
	} else if (cp < 65536) {
		out.push_back(char(0xe0 | (cp >> 12)));
		out.push_back(char(0x80 | ((cp >> 6) & 63)));
		out.push_back(char(0x80 | (cp & 63)));
	} else {
		out.push_back(char(0xf0 | (cp >> 18)));
		out.push_back(char(0x80 | ((cp >> 12) & 63)));
		out.push_back(char(0x80 | ((cp >> 6) & 63)));
		out.push_back(char(0x80 | (cp & 63)));
	}
}

static uint32_t MapCharacter(uint32_t cp, const FrozenBehavior &behavior) {
	if (cp < 128) {
		return StringUtil::CharacterToLower(static_cast<char>(cp));
	}
	const auto end = behavior.characters + behavior.character_count;
	auto mapping = std::lower_bound(behavior.characters, end, cp,
	                                [](const CharacterMapping &entry, uint32_t key) { return entry.source < key; });
	return mapping != end && mapping->source == cp ? mapping->target : cp;
}

static string NormalizeName(const string_t &input, const FrozenBehavior &behavior) {
	const auto data = input.GetData();
	const auto size = input.GetSize();
	idx_t begin = 0, end = size;
	while (begin < end && data[begin] == ' ') {
		begin++;
	}
	while (end > begin && data[end - 1] == ' ') {
		end--;
	}
	string normalized(data + begin, end - begin);
	bool ascii = true;
	for (auto &c : normalized) {
		if (uint8_t(c) >= 128) {
			ascii = false;
			break;
		}
		c = StringUtil::CharacterToLower(c);
	}
	if (ascii) {
		return normalized;
	}
	normalized.clear();
	idx_t significant_end = 0;
	for (idx_t pos = 0; pos < size;) {
		auto cp = Decode(data, size, pos);
		if (std::binary_search(behavior.spaces, behavior.spaces + behavior.space_count, cp)) {
			if (!normalized.empty()) {
				Encode(cp, normalized);
			}
			continue;
		}
		Encode(MapCharacter(cp, behavior), normalized);
		significant_end = normalized.size();
	}
	normalized.resize(significant_end);
	return normalized;
}

static string Compose(const string &input) {
	std::unique_ptr<char, decltype(&free)> nfc(Utf8Proc::Normalize(input.data(), input.size()), free);
	if (!nfc) {
		throw InvalidInputException("Cannot normalize nickname");
	}
	return string(nfc.get());
}

// Final sigma depends on the nearest non-case-ignorable character on each side.
static bool CasedNeighbour(const string &text, idx_t pos, bool backwards) {
	while (backwards ? pos > 0 : pos < text.size()) {
		if (backwards) {
			do {
				pos--;
			} while (pos > 0 && (uint8_t(text[pos]) & 0xc0) == 0x80);
		}
		auto end = pos;
		auto cp = Decode(text.data(), text.size(), end);
		const auto range = std::upper_bound(std::begin(SIGMA_CONTEXT), std::end(SIGMA_CONTEXT), cp,
		                                    [](uint32_t key, const SigmaRange &entry) { return key < entry.start; });
		auto context = std::prev(range)->context;
		if (context >= 0) {
			return context == 1;
		}
		if (!backwards) {
			pos = end;
		}
	}
	return false;
}

static string NormalizeTiered(const string_t &input, const FrozenBehavior &behavior) {
	const auto data = input.GetData();
	auto size = input.GetSize();
	const auto type = Utf8Proc::Analyze(data, size);
	if (type == UnicodeType::INVALID) {
		throw InvalidInputException("invalid UTF-8 input");
	}
	auto is_space = [&](uint32_t cp) {
		return std::binary_search(behavior.spaces, behavior.spaces + behavior.space_count, cp);
	};
	if (std::memchr(data, 0, size)) {
		return {};
	}
	if (type == UnicodeType::ASCII) {
		idx_t begin = 0;
		while (begin < size && is_space(data[begin])) {
			begin++;
		}
		while (size > begin && is_space(data[size - 1])) {
			size--;
		}
		string text(data + begin, size - begin);
		for (auto &c : text) {
			c = StringUtil::CharacterToLower(c);
		}
		return text;
	}
	const auto text = Compose(input.GetString());
	string result;
	bool space = false;
	for (idx_t pos = 0; pos < text.size();) {
		const auto start = pos;
		auto cp = Decode(text.data(), text.size(), pos);
		if (is_space(cp)) {
			space = !result.empty();
			continue;
		}
		// Dictionary entries are single tokens.
		if (space) {
			return {};
		}
		if (cp == 0x130) { // Capital dotted I expands to two code points.
			result += "i\xcc\x87";
		} else if (cp == 0x3a3 && CasedNeighbour(text, start, true) && !CasedNeighbour(text, pos, false)) {
			Encode(0x3c2, result);
		} else {
			Encode(MapCharacter(cp, behavior), result);
		}
	}
	return Compose(result);
}

using Pair = std::pair<uint32_t, uint32_t>;
static std::set<Pair> Reconstruct(idx_t version) {
	const auto &descriptor = VERSIONS[version];
	auto pairs = descriptor.parent < 0 ? std::set<Pair> {} : Reconstruct(idx_t(descriptor.parent));
	for (idx_t i = 0; i < descriptor.remove_count; i++) {
		const auto &entry = REMOVALS[descriptor.remove_offset + i];
		if (pairs.erase({entry.name, entry.nickname}) != 1) {
			throw InternalException("Invalid nickname removal");
		}
	}
	for (idx_t i = 0; i < descriptor.add_count; i++) {
		const auto &entry = ADDITIONS[descriptor.add_offset + i];
		if (!pairs.emplace(entry.name, entry.nickname).second) {
			throw InternalException("Duplicate nickname addition");
		}
	}
	if (pairs.size() != descriptor.mapping_count) {
		throw InternalException("Invalid nickname mapping count");
	}
	return pairs;
}

struct NicknameLookup {
	explicit NicknameLookup(idx_t version)
	    : behavior(BEHAVIORS[VERSIONS[version].behavior]), tiered(VERSIONS[version].tiered),
	      values(LogicalType::LIST(LogicalType::VARCHAR),
	             (tiered ? 3 * tiered->count : VERSIONS[version].mapping_count) + 2) {
		if (tiered) {
			LoadTiered(*tiered);
		} else {
			LoadLegacy(version);
		}
		empty_index = tiered ? 3 * tiered->count : indices.size();
		null_index = empty_index + 1;
		FlatVector::SetSize(values, null_index + 1);
		values.SetValue(empty_index, Value::LIST(LogicalType::VARCHAR, vector<Value> {}));
		values.SetValue(null_index, Value(LogicalType::LIST(LogicalType::VARCHAR)));
	}

	void LoadTiered(const TierDictionary &dict) {
		indices.reserve(dict.count);
		for (idx_t i = 0; i < dict.count; i++) {
			indices.emplace(dict.names[i], i);
			auto edge = dict.offsets[i];
			vector<Value> children;
			// Edges are sorted strongest first, so each lower threshold extends the previous list.
			for (int tier = 3; tier >= 1; tier--) {
				while (edge < dict.offsets[i + 1] && dict.edges[edge].tier >= tier) {
					children.emplace_back(dict.names[dict.edges[edge].target]);
					edge++;
				}
				values.SetValue(ListIndex(i, tier), Value::LIST(LogicalType::VARCHAR, children));
			}
		}
	}

	void LoadLegacy(idx_t version) {
		auto pairs = Reconstruct(version);
		vector<Value> children;
		uint32_t previous = UINT32_MAX;
		for (const auto &pair : pairs) {
			if (pair.first != previous) {
				if (previous != UINT32_MAX) {
					values.SetValue(indices.size() - 1, Value::LIST(LogicalType::VARCHAR, std::move(children)));
					children = vector<Value> {};
				}
				indices.emplace(STRING_POOL + STRING_OFFSETS[pair.first], indices.size());
				previous = pair.first;
			}
			children.emplace_back(STRING_POOL + STRING_OFFSETS[pair.second]);
		}
		if (previous != UINT32_MAX) {
			values.SetValue(indices.size() - 1, Value::LIST(LogicalType::VARCHAR, std::move(children)));
		}
	}

	idx_t ListIndex(idx_t id, int tier) const {
		return tiered ? id * 3 + (3 - tier) : id;
	}

	idx_t Find(const string_t &name) const {
		auto found = indices.find(tiered ? NormalizeTiered(name, behavior) : NormalizeName(name, behavior));
		return found == indices.end() ? empty_index : found->second;
	}

	int32_t Tier(const string_t &a, const string_t &b) const {
		auto i = Find(a);
		auto j = Find(b);
		if (i == empty_index || j == empty_index || i == j) {
			return 0;
		}
		const auto offsets = tiered->offsets;
		if (offsets[i + 1] - offsets[i] > offsets[j + 1] - offsets[j]) {
			std::swap(i, j);
		}
		for (auto k = offsets[i]; k < offsets[i + 1]; k++) {
			if (tiered->edges[k].target == j) {
				return tiered->edges[k].tier;
			}
		}
		return 0;
	}

	const FrozenBehavior &behavior;
	const TierDictionary *tiered;
	std::unordered_map<string, idx_t> indices;
	Vector values;
	idx_t empty_index, null_index;
};

// Keep the cached vectors with the registered functions so they are released before DuckDB's allocator.
struct NicknameLookupCache : ScalarFunctionInfo {
	std::shared_ptr<const NicknameLookup> GetLookup(idx_t version) {
#ifdef SPLINK_NICKNAME_TEST_HEADER
		constexpr idx_t capacity = 1; // Exercise eviction while queries retain their bind data.
#else
		constexpr idx_t capacity = 4;
#endif
		std::lock_guard<std::mutex> guard(mutex);
		for (idx_t i = 0; i < cache.size(); i++) {
			if (cache[i].first == version) {
				auto entry = cache[i];
				cache.erase(cache.begin() + static_cast<ptrdiff_t>(i));
				cache.push_back(entry);
				return entry.second;
			}
		}
		auto lookup = std::make_shared<const NicknameLookup>(version);
		if (cache.size() == capacity) {
			cache.erase(cache.begin());
		}
		cache.emplace_back(version, lookup);
		return lookup;
	}

private:
	std::mutex mutex;
	vector<std::pair<idx_t, std::shared_ptr<const NicknameLookup>>> cache;
};

struct NicknameBindData : FunctionData {
	NicknameBindData(BindScalarFunctionInput &input, idx_t version_p, int tier_p)
	    : version(version_p), tier(tier_p),
	      lookup(input.GetBoundFunction().GetExtraFunctionInfo().Cast<NicknameLookupCache>().GetLookup(version)) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<NicknameBindData>(*this);
	}
	bool Equals(const FunctionData &other) const override {
		const auto &rhs = other.Cast<NicknameBindData>();
		return version == rhs.version && tier == rhs.tier;
	}
	idx_t version;
	int tier;
	std::shared_ptr<const NicknameLookup> lookup;
};

static string ReadOption(BindScalarFunctionInput &input, idx_t index, const char *name) {
	const auto &arg = *input.GetArguments()[index];
	if (!arg.IsFoldable()) {
		throw BinderException("%s must be a non-NULL constant resolved during binding", name);
	}
	auto value = arg.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT
	                 ? arg.Cast<BoundConstantExpression>().GetValue()
	                 : input.GetConstant(index);
	if (value.IsNull()) {
		throw BinderException("%s must be a non-NULL constant", name);
	}
	return value.GetValue<string>();
}

static optional_idx FindVersion(const string &requested) {
	for (idx_t i = 0; i < std::size(VERSIONS); i++) {
		if (requested == VERSIONS[i].version) {
			return i;
		}
	}
	return optional_idx();
}

static idx_t TieredVersion(BindScalarFunctionInput &input) {
	if (input.GetArguments().size() == 2) {
		return LATEST_TIERED_VERSION;
	}
	const auto requested = ReadOption(input, 2, "version");
	const auto version = FindVersion(requested);
	if (!version.IsValid()) {
		throw BinderException("unknown version '%s'; see nickname_lookup_versions()", requested);
	}
	if (!VERSIONS[version.GetIndex()].tiered) {
		throw BinderException("version '%s' does not support tiers", requested);
	}
	return version.GetIndex();
}

static unique_ptr<FunctionData> BindList(BindScalarFunctionInput &input) {
	const bool legacy_allowed = input.GetArguments().size() == 2;
	const auto arg = ReadOption(input, 1, legacy_allowed ? "minimum tier or version" : "minimum tier");
	const int tier = arg == "high" ? 3 : arg == "medium" ? 2 : arg == "low" ? 1 : 0;
	if (tier) {
		return make_uniq<NicknameBindData>(input, TieredVersion(input), tier);
	}
	if (legacy_allowed) {
		const auto version = FindVersion(arg);
		if (!version.IsValid()) {
			throw BinderException("unknown version or tier '%s'; expected a minimum tier ('high', 'medium', 'low') "
			                      "or a legacy version",
			                      arg);
		}
		if (!VERSIONS[version.GetIndex()].tiered) {
			return make_uniq<NicknameBindData>(input, version.GetIndex(), 0);
		}
	}
	throw BinderException("expected a minimum tier of 'high', 'medium' or 'low'");
}

static unique_ptr<FunctionData> BindTier(BindScalarFunctionInput &input) {
	return make_uniq<NicknameBindData>(input, TieredVersion(input), 0);
}

static const NicknameBindData &Options(ExpressionState &state) {
	return state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<NicknameBindData>();
}

static void ExecuteTier(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &lookup = *Options(state).lookup;
	BinaryExecutor::Execute<string_t, string_t, int32_t>(args.data[0], args.data[1], result,
	                                                     [&](string_t a, string_t b) { return lookup.Tier(a, b); });
}

static void Execute(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &bind = Options(state);
	const auto &lookup = *bind.lookup;
	UnifiedVectorFormat input;
	args.data[0].ToUnifiedFormat(input);
	const auto names = UnifiedVectorFormat::GetData<string_t>(input);
	SelectionVector selected(args.size());
	for (idx_t row = 0; row < args.size(); row++) {
		auto index = input.sel->get_index(row);
		idx_t match = lookup.null_index;
		if (input.validity.RowIsValid(index)) {
			auto id = lookup.Find(names[index]);
			match = id == lookup.empty_index ? id : lookup.ListIndex(id, bind.tier);
		}
		selected.set_index(row, match);
	}
	// Slice retains ownership of the immutable buffers even after cache eviction.
	result.Slice(lookup.values, selected, args.size());
}

struct VersionsState : GlobalTableFunctionState {
	idx_t position = 0;
};
static unique_ptr<FunctionData> VersionsBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                             vector<Identifier> &names) {
	for (const auto name : {"version", "upstream_repository", "upstream_commit", "source_file", "mapping_sha256",
	                        "behavior_id", "behavior_sha256"}) {
		names.emplace_back(name);
		types.push_back(LogicalType::VARCHAR);
	}
	names.emplace_back("mapping_count");
	types.push_back(LogicalType::BIGINT);
	return nullptr;
}
static unique_ptr<GlobalTableFunctionState> VersionsInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<VersionsState>();
}
static void VersionsExecute(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &position = input.global_state->Cast<VersionsState>().position;
	idx_t count = 0;
	while (position < std::size(VERSIONS) && count < STANDARD_VECTOR_SIZE) {
		const auto &v = VERSIONS[position++];
		const char *fields[] = {v.version,          v.repository, v.commit,
		                        v.source_file,      v.checksum,   BEHAVIORS[v.behavior].id,
		                        v.behavior_checksum};
		for (idx_t col = 0; col < std::size(fields); col++) {
			output.data[col].SetValue(count, fields[col] ? Value(fields[col]) : Value(LogicalType::VARCHAR));
		}
		output.data[7].SetValue(count++, Value::BIGINT(static_cast<int64_t>(v.mapping_count)));
	}
	for (auto &column : output.data) {
		FlatVector::SetSize(column, count);
	}
	output.CheckCardinality(count);
}

static void Register(ExtensionLoader &loader) {
	ScalarFunctionSet lists("_get_nicknames"), tiers("_nickname_tier");
	auto cache = make_shared_ptr<NicknameLookupCache>();
	for (idx_t arity : {2, 3}) {
		vector<LogicalType> arguments(arity, LogicalType::VARCHAR);
		ScalarFunction list(arguments, LogicalType::LIST(LogicalType::VARCHAR), Execute);
		list.SetBindCallback(BindList);
		list.SetExtraFunctionInfo(cache);
		list.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		list.SetFallible();
		lists.AddFunction(std::move(list));
		ScalarFunction tier(arguments, LogicalType::INTEGER, ExecuteTier);
		tier.SetBindCallback(BindTier);
		tier.SetExtraFunctionInfo(cache);
		tier.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		tier.SetFallible();
		tiers.AddFunction(std::move(tier));
	}
	loader.RegisterFunction(lists);
	loader.RegisterFunction(tiers);
	loader.RegisterFunction(TableFunction("nickname_lookup_versions", {}, VersionsExecute, VersionsBind, VersionsInit));
}

} // namespace nicknames
} // namespace duckdb
