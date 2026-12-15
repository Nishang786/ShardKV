#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include <nlohmann/json.hpp>

namespace shardkv {
using Json = nlohmann::json;
using Index = std::uint64_t;
using Term = std::uint64_t;
using Millis = std::uint64_t;

struct Entry {
  Index index{};
  Term term{};
  std::string op;
  std::string key;
  std::string value;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Entry, index, term, op, key, value)

struct Snapshot {
  Index index{};
  Term term{};
  std::vector<std::pair<std::string, std::string>> rows;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Snapshot, index, term, rows)

struct Persistent {
  Term term{};
  int voted_for{-1};
  Index applied{};
  Snapshot snapshot;
  std::vector<Entry> log;
};
} // namespace shardkv
