#pragma once
#include "shardkv/types.hpp"
#include <memory>
#include <optional>

namespace rocksdb { class DB; class WriteBatch; }
namespace shardkv {
// Every mutating method is a synchronous, atomic RocksDB WriteBatch.
// Called only by the serialized Raft actor.
class Storage {
public:
  Storage(const std::string& path, const std::string& identity);
  ~Storage();
  Storage(const Storage&) = delete;
  Storage& operator=(const Storage&) = delete;
  Persistent load() const;
  void hard_state(Term term, int voted_for);
  void replace_suffix(Index from, const std::vector<Entry>& entries);
  void apply(const std::vector<Entry>& entries);
  Snapshot compact(Index index, Term term);
  void install(const Snapshot& snapshot, bool retain_suffix);
  std::optional<std::string> get(const std::string& key) const;
  std::vector<std::pair<std::string, std::string>> scan(
      const std::string& start, const std::string& end, std::size_t limit) const;
private:
  std::unique_ptr<rocksdb::DB> db_;
  void write(rocksdb::WriteBatch& batch);
};
} // namespace shardkv
