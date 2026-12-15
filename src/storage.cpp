#include "shardkv/storage.hpp"
#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace shardkv {
namespace {
void checked(const rocksdb::Status& status) {
  if (!status.ok()) throw std::runtime_error("RocksDB: " + status.ToString());
}
std::string log_key(Index index) {
  std::ostringstream stream;
  stream << "l/" << std::hex << std::setw(16) << std::setfill('0') << index;
  return stream.str();
}
std::string read(rocksdb::DB& db, const std::string& key, const std::string& fallback) {
  std::string value;
  const auto status = db.Get(rocksdb::ReadOptions{}, key, &value);
  if (status.IsNotFound()) return fallback;
  checked(status);
  return value;
}
template<class Db>
void open_db(const rocksdb::Options& options, const std::string& path, std::unique_ptr<Db>& db) {
  if constexpr (requires { Db::Open(options, path, &db); }) {
    checked(Db::Open(options, path, &db));
  } else {
    Db* raw = nullptr;
    checked(Db::Open(options, path, &raw));
    db.reset(raw);
  }
}
}

Storage::Storage(const std::string& path, const std::string& identity) {
  rocksdb::Options options;
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_open_files = 128;
  options.write_buffer_size = 8 * 1024 * 1024;
  open_db(options, path, db_);
  const auto previous = read(*db_, "m/identity", "");
  if (!previous.empty() && previous != identity)
    throw std::runtime_error("Data directory belongs to a different node or membership");
  rocksdb::WriteBatch batch;
  batch.Put("m/identity", identity);
  write(batch);
}
Storage::~Storage() = default;

void Storage::write(rocksdb::WriteBatch& batch) {
  rocksdb::WriteOptions options;
  options.sync = true;
  checked(db_->Write(options, &batch));
}
Persistent Storage::load() const {
  Persistent p;
  p.term = std::stoull(read(*db_, "m/term", "0"));
  p.voted_for = std::stoi(read(*db_, "m/vote", "-1"));
  p.applied = std::stoull(read(*db_, "m/applied", "0"));
  p.snapshot = Json::parse(read(*db_, "m/snapshot", Json(Snapshot{}).dump())).get<Snapshot>();
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions{}));
  for (it->Seek("l/"); it->Valid() && it->key().starts_with("l/"); it->Next())
    p.log.push_back(Json::parse(it->value().ToString()).get<Entry>());
  checked(it->status());
  return p;
}
void Storage::hard_state(Term term, int voted_for) {
  rocksdb::WriteBatch batch;
  batch.Put("m/term", std::to_string(term));
  batch.Put("m/vote", std::to_string(voted_for));
  write(batch);
}
void Storage::replace_suffix(Index from, const std::vector<Entry>& entries) {
  rocksdb::WriteBatch batch;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions{}));
  for (it->Seek(log_key(from)); it->Valid() && it->key().starts_with("l/"); it->Next())
    batch.Delete(it->key());
  checked(it->status());
  for (const auto& entry : entries) batch.Put(log_key(entry.index), Json(entry).dump());
  write(batch);
}
void Storage::apply(const std::vector<Entry>& entries) {
  if (entries.empty()) return;
  rocksdb::WriteBatch batch;
  for (const auto& entry : entries) {
    if (entry.op == "put") batch.Put("d/" + entry.key, entry.value);
    else if (entry.op == "delete") batch.Delete("d/" + entry.key);
    else if (entry.op != "noop") throw std::runtime_error("Invalid committed operation");
  }
  batch.Put("m/applied", std::to_string(entries.back().index));
  write(batch);
}
std::optional<std::string> Storage::get(const std::string& key) const {
  std::string value;
  const auto status = db_->Get(rocksdb::ReadOptions{}, "d/" + key, &value);
  if (status.IsNotFound()) return std::nullopt;
  checked(status);
  return value;
}
std::vector<std::pair<std::string, std::string>> Storage::scan(
    const std::string& start, const std::string& end, std::size_t limit) const {
  std::vector<std::pair<std::string, std::string>> rows;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions{}));
  for (it->Seek("d/" + start); it->Valid() && it->key().starts_with("d/") && rows.size() < limit; it->Next()) {
    const auto key = it->key().ToString().substr(2);
    if (!end.empty() && key >= end) break;
    rows.emplace_back(key, it->value().ToString());
  }
  checked(it->status());
  return rows;
}
Snapshot Storage::compact(Index index, Term term) {
  Snapshot snapshot{index, term, scan("", "", std::numeric_limits<std::size_t>::max())};
  rocksdb::WriteBatch batch;
  batch.Put("m/snapshot", Json(snapshot).dump());
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions{}));
  const auto end = log_key(index);
  for (it->Seek("l/"); it->Valid() && it->key().starts_with("l/") && it->key().ToString() <= end; it->Next())
    batch.Delete(it->key());
  checked(it->status());
  write(batch);
  return snapshot;
}
void Storage::install(const Snapshot& snapshot, bool retain_suffix) {
  rocksdb::WriteBatch batch;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions{}));
  for (it->Seek("d/"); it->Valid() && it->key().starts_with("d/"); it->Next()) batch.Delete(it->key());
  checked(it->status());
  const auto end = log_key(snapshot.index);
  for (it->Seek("l/"); it->Valid() && it->key().starts_with("l/"); it->Next()) {
    if (!retain_suffix || it->key().ToString() <= end) batch.Delete(it->key());
  }
  checked(it->status());
  for (const auto& [key, value] : snapshot.rows) batch.Put("d/" + key, value);
  batch.Put("m/snapshot", Json(snapshot).dump());
  batch.Put("m/applied", std::to_string(snapshot.index));
  write(batch);
}
} // namespace shardkv
