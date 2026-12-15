#include "shardkv/http.hpp"
#include "shardkv/raft.hpp"
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <set>
#include <sstream>

namespace shardkv {
namespace {
static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> interrupted{false};
void signal_handler(int) { interrupted.store(true, std::memory_order_relaxed); }
Millis monotonic_ms() {
  return static_cast<Millis>(std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count());
}
[[noreturn]] void fatal(const std::exception& e) {
  std::cerr << "Fatal storage/consensus error; stopping to protect durable state: " << e.what() << '\n';
  std::_Exit(2);
}
std::map<int, Endpoint> parse_peers(const std::string& text) {
  std::map<int, Endpoint> peers;
  std::set<std::string> addresses;
  std::istringstream input(text);
  std::string item;
  while (std::getline(input, item, ',')) {
    auto equal = item.find('=');
    if (equal == std::string::npos) throw std::invalid_argument("Peers must be id=IPv4:port,...");
    std::size_t used = 0;
    const int id = std::stoi(item.substr(0, equal), &used);
    if (id < 0 || used != equal || peers.contains(id)) throw std::invalid_argument("Invalid or duplicate peer id");
    auto endpoint = Endpoint::parse(item.substr(equal + 1));
    if (!addresses.insert(endpoint.str()).second) throw std::invalid_argument("Duplicate peer address");
    peers.emplace(id, std::move(endpoint));
  }
  return peers;
}
void number(const Json& m, const char* field) {
  const auto& value = m.at(field);
  if ((!value.is_number_integer() && !value.is_number_unsigned()) ||
      (value.is_number_integer() && !value.is_number_unsigned() && value.get<std::int64_t>() < 0) ||
      value.get<std::uint64_t>() > (std::uint64_t{1} << 62))
    throw std::invalid_argument(std::string("Invalid nonnegative integer: ") + field);
}
void validate_rpc(const Json& m) {
  number(m, "from"); number(m, "to"); number(m, "term");
  (void)m.at("from").get<int>(); (void)m.at("to").get<int>();
  const auto type = m.at("type").get<std::string>();
  if (type == "vote") { number(m, "last_index"); number(m, "last_term"); }
  else if (type == "vote_response") { (void)m.at("granted").get<bool>(); }
  else if (type == "append") {
    number(m, "seq"); number(m, "prev_index"); number(m, "prev_term"); number(m, "commit");
    const auto& entries = m.at("entries");
    if (!entries.is_array() || entries.size() > 64) throw std::invalid_argument("Invalid append batch");
    Index expected = m.at("prev_index").get<Index>() + 1;
    for (const auto& entry : entries) {
      number(entry, "index"); number(entry, "term");
      auto e = entry.get<Entry>();
      if (e.index != expected++ || e.term > m.at("term").get<Term>() ||
          (e.op != "put" && e.op != "delete" && e.op != "noop")) throw std::invalid_argument("Invalid log entry");
    }
  } else if (type == "snapshot") {
    number(m, "seq");
    number(m.at("snapshot"), "index"); number(m.at("snapshot"), "term");
    const auto snapshot = m.at("snapshot").get<Snapshot>();
    if (snapshot.term > m.at("term").get<Term>()) throw std::invalid_argument("Invalid snapshot term");
    std::set<std::string> keys;
    for (const auto& row : snapshot.rows) if (!keys.insert(row.first).second) throw std::invalid_argument("Duplicate snapshot key");
  } else if (type == "append_response" || type == "snapshot_response") {
    number(m, "seq"); number(m, "match"); number(m, "next"); (void)m.at("ok").get<bool>();
  } else throw std::invalid_argument("Unknown Raft message");
}

class Node {
public:
  Node(Config config, const std::string& path, std::map<int, Endpoint> peers, bool faults, std::atomic<bool>& stop)
      : id_(config.id), peers_(std::move(peers)), faults_(faults), stop_(stop),
        storage_(path, identity()), raft_(config, storage_), outgoing_(4, 256) {
    // Rebase logical time before the driver starts (constructor deadlines start at zero).
    start_ = monotonic_ms();
    driver_ = std::thread([this] {
      while (!stop_.load()) {
        {
          std::lock_guard lock(mutex_);
          try { raft_.tick(now()); flush(); }
          catch (const std::exception& e) { fatal(e); }
        }
        cv_.notify_all();
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      cv_.notify_all();
    });
  }
  ~Node() {
    stop_.store(true);
    cv_.notify_all();
    driver_.join();
  }
  Response handle(const std::string& method, const std::string& path, const Json& body) {
    if (method == "GET" && (path == "/status" || path == "/health" || path == "/metrics")) {
      std::lock_guard lock(mutex_);
      auto status = raft_.status();
      status["address"] = peers_.at(id_).str();
      status["blocked_peers"] = blocked_;
      status["rpc_send_failures"] = failures_.load();
      status["client_requests"] = clients_.load();
      status["uptime_ms"] = now();
      return {200, std::move(status)};
    }
    if (method == "POST" && path == "/raft") {
      validate_rpc(body);
      std::lock_guard lock(mutex_);
      if (blocked_.contains(body.at("from").get<int>())) return {503, {{"error", "partitioned"}}};
      try { raft_.receive(body, now()); flush(); }
      catch (const std::exception& e) { fatal(e); }
      cv_.notify_all();
      return {200, {{"ok", true}}};
    }
    if (method == "POST" && path == "/admin/partition" && faults_) {
      auto blocked = body.at("blocked").get<std::set<int>>();
      for (int id : blocked) if (id == id_ || !peers_.contains(id)) throw std::invalid_argument("Unknown or self peer");
      std::lock_guard lock(mutex_);
      blocked_ = std::move(blocked);
      return {200, {{"blocked", blocked_}}};
    }
    if (method != "POST" || path != "/kv") return {404, {{"error", "unknown_route"}}};
    ++clients_;
    const auto op = body.at("op").get<std::string>();
    if (op != "put" && op != "get" && op != "delete" && op != "scan") throw std::invalid_argument("Unknown operation");
    const auto key = body.value("key", std::string{});
    const auto value = body.value("value", std::string{});
    const auto end = body.value("end", std::string{});
    const auto limit = body.value("limit", 100U);
    if (key.size() > 4096 || end.size() > 4096 || value.size() > 65536 || limit == 0 || limit > 10000)
      throw std::invalid_argument("Limits: keys 4 KiB, values 64 KiB, scan rows 1..10000");
    if (op != "scan" && !body.contains("key")) throw std::invalid_argument("Missing key");
    if (op == "put" && !body.contains("value")) throw std::invalid_argument("Missing value");
    std::unique_lock lock(mutex_);
    if (raft_.role() != Role::leader) return not_leader();
    if (raft_.last_index() - raft_.applied() >= 256) return {429, {{"error", "too_many_uncommitted_requests"}}};
    const Term term = raft_.term();
    Index index = 0;
    try {
      index = *raft_.propose(op == "get" || op == "scan" ? "noop" : op, key, value);
      flush();
    } catch (const std::exception& e) { fatal(e); }
    // Every read commits a current-term barrier, avoiding leases and clock assumptions.
    cv_.wait_for(lock, std::chrono::milliseconds(2000), [&] {
      return stop_.load() || raft_.term() != term || raft_.role() != Role::leader || raft_.applied() >= index;
    });
    if (raft_.term() != term || raft_.role() != Role::leader) return not_leader();
    if (stop_.load() || raft_.applied() < index)
      return {503, {{"error", "quorum_timeout"}, {"outcome", "unknown"}, {"index", index}}};
    Json result{{"ok", true}, {"index", index}, {"term", term}};
    try {
      if (op == "get") {
        auto found = storage_.get(key);
        result["found"] = found.has_value();
        if (found) result["value"] = *found;
      } else if (op == "scan") {
        result["rows"] = storage_.scan(key, end, limit);
      }
    } catch (const std::exception& e) { fatal(e); }
    return {200, std::move(result)};
  }
private:
  int id_;
  std::map<int, Endpoint> peers_;
  bool faults_;
  std::atomic<bool>& stop_;
  std::mutex mutex_;
  std::condition_variable cv_;
  std::set<int> blocked_;
  std::atomic<std::uint64_t> failures_{};
  std::atomic<std::uint64_t> clients_{};
  Storage storage_;
  Raft raft_;
  Millis start_{};
  WorkerPool outgoing_;
  std::thread driver_;
  Millis now() const { return monotonic_ms() - start_; }
  std::string identity() const {
    Json peers = Json::object();
    for (const auto& [id, endpoint] : peers_) peers[std::to_string(id)] = endpoint.str();
    return Json{{"id", id_}, {"members", peers}}.dump();
  }
  Response not_leader() const {
    const int leader = raft_.leader();
    return {409, {{"error", "not_leader"}, {"leader_id", leader},
                  {"leader", peers_.contains(leader) ? peers_.at(leader).str() : ""}}};
  }
  void flush() {
    for (auto& message : raft_.drain()) {
      const int to = message.at("to").get<int>();
      if (blocked_.contains(to)) continue;
      const auto endpoint = peers_.at(to);
      if (!outgoing_.submit([this, to, endpoint, message = std::move(message)] {
        { std::lock_guard lock(mutex_); if (blocked_.contains(to) || stop_.load()) return; }
        try {
          const auto response = request(endpoint, "POST", "/raft", message, 300);
          if (response.status != 200) ++failures_;
        } catch (const std::exception&) { ++failures_; }
      })) ++failures_;
    }
  }
};
}
} // namespace shardkv

int main(int argc, char** argv) {
  using namespace shardkv;
  try {
    std::map<std::string, std::string> args;
    bool faults = false;
    for (int i = 1; i < argc; ++i) {
      std::string arg = argv[i];
      if (arg == "--help") {
        std::cout << "shardkv --id 1 --listen 127.0.0.1:7101 --peers 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103 --data data/node1 [--snapshot-threshold 256] [--enable-faults]\n";
        return 0;
      }
      if (arg == "--enable-faults") { faults = true; continue; }
      if (arg != "--id" && arg != "--listen" && arg != "--peers" && arg != "--data" && arg != "--snapshot-threshold")
        throw std::invalid_argument("Unknown argument: " + arg);
      if (++i >= argc || args.contains(arg)) throw std::invalid_argument("Missing or duplicate argument: " + arg);
      args[arg] = argv[i];
    }
    Config config;
    config.id = std::stoi(args.at("--id"));
    const auto endpoint = Endpoint::parse(args.at("--listen"));
    auto peers = parse_peers(args.at("--peers"));
    if (!peers.contains(config.id) || peers.at(config.id).str() != endpoint.str())
      throw std::invalid_argument("Listen address must match this node in --peers");
    for (const auto& [id, peer] : peers) { (void)peer; config.members.push_back(id); }
    if (args.contains("--snapshot-threshold")) config.snapshot_threshold = std::stoull(args.at("--snapshot-threshold"));
    config.seed = std::random_device{}();
    const auto data = args.at("--data");
    std::filesystem::create_directories(data);
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);
    std::atomic<bool> stop{false};
    Node node(config, data, std::move(peers), faults, stop);
    std::jthread signal_monitor([&](std::stop_token token) {
      while (!token.stop_requested() && !stop.load()) {
        if (interrupted.load(std::memory_order_relaxed)) { stop.store(true); return; }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
    });
    std::cout << "ShardKV node " << config.id << " listening on " << endpoint.str() << " data=" << data << std::endl;
    serve(endpoint, [&](const auto& method, const auto& path, const auto& body) { return node.handle(method, path, body); }, stop);
    stop.store(true);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "shardkv: " << e.what() << '\n';
    return 1;
  }
}
