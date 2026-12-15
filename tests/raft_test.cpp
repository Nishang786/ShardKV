#include "shardkv/raft.hpp"
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <unistd.h>

using namespace shardkv;
namespace {
#define CHECK(condition) do { if (!(condition)) throw std::runtime_error(std::string(__FILE__) + ":" + std::to_string(__LINE__) + ": " #condition); } while (false)
struct Cluster {
  std::filesystem::path root;
  std::vector<std::unique_ptr<Storage>> stores;
  std::vector<std::unique_ptr<Raft>> nodes;
  std::vector<Config> configs;
  std::set<int> isolated;
  Millis now{};
  std::mt19937_64 random{42};
  std::map<Term, int> elected_leaders;
  unsigned loss_percent{};
  explicit Cluster(int count = 3, Index threshold = 16) {
    static int sequence = 0;
    root = std::filesystem::temp_directory_path() / ("shardkv-test-" + std::to_string(::getpid()) + "-" + std::to_string(++sequence));
    std::filesystem::create_directories(root);
    for (int id = 0; id < count; ++id) {
      Config config;
      config.id = id;
      for (int peer = 0; peer < count; ++peer) config.members.push_back(peer);
      config.seed = static_cast<std::uint64_t>(id + 123);
      config.snapshot_threshold = threshold;
      configs.push_back(config);
      stores.push_back(std::make_unique<Storage>((root / std::to_string(id)).string(), std::to_string(id)));
      nodes.push_back(std::make_unique<Raft>(config, *stores.back()));
    }
  }
  ~Cluster() { nodes.clear(); stores.clear(); std::filesystem::remove_all(root); }
  void pump() {
    std::vector<Json> messages;
    for (auto& node : nodes) {
      auto out = node->drain();
      messages.insert(messages.end(), out.begin(), out.end());
    }
    int rounds = 0;
    while (!messages.empty()) {
      CHECK(++rounds < 1000);
      std::shuffle(messages.begin(), messages.end(), random);
      auto batch = std::move(messages);
      messages.clear();
      for (const auto& m : batch) {
        const auto from = m.at("from").get<int>();
        const auto to = m.at("to").get<int>();
        if (isolated.contains(from) || isolated.contains(to) || random() % 100 < loss_percent) continue;
        nodes.at(static_cast<std::size_t>(to))->receive(m, now);
        auto out = nodes.at(static_cast<std::size_t>(to))->drain();
        messages.insert(messages.end(), out.begin(), out.end());
      }
    }
    for (std::size_t id = 0; id < nodes.size(); ++id) {
      auto& node = nodes[id];
      const auto status = node->status();
      CHECK(node->applied() <= status.at("commit_index").get<Index>());
      CHECK(status.at("commit_index").get<Index>() <= node->last_index());
      if (node->role() == Role::leader) {
        const auto [it, inserted] = elected_leaders.emplace(node->term(), static_cast<int>(id));
        CHECK(inserted || it->second == static_cast<int>(id));
      }
    }
  }
  void run(Millis duration) {
    for (Millis elapsed = 0; elapsed < duration; elapsed += 10) {
      now += 10;
      for (auto& node : nodes) node->tick(now);
      pump();
    }
  }
  int leader() const {
    int leader = -1;
    for (std::size_t id = 0; id < nodes.size(); ++id)
      if (!isolated.contains(static_cast<int>(id)) && nodes[id]->role() == Role::leader) leader = static_cast<int>(id);
    CHECK(leader >= 0);
    return leader;
  }
  Index put(const std::string& key, const std::string& value) {
    auto& node = *nodes.at(static_cast<std::size_t>(leader()));
    const auto index = node.propose("put", key, value);
    CHECK(index.has_value());
    pump();
    run(120);
    CHECK(node.applied() >= *index);
    return *index;
  }
  void restart(int id) {
    const auto slot = static_cast<std::size_t>(id);
    nodes[slot].reset(); stores[slot].reset();
    stores[slot] = std::make_unique<Storage>((root / std::to_string(id)).string(), std::to_string(id));
    nodes[slot] = std::make_unique<Raft>(configs[slot], *stores[slot]);
  }
  void equal(const std::string& key, const std::optional<std::string>& expected) {
    for (auto& store : stores) CHECK(store->get(key) == expected);
  }
};
void basic() {
  Cluster c;
  c.run(2200);
  c.put("hello", "world");
  c.equal("hello", "world");
  c.put("", "");
  c.equal("", "");
  c.put(std::string("a\0b", 3), std::string("x\0y", 3));
  c.equal(std::string("a\0b", 3), std::string("x\0y", 3));
  auto& leader = *c.nodes[static_cast<std::size_t>(c.leader())];
  CHECK(leader.propose("delete", "hello").has_value());
  c.pump(); c.run(200);
  c.equal("hello", std::nullopt);
  c.put("b", "2"); c.put("c", "3");
  CHECK(c.stores[0]->scan("b", "d", 1).size() == 1);
  CHECK(c.stores[0]->scan("b", "c", 10) == (std::vector<std::pair<std::string, std::string>>{{"b", "2"}}));
}
void partition_and_conflict() {
  Cluster c;
  c.run(2200); c.put("safe", "acknowledged");
  const int old = c.leader();
  c.isolated.insert(old);
  auto& previous = *c.nodes[static_cast<std::size_t>(old)];
  const auto orphan = previous.propose("put", "orphan", "must not apply");
  CHECK(orphan.has_value());
  const auto barrier = previous.propose("noop");
  c.pump(); c.run(2400);
  CHECK(previous.applied() < *orphan);
  CHECK(previous.applied() < *barrier);
  CHECK(c.leader() != old);
  c.put("winner", "majority");
  c.isolated.clear(); c.run(2500);
  c.equal("safe", "acknowledged");
  c.equal("winner", "majority");
  c.equal("orphan", std::nullopt);
}
void snapshots_and_restart() {
  Cluster c(3, 8);
  c.run(2200);
  const int lagging = (c.leader() + 1) % 3;
  c.isolated.insert(lagging);
  for (int i = 0; i < 35; ++i) c.put("key" + std::to_string(i), std::to_string(i));
  CHECK(c.nodes[static_cast<std::size_t>(c.leader())]->status().at("snapshot_index").get<Index>() >= 32);
  c.isolated.clear(); c.run(5000);
  for (int i = 0; i < 35; ++i) c.equal("key" + std::to_string(i), std::to_string(i));
  CHECK(c.nodes[static_cast<std::size_t>(lagging)]->status().at("snapshot_index").get<Index>() >= 24);
  for (int i = 0; i < 3; ++i) c.restart(i);
  c.run(5000);
  for (int i = 0; i < 35; ++i) c.equal("key" + std::to_string(i), std::to_string(i));
  c.put("after-restart", "ok");
  c.equal("after-restart", "ok");
}
void vote_persistence() {
  Cluster c;
  Json vote{{"from", 1}, {"to", 0}, {"term", 9}, {"type", "vote"}, {"last_index", 0}, {"last_term", 0}};
  c.nodes[0]->receive(vote, 1);
  auto response = c.nodes[0]->drain();
  CHECK(response.size() == 1 && response[0].at("granted").get<bool>());
  c.restart(0);
  vote["from"] = 2;
  c.nodes[0]->receive(vote, 2);
  response = c.nodes[0]->drain();
  CHECK(response.size() == 1 && !response[0].at("granted").get<bool>());
  CHECK(c.nodes[0]->term() == 9);
}
void stale_and_duplicate_messages() {
  Cluster c;
  c.run(2200); c.put("protected", "value");
  const int leader = c.leader();
  const int follower = (leader + 1) % 3;
  const auto before = c.nodes[static_cast<std::size_t>(follower)]->status();
  Json stale{{"type", "append"}, {"from", leader}, {"to", follower}, {"term", 0},
             {"seq", 1}, {"prev_index", 0}, {"prev_term", 0}, {"entries", Json::array()}, {"commit", 0}};
  c.nodes[static_cast<std::size_t>(follower)]->receive(stale, c.now);
  c.nodes[static_cast<std::size_t>(follower)]->receive(stale, c.now);
  CHECK(c.nodes[static_cast<std::size_t>(follower)]->applied() == before.at("applied_index").get<Index>());
  c.pump(); c.run(200);
  c.equal("protected", "value");
}
void heartbeat_does_not_commit_unverified_suffix() {
  Cluster c;
  auto append = [](Term term, std::uint64_t seq, Index prev, Term prev_term, std::vector<Entry> entries, Index commit) {
    return Json{{"type", "append"}, {"from", 1}, {"to", 0}, {"term", term}, {"seq", seq},
                {"prev_index", prev}, {"prev_term", prev_term}, {"entries", entries}, {"commit", commit}};
  };
  c.nodes[0]->receive(append(2, 1, 0, 0, {{1, 1, "put", "safe", "yes"}, {2, 2, "put", "unsafe", "no"}}, 0), 1);
  CHECK(c.nodes[0]->applied() == 0);
  c.nodes[0]->receive(append(3, 2, 1, 1, {}, 2), 2);
  CHECK(c.nodes[0]->applied() == 1);
  CHECK(c.stores[0]->get("safe") == "yes");
  CHECK(!c.stores[0]->get("unsafe"));
  c.nodes[0]->receive(append(3, 3, 1, 1, {{2, 3, "put", "replacement", "yes"}}, 2), 3);
  CHECK(c.nodes[0]->applied() == 2);
  CHECK(c.stores[0]->get("replacement") == "yes");
  CHECK(!c.stores[0]->get("unsafe"));
}
void single_node() {
  Cluster c(1, 4);
  c.run(1500);
  for (int i = 0; i < 9; ++i) c.put("x", std::to_string(i));
  c.equal("x", "8");
  c.restart(0); c.run(2000);
  c.equal("x", "8");
}
void lossy_network() {
  Cluster c(3, 12);
  c.loss_percent = 15;
  c.run(5000);
  std::vector<int> acknowledged;
  for (int i = 0; i < 30; ++i) {
    int leader = -1;
    for (int attempt = 0; attempt < 100 && leader < 0; ++attempt) {
      for (int id = 0; id < 3; ++id) if (c.nodes[static_cast<std::size_t>(id)]->role() == Role::leader) leader = id;
      if (leader < 0) c.run(100);
    }
    CHECK(leader >= 0);
    const auto slot = static_cast<std::size_t>(leader);
    const auto key = "lossy-" + std::to_string(i);
    auto index = c.nodes[slot]->propose("put", key, std::to_string(i));
    CHECK(index.has_value());
    c.pump(); c.run(1500);
    if (c.stores[slot]->get(key) == std::to_string(i)) acknowledged.push_back(i);
  }
  c.loss_percent = 0;
  c.run(4000);
  CHECK(acknowledged.size() >= 20);
  for (int i : acknowledged) c.equal("lossy-" + std::to_string(i), std::to_string(i));
}
void identity_guard() {
  Cluster c(1);
  c.nodes[0].reset(); c.stores[0].reset();
  bool rejected = false;
  try { Storage wrong((c.root / "0").string(), "different-node"); }
  catch (const std::runtime_error&) { rejected = true; }
  CHECK(rejected);
}
}
int main() {
  int failures = 0;
  for (const auto& [name, test] : std::vector<std::pair<std::string, std::function<void()>>>{
      {"CRUD, binary keys, ordered scans", basic}, {"partition, read barrier, conflict repair", partition_and_conflict},
      {"snapshot transfer and full restart", snapshots_and_restart}, {"durable votes", vote_persistence},
      {"stale and duplicate RPCs", stale_and_duplicate_messages}, {"single-node recovery", single_node},
      {"heartbeat cannot commit an unverified suffix", heartbeat_does_not_commit_unverified_suffix},
      {"seeded loss and message reordering", lossy_network}, {"data directory identity guard", identity_guard}}) {
    try { test(); std::cout << "PASS " << name << '\n'; }
    catch (const std::exception& e) { ++failures; std::cerr << "FAIL " << name << ": " << e.what() << '\n'; }
  }
  return failures == 0 ? 0 : 1;
}
