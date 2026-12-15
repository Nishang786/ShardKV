#pragma once
#include "shardkv/storage.hpp"
#include <map>
#include <random>
#include <set>

namespace shardkv {
enum class Role { follower, candidate, leader };
struct Config {
  int id{};
  std::vector<int> members;
  Millis election_min{650};
  Millis election_max{1100};
  Millis heartbeat{100};
  Millis rpc_timeout{350};
  Index snapshot_threshold{256};
  std::uint64_t seed{};
};
// A single-threaded actor: logical time + inbound messages -> durable state + outbox.
// The server serializes all calls; tests drive the same actor without sockets.
class Raft {
public:
  Raft(Config config, Storage& storage);
  void tick(Millis now);
  void receive(const Json& message, Millis now);
  std::optional<Index> propose(const std::string& op, const std::string& key = "", const std::string& value = "");
  std::vector<Json> drain();
  Json status() const;
  Role role() const { return role_; }
  Term term() const { return term_; }
  Index applied() const { return applied_; }
  Index last_index() const { return snapshot_.index + log_.size(); }
  int leader() const { return leader_; }
  Term term_at(Index index) const;
private:
  struct Progress {
    Index next{1};
    Index match{};
    std::uint64_t sequence{};
    bool inflight{};
    Millis sent_at{};
  };
  Config config_;
  Storage& storage_;
  Role role_{Role::follower};
  Term term_{};
  int voted_for_{-1};
  int leader_{-1};
  Index commit_{};
  Index applied_{};
  Snapshot snapshot_;
  std::vector<Entry> log_;
  std::map<int, Progress> progress_;
  std::set<int> votes_;
  std::vector<Json> outbox_;
  std::mt19937_64 random_;
  Millis now_{};
  Millis election_deadline_{};
  Millis heartbeat_deadline_{};
  void reset_election();
  void become_follower(Term term, int leader);
  void start_election();
  void become_leader();
  void send(int to, Json message);
  void send_append(int to);
  void broadcast();
  void advance_commit();
  void apply_committed();
  const Entry& entry_at(Index index) const;
  void on_vote(const Json& message);
  void on_append(const Json& message);
  void on_snapshot(const Json& message);
  void on_response(const Json& message);
};
} // namespace shardkv
