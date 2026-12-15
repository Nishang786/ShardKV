#include "shardkv/raft.hpp"
#include <algorithm>
#include <stdexcept>

namespace shardkv {
Raft::Raft(Config config, Storage& storage)
    : config_(std::move(config)), storage_(storage), random_(config_.seed) {
  std::set<int> members(config_.members.begin(), config_.members.end());
  if (members.size() != config_.members.size() || !members.contains(config_.id) ||
      members.empty() || *members.begin() < 0 || config_.election_min <= config_.heartbeat * 3 ||
      config_.election_max < config_.election_min || config_.snapshot_threshold == 0)
    throw std::invalid_argument("Invalid Raft configuration");
  auto p = storage_.load();
  term_ = p.term;
  voted_for_ = p.voted_for;
  applied_ = commit_ = p.applied;
  snapshot_ = std::move(p.snapshot);
  log_ = std::move(p.log);
  if (applied_ < snapshot_.index || applied_ > last_index())
    throw std::runtime_error("Invalid persisted applied index");
  for (std::size_t i = 0; i < log_.size(); ++i) {
    if (log_[i].index != snapshot_.index + i + 1 || log_[i].term > term_)
      throw std::runtime_error("Invalid persisted log");
  }
  reset_election();
}
Term Raft::term_at(Index index) const {
  if (index == snapshot_.index) return snapshot_.term;
  if (index < snapshot_.index || index > last_index()) return 0;
  return entry_at(index).term;
}
const Entry& Raft::entry_at(Index index) const {
  return log_.at(static_cast<std::size_t>(index - snapshot_.index - 1));
}
void Raft::reset_election() {
  election_deadline_ = now_ + std::uniform_int_distribution<Millis>(config_.election_min, config_.election_max)(random_);
}
void Raft::send(int to, Json message) {
  message["from"] = config_.id;
  message["to"] = to;
  message["term"] = term_;
  outbox_.push_back(std::move(message));
}
void Raft::become_follower(Term term, int leader) {
  if (term > term_) {
    term_ = term;
    voted_for_ = -1;
    storage_.hard_state(term_, voted_for_);
  }
  role_ = Role::follower;
  leader_ = leader;
  votes_.clear();
  progress_.clear();
  reset_election();
}
void Raft::start_election() {
  role_ = Role::candidate;
  leader_ = -1;
  ++term_;
  voted_for_ = config_.id;
  storage_.hard_state(term_, voted_for_);
  votes_ = {config_.id};
  reset_election();
  if (votes_.size() > config_.members.size() / 2) { become_leader(); return; }
  for (int id : config_.members) if (id != config_.id)
    send(id, {{"type", "vote"}, {"last_index", last_index()}, {"last_term", term_at(last_index())}});
}
void Raft::become_leader() {
  role_ = Role::leader;
  leader_ = config_.id;
  progress_.clear();
  for (int id : config_.members) if (id != config_.id) progress_[id].next = last_index() + 1;
  // A current-term entry lets the new leader commit inherited entries safely.
  propose("noop");
  heartbeat_deadline_ = now_ + config_.heartbeat;
}
std::optional<Index> Raft::propose(const std::string& op, const std::string& key, const std::string& value) {
  if (role_ != Role::leader) return std::nullopt;
  if (op != "put" && op != "delete" && op != "noop") throw std::invalid_argument("Invalid operation");
  Entry entry{last_index() + 1, term_, op, key, value};
  storage_.replace_suffix(entry.index, {entry});
  log_.push_back(entry);
  advance_commit();
  broadcast();
  return entry.index;
}
void Raft::tick(Millis now) {
  now_ = now;
  if (role_ == Role::leader) {
    if (now_ >= heartbeat_deadline_) {
      for (auto& [id, p] : progress_) {
        (void)id;
        if (p.inflight && now_ - p.sent_at >= config_.rpc_timeout) p.inflight = false;
      }
      broadcast();
      heartbeat_deadline_ = now_ + config_.heartbeat;
    }
  } else if (now_ >= election_deadline_) start_election();
}
void Raft::broadcast() {
  for (int id : config_.members) if (id != config_.id) send_append(id);
}
void Raft::send_append(int to) {
  auto& p = progress_.at(to);
  if (p.inflight) return;
  p.inflight = true;
  p.sent_at = now_;
  ++p.sequence;
  if (p.next <= snapshot_.index) {
    send(to, {{"type", "snapshot"}, {"seq", p.sequence}, {"snapshot", snapshot_}});
    return;
  }
  std::vector<Entry> entries;
  for (Index i = p.next; i <= last_index() && entries.size() < 64; ++i) entries.push_back(entry_at(i));
  send(to, {{"type", "append"}, {"seq", p.sequence}, {"prev_index", p.next - 1},
            {"prev_term", term_at(p.next - 1)}, {"entries", entries}, {"commit", commit_}});
}
void Raft::receive(const Json& message, Millis now) {
  now_ = now;
  const int from = message.at("from").get<int>();
  if (message.at("to").get<int>() != config_.id || from == config_.id ||
      std::find(config_.members.begin(), config_.members.end(), from) == config_.members.end()) return;
  const auto type = message.at("type").get<std::string>();
  const Term term = message.at("term").get<Term>();
  if (term > term_) become_follower(term, -1);
  if (type == "vote") { on_vote(message); return; }
  if (type == "append") { on_append(message); return; }
  if (type == "snapshot") { on_snapshot(message); return; }
  if (term != term_) return;
  if (type == "vote_response" && role_ == Role::candidate && message.at("granted").get<bool>()) {
    votes_.insert(from);
    if (votes_.size() > config_.members.size() / 2) become_leader();
  } else if ((type == "append_response" || type == "snapshot_response") && role_ == Role::leader) on_response(message);
}
void Raft::on_vote(const Json& m) {
  bool grant = false;
  const int from = m.at("from").get<int>();
  const auto other = std::pair{m.at("last_term").get<Term>(), m.at("last_index").get<Index>()};
  const auto own = std::pair{term_at(last_index()), last_index()};
  if (m.at("term").get<Term>() == term_ && (voted_for_ == -1 || voted_for_ == from) && other >= own) {
    grant = true;
    voted_for_ = from;
    storage_.hard_state(term_, voted_for_);
    reset_election();
  }
  send(from, {{"type", "vote_response"}, {"granted", grant}});
}
void Raft::on_append(const Json& m) {
  const int from = m.at("from").get<int>();
  const Index prev = m.at("prev_index").get<Index>();
  auto reply = [&](bool ok, Index match, Index next) {
    send(from, {{"type", "append_response"}, {"seq", m.at("seq")}, {"ok", ok}, {"match", match}, {"next", next}});
  };
  if (m.at("term").get<Term>() < term_) { reply(false, 0, last_index() + 1); return; }
  if (role_ != Role::follower) become_follower(term_, from);
  leader_ = from;
  reset_election();
  if (prev < snapshot_.index) { reply(false, 0, snapshot_.index + 1); return; }
  if (prev > last_index()) { reply(false, 0, last_index() + 1); return; }
  if (term_at(prev) != m.at("prev_term").get<Term>()) {
    Index next = prev;
    const Term conflict = term_at(prev);
    while (next > snapshot_.index + 1 && term_at(next - 1) == conflict) --next;
    reply(false, 0, next);
    return;
  }
  const auto entries = m.at("entries").get<std::vector<Entry>>();
  for (std::size_t i = 0; i < entries.size(); ++i) {
    if (entries[i].index != prev + i + 1 || entries[i].term > term_ ||
        (entries[i].op != "put" && entries[i].op != "delete" && entries[i].op != "noop"))
      throw std::invalid_argument("Malformed append entries");
  }
  for (std::size_t i = 0; i < entries.size(); ++i) {
    const auto& entry = entries[i];
    if (entry.index <= last_index() && term_at(entry.index) == entry.term) continue;
    if (entry.index <= commit_) throw std::runtime_error("Raft safety violation: committed log conflict");
    std::vector<Entry> suffix(entries.begin() + static_cast<std::ptrdiff_t>(i), entries.end());
    storage_.replace_suffix(entry.index, suffix);
    log_.resize(static_cast<std::size_t>(entry.index - snapshot_.index - 1));
    log_.insert(log_.end(), suffix.begin(), suffix.end());
    break;
  }
  // Never apply an unverified suffix: an empty heartbeat only proves through prev.
  const Index match = prev + entries.size();
  commit_ = std::max(commit_, std::min(m.at("commit").get<Index>(), match));
  apply_committed();
  reply(true, match, match + 1);
}
void Raft::on_snapshot(const Json& m) {
  const int from = m.at("from").get<int>();
  if (m.at("term").get<Term>() < term_) {
    send(from, {{"type", "snapshot_response"}, {"seq", m.at("seq")}, {"ok", false}, {"match", 0}, {"next", last_index() + 1}});
    return;
  }
  if (role_ != Role::follower) become_follower(term_, from);
  leader_ = from;
  reset_election();
  auto snapshot = m.at("snapshot").get<Snapshot>();
  if (snapshot.index > applied_) {
    const bool retain = snapshot.index <= last_index() && term_at(snapshot.index) == snapshot.term;
    storage_.install(snapshot, retain);
    if (retain) log_.erase(log_.begin(), log_.begin() + static_cast<std::ptrdiff_t>(snapshot.index - snapshot_.index));
    else log_.clear();
    snapshot_ = std::move(snapshot);
    applied_ = commit_ = snapshot_.index;
  }
  send(from, {{"type", "snapshot_response"}, {"seq", m.at("seq")}, {"ok", true}, {"match", m.at("snapshot").at("index")}, {"next", 0}});
}
void Raft::on_response(const Json& m) {
  auto& p = progress_.at(m.at("from").get<int>());
  if (!p.inflight || m.at("seq").get<std::uint64_t>() != p.sequence) return;
  p.inflight = false;
  if (m.at("ok").get<bool>()) {
    p.match = std::max(p.match, m.at("match").get<Index>());
    p.next = p.match + 1;
    advance_commit();
    if (p.next <= last_index()) send_append(m.at("from").get<int>());
  } else {
    p.next = std::max(p.match + 1, std::min(p.next - 1, m.at("next").get<Index>()));
    send_append(m.at("from").get<int>());
  }
}
void Raft::advance_commit() {
  std::vector<Index> matches{last_index()};
  for (const auto& [id, p] : progress_) { (void)id; matches.push_back(p.match); }
  std::sort(matches.begin(), matches.end(), std::greater<>());
  const Index candidate = matches.at(config_.members.size() / 2);
  if (candidate > commit_ && term_at(candidate) == term_) {
    commit_ = candidate;
    apply_committed();
  }
}
void Raft::apply_committed() {
  std::vector<Entry> entries;
  for (Index index = applied_ + 1; index <= commit_; ++index) entries.push_back(entry_at(index));
  storage_.apply(entries);
  applied_ = commit_;
  if (applied_ - snapshot_.index >= config_.snapshot_threshold) {
    const Term term = term_at(applied_);
    auto snapshot = storage_.compact(applied_, term);
    log_.erase(log_.begin(), log_.begin() + static_cast<std::ptrdiff_t>(applied_ - snapshot_.index));
    snapshot_ = std::move(snapshot);
  }
}
std::vector<Json> Raft::drain() {
  std::vector<Json> result;
  result.swap(outbox_);
  return result;
}
Json Raft::status() const {
  Json peers = Json::object();
  for (const auto& [id, p] : progress_)
    peers[std::to_string(id)] = {{"next_index", p.next}, {"match_index", p.match}};
  return {{"id", config_.id}, {"role", role_ == Role::leader ? "leader" : role_ == Role::candidate ? "candidate" : "follower"},
          {"term", term_}, {"leader_id", leader_}, {"commit_index", commit_}, {"applied_index", applied_},
          {"last_log_index", last_index()}, {"snapshot_index", snapshot_.index}, {"log_entries", log_.size()}, {"peers", peers}};
}
} // namespace shardkv
