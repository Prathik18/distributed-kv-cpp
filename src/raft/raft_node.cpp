#include "raft/raft_node.h"

#include <algorithm>

namespace dkv::raft {

namespace {
constexpr std::uint64_t kElectionMinTicks = 8;
constexpr std::uint64_t kElectionMaxTicks = 16;
}  // namespace

RaftNode::RaftNode(NodeId self_id, std::vector<NodeId> peers)
    : self_id_(std::move(self_id)), peers_(std::move(peers)), rng_(std::random_device{}()) {
  reset_election_deadline();
  for (const auto& peer : peers_) {
    peer_progress_.emplace(peer, PeerProgress{});
  }
}

void RaftNode::tick() {
  ++ticks_;

  if (role_ == Role::kLeader && (ticks_ - last_heartbeat_tick_) >= heartbeat_interval_) {
    last_heartbeat_tick_ = ticks_;
  }

  if (role_ != Role::kLeader && ticks_ >= election_deadline_) {
    become_candidate();
  }
}

RequestVoteResponse RaftNode::handle_request_vote(const RequestVoteRequest& req) {
  if (req.term < current_term_) {
    return RequestVoteResponse{.term = current_term_, .vote_granted = false};
  }

  if (req.term > current_term_) {
    become_follower(req.term, std::nullopt);
  }

  const bool can_vote = !voted_for_.has_value() || voted_for_.value() == req.candidate_id;
  const bool log_is_ok = is_candidate_log_up_to_date(req.last_log_index, req.last_log_term);

  if (can_vote && log_is_ok) {
    voted_for_ = req.candidate_id;
    reset_election_deadline();
    return RequestVoteResponse{.term = current_term_, .vote_granted = true};
  }

  return RequestVoteResponse{.term = current_term_, .vote_granted = false};
}

AppendEntriesResponse RaftNode::handle_append_entries(const AppendEntriesRequest& req) {
  if (req.term < current_term_) {
    return AppendEntriesResponse{
        .term = current_term_,
        .success = false,
        .match_index = log_.last_index(),
    };
  }

  if (req.term > current_term_ || role_ != Role::kFollower) {
    become_follower(req.term, req.leader_id);
  } else {
    leader_id_ = req.leader_id;
    reset_election_deadline();
  }

  if (!log_.contains(req.prev_log_index, req.prev_log_term)) {
    return AppendEntriesResponse{
        .term = current_term_,
        .success = false,
        .match_index = log_.last_index(),
    };
  }

  for (const auto& entry : req.entries) {
    if (entry.index <= log_.last_index() && log_.term_at(entry.index) != entry.term) {
      log_.truncate_suffix(entry.index);
      break;
    }
  }
  log_.append(req.entries);

  if (req.leader_commit > commit_index_) {
    commit_index_ = std::min(req.leader_commit, log_.last_index());
  }

  return AppendEntriesResponse{
      .term = current_term_,
      .success = true,
      .match_index = log_.last_index(),
  };
}

void RaftNode::handle_request_vote_response(const NodeId& voter_id, const RequestVoteResponse& res) {
  if (res.term > current_term_) {
    become_follower(res.term, std::nullopt);
    return;
  }
  if (role_ != Role::kCandidate || res.term != current_term_) {
    return;
  }
  if (!res.vote_granted) {
    return;
  }

  votes_granted_.insert(voter_id);
  if (votes_granted_.size() >= quorum_size()) {
    become_leader();
  }
}

void RaftNode::handle_append_entries_response(const NodeId& peer, const AppendEntriesResponse& res) {
  if (res.term > current_term_) {
    become_follower(res.term, std::nullopt);
    return;
  }
  if (role_ != Role::kLeader || res.term != current_term_) {
    return;
  }

  auto it = peer_progress_.find(peer);
  if (it == peer_progress_.end()) {
    return;
  }

  if (res.success) {
    it->second.match_index = res.match_index;
    it->second.next_index = res.match_index + 1;
    advance_commit_index();
    return;
  }

  if (it->second.next_index > 1) {
    --it->second.next_index;
  }
}

std::optional<RequestVoteRequest> RaftNode::maybe_start_election() {
  if (role_ != Role::kCandidate) {
    return std::nullopt;
  }
  return RequestVoteRequest{
      .term = current_term_,
      .candidate_id = self_id_,
      .last_log_index = log_.last_index(),
      .last_log_term = log_.last_term(),
  };
}

std::optional<AppendEntriesRequest> RaftNode::maybe_build_append_entries(const NodeId& peer) const {
  if (role_ != Role::kLeader) {
    return std::nullopt;
  }

  const auto it = peer_progress_.find(peer);
  if (it == peer_progress_.end()) {
    return std::nullopt;
  }

  const auto next_index = it->second.next_index;
  const auto prev_index = next_index - 1;
  return AppendEntriesRequest{
      .term = current_term_,
      .leader_id = self_id_,
      .prev_log_index = prev_index,
      .prev_log_term = log_.term_at(prev_index),
      .entries = log_.slice_from(next_index),
      .leader_commit = commit_index_,
  };
}

std::optional<AppendEntriesRequest> RaftNode::maybe_build_heartbeat(const NodeId& peer) const {
  auto req = maybe_build_append_entries(peer);
  if (!req.has_value()) {
    return std::nullopt;
  }
  req->entries.clear();
  return req;
}

std::optional<LogEntry> RaftNode::propose(const std::string& command) {
  if (role_ != Role::kLeader) {
    return std::nullopt;
  }

  const LogEntry entry{
      .term = current_term_,
      .index = log_.last_index() + 1,
      .command = command,
  };
  log_.append({entry});
  if (quorum_size() == 1) {
    commit_index_ = entry.index;
  }
  return entry;
}

Role RaftNode::role() const { return role_; }

Term RaftNode::current_term() const { return current_term_; }

NodeId RaftNode::leader_id() const { return leader_id_.value_or(""); }

LogIndex RaftNode::commit_index() const { return commit_index_; }

LogIndex RaftNode::last_log_index() const { return log_.last_index(); }

Term RaftNode::log_term_at(const LogIndex index) const { return log_.term_at(index); }

std::optional<LogEntry> RaftNode::log_entry_at(const LogIndex index) const { return log_.entry_at(index); }

void RaftNode::become_follower(const Term new_term, std::optional<NodeId> known_leader) {
  role_ = Role::kFollower;
  current_term_ = new_term;
  voted_for_.reset();
  leader_id_ = std::move(known_leader);
  votes_granted_.clear();
  reset_election_deadline();
}

void RaftNode::become_candidate() {
  role_ = Role::kCandidate;
  ++current_term_;
  voted_for_ = self_id_;
  leader_id_.reset();
  votes_granted_.clear();
  votes_granted_.insert(self_id_);
  reset_election_deadline();
  if (votes_granted_.size() >= quorum_size()) {
    become_leader();
  }
}

void RaftNode::become_leader() {
  role_ = Role::kLeader;
  leader_id_ = self_id_;
  last_heartbeat_tick_ = ticks_;
  for (auto& [_, progress] : peer_progress_) {
    progress.next_index = log_.last_index() + 1;
    progress.match_index = 0;
  }
  votes_granted_.clear();
}

void RaftNode::advance_commit_index() {
  std::vector<LogIndex> match_indexes;
  match_indexes.reserve(peer_progress_.size() + 1);
  match_indexes.push_back(log_.last_index());
  for (const auto& [_, progress] : peer_progress_) {
    match_indexes.push_back(progress.match_index);
  }

  std::sort(match_indexes.begin(), match_indexes.end(), std::greater<LogIndex>());
  const auto quorum_pos = quorum_size() - 1;
  const auto candidate = match_indexes.at(quorum_pos);

  if (candidate > commit_index_ && log_.term_at(candidate) == current_term_) {
    commit_index_ = candidate;
  }
}

std::size_t RaftNode::quorum_size() const { return (peers_.size() + 1) / 2 + 1; }

void RaftNode::reset_election_deadline() {
  std::uniform_int_distribution<std::uint64_t> dist(kElectionMinTicks, kElectionMaxTicks);
  election_deadline_ = ticks_ + dist(rng_);
}

bool RaftNode::is_candidate_log_up_to_date(const LogIndex other_last_index, const Term other_last_term) const {
  if (other_last_term != log_.last_term()) {
    return other_last_term > log_.last_term();
  }
  return other_last_index >= log_.last_index();
}

}  // namespace dkv::raft
