#pragma once

#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "raft/log.h"
#include "raft/types.h"

namespace dkv::raft {

class RaftNode {
 public:
  RaftNode(NodeId self_id, std::vector<NodeId> peers);

  void tick();

  RequestVoteResponse handle_request_vote(const RequestVoteRequest& req);
  AppendEntriesResponse handle_append_entries(const AppendEntriesRequest& req);
  void handle_request_vote_response(const NodeId& voter_id, const RequestVoteResponse& res);
  void handle_append_entries_response(const NodeId& peer, const AppendEntriesResponse& res);

  std::optional<RequestVoteRequest> maybe_start_election();
  std::optional<AppendEntriesRequest> maybe_build_append_entries(const NodeId& peer) const;
  std::optional<AppendEntriesRequest> maybe_build_heartbeat(const NodeId& peer) const;
  std::optional<LogEntry> propose(const std::string& command);

  Role role() const;
  Term current_term() const;
  NodeId leader_id() const;
  LogIndex commit_index() const;
  LogIndex last_log_index() const;
  Term log_term_at(LogIndex index) const;
  std::optional<LogEntry> log_entry_at(LogIndex index) const;

 private:
  void become_follower(Term new_term, std::optional<NodeId> known_leader);
  void become_candidate();
  void become_leader();
  void advance_commit_index();
  std::size_t quorum_size() const;
  void reset_election_deadline();
  bool is_candidate_log_up_to_date(LogIndex other_last_index, Term other_last_term) const;

  NodeId self_id_;
  std::vector<NodeId> peers_;
  mutable std::mt19937 rng_;

  Role role_{Role::kFollower};
  Term current_term_{0};
  std::optional<NodeId> voted_for_;
  std::optional<NodeId> leader_id_;

  RaftLog log_;
  LogIndex commit_index_{0};

  std::unordered_map<NodeId, PeerProgress> peer_progress_;
  std::unordered_set<NodeId> votes_granted_;

  std::uint64_t ticks_{0};
  std::uint64_t election_deadline_{0};
  std::uint64_t heartbeat_interval_{2};
  std::uint64_t last_heartbeat_tick_{0};
};

}  // namespace dkv::raft
