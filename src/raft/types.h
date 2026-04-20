#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace dkv::raft {

using NodeId = std::string;
using Term = std::uint64_t;
using LogIndex = std::uint64_t;

enum class Role {
  kFollower,
  kCandidate,
  kLeader,
};

struct LogEntry {
  Term term{0};
  LogIndex index{0};
  std::string command;
};

struct RequestVoteRequest {
  Term term{0};
  NodeId candidate_id;
  LogIndex last_log_index{0};
  Term last_log_term{0};
};

struct RequestVoteResponse {
  Term term{0};
  bool vote_granted{false};
};

struct AppendEntriesRequest {
  Term term{0};
  NodeId leader_id;
  LogIndex prev_log_index{0};
  Term prev_log_term{0};
  std::vector<LogEntry> entries;
  LogIndex leader_commit{0};
};

struct AppendEntriesResponse {
  Term term{0};
  bool success{false};
  LogIndex match_index{0};
};

struct PeerProgress {
  LogIndex next_index{1};
  LogIndex match_index{0};
};

}  // namespace dkv::raft
