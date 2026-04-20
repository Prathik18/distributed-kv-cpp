#pragma once

#include <optional>
#include <vector>

#include "raft/types.h"

namespace dkv::raft {

class RaftLog {
 public:
  RaftLog();

  LogIndex last_index() const;
  Term last_term() const;
  Term term_at(LogIndex index) const;
  bool contains(LogIndex index, Term term) const;

  void append(const std::vector<LogEntry>& entries);
  void truncate_suffix(LogIndex index_inclusive);
  std::vector<LogEntry> slice_from(LogIndex index) const;
  std::optional<LogEntry> entry_at(LogIndex index) const;

 private:
  std::vector<LogEntry> entries_;
};

}  // namespace dkv::raft
