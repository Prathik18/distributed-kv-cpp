#include "raft/log.h"

#include <algorithm>

namespace dkv::raft {

RaftLog::RaftLog() {
  entries_.push_back(LogEntry{
      .term = 0,
      .index = 0,
      .command = "",
  });
}

LogIndex RaftLog::last_index() const { return entries_.back().index; }

Term RaftLog::last_term() const { return entries_.back().term; }

Term RaftLog::term_at(const LogIndex index) const {
  if (index >= entries_.size()) {
    return 0;
  }
  return entries_.at(index).term;
}

bool RaftLog::contains(const LogIndex index, const Term term) const {
  return term_at(index) == term;
}

void RaftLog::append(const std::vector<LogEntry>& entries) {
  for (const auto& entry : entries) {
    if (entry.index <= last_index()) {
      continue;
    }
    entries_.push_back(entry);
  }
}

void RaftLog::truncate_suffix(const LogIndex index_inclusive) {
  if (index_inclusive == 0 || index_inclusive > last_index()) {
    return;
  }
  entries_.resize(static_cast<std::size_t>(index_inclusive));
}

std::vector<LogEntry> RaftLog::slice_from(const LogIndex index) const {
  if (index > last_index()) {
    return {};
  }
  const auto begin = entries_.begin() + static_cast<std::vector<LogEntry>::difference_type>(index);
  return std::vector<LogEntry>(begin, entries_.end());
}

std::optional<LogEntry> RaftLog::entry_at(const LogIndex index) const {
  if (index == 0 || index > last_index()) {
    return std::nullopt;
  }
  return entries_.at(index);
}

}  // namespace dkv::raft
