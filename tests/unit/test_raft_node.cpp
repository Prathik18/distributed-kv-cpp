#include <gtest/gtest.h>

#include "raft/raft_node.h"

namespace {

std::optional<dkv::raft::RequestVoteRequest> wait_for_election(
    dkv::raft::RaftNode& node, dkv::raft::Term min_term = 1) {
  for (int i = 0; i < 120; ++i) {
    node.tick();
    auto req = node.maybe_start_election();
    if (req.has_value() && req->term >= min_term) {
      return req;
    }
  }
  return std::nullopt;
}

}  // namespace

TEST(RaftNodeTest, GrantsVoteForUpToDateCandidate) {
  dkv::raft::RaftNode node("node-1", {"node-2", "node-3"});

  const auto res = node.handle_request_vote(dkv::raft::RequestVoteRequest{
      .term = 0,
      .candidate_id = "node-2",
      .last_log_index = 0,
      .last_log_term = 0,
  });

  EXPECT_TRUE(res.vote_granted);
}

TEST(RaftNodeTest, AcceptsAppendEntriesFromNewLeaderTerm) {
  dkv::raft::RaftNode node("node-1", {"node-2", "node-3"});

  const auto res = node.handle_append_entries(dkv::raft::AppendEntriesRequest{
      .term = 1,
      .leader_id = "node-2",
      .prev_log_index = 0,
      .prev_log_term = 0,
      .entries = {},
      .leader_commit = 0,
  });

  EXPECT_TRUE(res.success);
  EXPECT_EQ(node.current_term(), 1);
  EXPECT_EQ(node.leader_id(), "node-2");
}

TEST(RaftNodeTest, ElectsLeaderAndReplicatesCommandToFollowers) {
  dkv::raft::RaftNode node1("node-1", {"node-2", "node-3"});
  dkv::raft::RaftNode node2("node-2", {"node-1", "node-3"});
  dkv::raft::RaftNode node3("node-3", {"node-1", "node-2"});

  const auto vote_req = wait_for_election(node1);
  ASSERT_TRUE(vote_req.has_value());

  const auto vote2 = node2.handle_request_vote(*vote_req);
  const auto vote3 = node3.handle_request_vote(*vote_req);
  node1.handle_request_vote_response("node-2", vote2);
  node1.handle_request_vote_response("node-3", vote3);
  EXPECT_TRUE(node1.role() == dkv::raft::Role::kLeader);

  const auto proposed = node1.propose("put:a:1");
  ASSERT_TRUE(proposed.has_value());
  EXPECT_EQ(proposed->index, 1);

  const auto ae2 = node1.maybe_build_append_entries("node-2");
  ASSERT_TRUE(ae2.has_value());
  const auto ae3 = node1.maybe_build_append_entries("node-3");
  ASSERT_TRUE(ae3.has_value());

  const auto resp2 = node2.handle_append_entries(*ae2);
  node1.handle_append_entries_response("node-2", resp2);
  const auto resp3 = node3.handle_append_entries(*ae3);
  node1.handle_append_entries_response("node-3", resp3);

  EXPECT_EQ(node1.commit_index(), 1);
  EXPECT_EQ(node2.last_log_index(), 1);
  EXPECT_EQ(node3.last_log_index(), 1);
}

TEST(RaftNodeTest, RepairsConflictingFollowerSuffixViaBacktracking) {
  dkv::raft::RaftNode node1("node-1", {"node-2", "node-3"});
  dkv::raft::RaftNode node2("node-2", {"node-1", "node-3"});
  dkv::raft::RaftNode node3("node-3", {"node-1", "node-2"});

  // Preload node2 with a divergent suffix (same current term, different log term at index 1).
  const auto preload_resp = node2.handle_append_entries(dkv::raft::AppendEntriesRequest{
      .term = 1,
      .leader_id = "seed-leader",
      .prev_log_index = 0,
      .prev_log_term = 0,
      .entries = {dkv::raft::LogEntry{.term = 9, .index = 1, .command = "put:stale:1"}},
      .leader_commit = 0,
  });
  ASSERT_TRUE(preload_resp.success);
  EXPECT_EQ(node2.last_log_index(), 1);
  EXPECT_EQ(node2.log_term_at(1), 9);

  // Preload node1 with authoritative history so leader starts with next_index=3 for peers.
  const auto preload_node1 = node1.handle_append_entries(dkv::raft::AppendEntriesRequest{
      .term = 1,
      .leader_id = "seed-leader",
      .prev_log_index = 0,
      .prev_log_term = 0,
      .entries = {
          dkv::raft::LogEntry{.term = 1, .index = 1, .command = "put:fresh:2"},
          dkv::raft::LogEntry{.term = 1, .index = 2, .command = "put:fresh:3"},
      },
      .leader_commit = 0,
  });
  ASSERT_TRUE(preload_node1.success);
  ASSERT_EQ(node1.last_log_index(), 2);

  // node1 becomes leader with node3's vote.
  const auto vote_req1 = wait_for_election(node1, 2);
  ASSERT_TRUE(vote_req1.has_value());
  const auto vote3_for_1 = node3.handle_request_vote(*vote_req1);
  node1.handle_request_vote_response("node-3", vote3_for_1);
  ASSERT_TRUE(node1.role() == dkv::raft::Role::kLeader);
  ASSERT_EQ(node1.current_term(), 2);

  // Leader retains the preloaded history.
  EXPECT_EQ(node1.log_term_at(1), 1);
  EXPECT_EQ(node1.log_term_at(2), 1);

  // Attempt 1: prev_log_index=2, follower is shorter, so it fails and leader backs off.
  auto ae_to_2 = node1.maybe_build_append_entries("node-2");
  ASSERT_TRUE(ae_to_2.has_value());
  auto resp_2 = node2.handle_append_entries(*ae_to_2);
  node1.handle_append_entries_response("node-2", resp_2);
  EXPECT_FALSE(resp_2.success);

  // Attempt 2: prev_log_index=1, term mismatch (leader term=1, follower term=9), fail again.
  ae_to_2 = node1.maybe_build_append_entries("node-2");
  ASSERT_TRUE(ae_to_2.has_value());
  resp_2 = node2.handle_append_entries(*ae_to_2);
  node1.handle_append_entries_response("node-2", resp_2);
  EXPECT_FALSE(resp_2.success);

  // Attempt 3: prev_log_index=0 succeeds; follower truncates and overwrites divergent suffix.
  ae_to_2 = node1.maybe_build_append_entries("node-2");
  ASSERT_TRUE(ae_to_2.has_value());
  resp_2 = node2.handle_append_entries(*ae_to_2);
  node1.handle_append_entries_response("node-2", resp_2);
  EXPECT_TRUE(resp_2.success);

  EXPECT_EQ(node2.last_log_index(), 2);
  EXPECT_EQ(node2.log_term_at(1), 1);
  EXPECT_EQ(node2.log_term_at(2), 1);
}

TEST(RaftNodeTest, SingleNodeSelfElectsAndCommitsImmediately) {
  dkv::raft::RaftNode solo("node-1", {});

  for (int i = 0; i < 200 && solo.role() != dkv::raft::Role::kLeader; ++i) {
    solo.tick();
    (void)solo.maybe_start_election();
  }
  ASSERT_TRUE(solo.role() == dkv::raft::Role::kLeader);

  const auto appended = solo.propose("put a 1");
  ASSERT_TRUE(appended.has_value());
  EXPECT_EQ(appended->index, 1);
  EXPECT_EQ(solo.commit_index(), 1);

  const auto entry = solo.log_entry_at(1);
  ASSERT_TRUE(entry.has_value());
  EXPECT_EQ(entry->command, "put a 1");
}
