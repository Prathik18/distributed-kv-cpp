#include "distributed/node_server.h"

#include <atomic>
#include <chrono>
#include <sstream>
#include <unordered_map>

#include <grpcpp/grpcpp.h>

#include "kv.grpc.pb.h"

namespace dkv::distributed {

namespace {

std::vector<std::string> split_ws(const std::string& line) {
  std::istringstream in(line);
  std::vector<std::string> out;
  std::string token;
  while (in >> token) {
    out.push_back(token);
  }
  return out;
}

}  // namespace

class NodeServer::Impl {
 public:
  explicit Impl(NodeServerConfig config)
      : config_(std::move(config)), raft_(config_.node_id, peer_ids(config_.peers)) {}

  bool start() {
    for (const auto& peer : config_.peers) {
      auto channel = grpc::CreateChannel(peer.address, grpc::InsecureChannelCredentials());
      peer_stubs_.emplace(peer.node_id, dkv::RaftService::NewStub(channel));
    }
    if (!config_.shardctl_address.empty()) {
      auto channel = grpc::CreateChannel(config_.shardctl_address, grpc::InsecureChannelCredentials());
      shardctl_stub_ = dkv::ShardControllerService::NewStub(channel);
    }

    grpc::ServerBuilder builder;
    builder.AddListeningPort(config_.listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&raft_service_);
    builder.RegisterService(&kv_service_);
    server_ = builder.BuildAndStart();
    if (!server_) {
      return false;
    }

    raft_service_.bind(this);
    kv_service_.bind(this);

    running_.store(true);
    tick_thread_ = std::thread([this]() { run_tick_loop(); });
    return true;
  }

  void wait() {
    if (server_) {
      server_->Wait();
    }
  }

  void stop() {
    running_.store(false);
    if (tick_thread_.joinable()) {
      tick_thread_.join();
    }
    if (server_) {
      server_->Shutdown();
    }
  }

  ~Impl() { stop(); }

 private:
  static std::vector<std::string> peer_ids(const std::vector<PeerConfig>& peers) {
    std::vector<std::string> ids;
    ids.reserve(peers.size());
    for (const auto& peer : peers) {
      ids.push_back(peer.node_id);
    }
    return ids;
  }

  void apply_committed_locked() {
    while (last_applied_ < raft_.commit_index()) {
      ++last_applied_;
      const auto entry = raft_.log_entry_at(last_applied_);
      if (!entry.has_value()) {
        continue;
      }
      const auto parts = split_ws(entry->command);
      if (parts.empty()) {
        continue;
      }
      if (parts[0] == "put" && parts.size() >= 3) {
        kv_store_[parts[1]] = parts[2];
      } else if (parts[0] == "del" && parts.size() >= 2) {
        kv_store_.erase(parts[1]);
      }
    }
  }

  bool key_owned_by_this_node(const std::string& key, std::string* owner_id, std::string* owner_addr) {
    if (!shardctl_stub_) {
      return true;
    }
    dkv::RouteKeyRequest req;
    req.set_key(key);
    dkv::RouteKeyResponse resp;
    grpc::ClientContext ctx;
    const auto status = shardctl_stub_->RouteKey(&ctx, req, &resp);
    if (!status.ok() || !resp.ok()) {
      return false;
    }
    if (owner_id != nullptr) {
      *owner_id = resp.node_id();
    }
    if (owner_addr != nullptr) {
      *owner_addr = resp.address();
    }
    return resp.node_id() == config_.node_id;
  }

  class RaftServiceImpl final : public dkv::RaftService::Service {
   public:
    void bind(Impl* owner) { owner_ = owner; }

    grpc::Status RequestVote(grpc::ServerContext*, const dkv::RequestVoteRequest* req,
                             dkv::RequestVoteResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      auto out = owner_->raft_.handle_request_vote(dkv::raft::RequestVoteRequest{
          .term = req->term(),
          .candidate_id = req->candidate_id(),
          .last_log_index = req->last_log_index(),
          .last_log_term = req->last_log_term(),
      });
      resp->set_term(out.term);
      resp->set_vote_granted(out.vote_granted);
      return grpc::Status::OK;
    }

    grpc::Status AppendEntries(grpc::ServerContext*, const dkv::AppendEntriesRequest* req,
                               dkv::AppendEntriesResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      std::vector<dkv::raft::LogEntry> entries;
      entries.reserve(static_cast<std::size_t>(req->entries_size()));
      for (const auto& in_entry : req->entries()) {
        entries.push_back(dkv::raft::LogEntry{
            .term = in_entry.term(),
            .index = in_entry.index(),
            .command = in_entry.command(),
        });
      }
      auto out = owner_->raft_.handle_append_entries(dkv::raft::AppendEntriesRequest{
          .term = req->term(),
          .leader_id = req->leader_id(),
          .prev_log_index = req->prev_log_index(),
          .prev_log_term = req->prev_log_term(),
          .entries = std::move(entries),
          .leader_commit = req->leader_commit(),
      });
      owner_->apply_committed_locked();
      resp->set_term(out.term);
      resp->set_success(out.success);
      resp->set_match_index(out.match_index);
      return grpc::Status::OK;
    }

   private:
    Impl* owner_{nullptr};
  };

  class KvServiceImpl final : public dkv::KvService::Service {
   public:
    void bind(Impl* owner) { owner_ = owner; }

    grpc::Status Get(grpc::ServerContext*, const dkv::GetRequest* req, dkv::GetResponse* resp) override {
      std::string owner_id;
      if (!owner_->key_owned_by_this_node(req->key(), &owner_id, nullptr)) {
        resp->set_ok(false);
        resp->set_found(false);
        resp->set_leader_id(owner_id);
        return grpc::Status::OK;
      }
      std::lock_guard<std::mutex> lock(owner_->mu_);
      owner_->apply_committed_locked();
      const auto it = owner_->kv_store_.find(req->key());
      resp->set_ok(true);
      if (it != owner_->kv_store_.end()) {
        resp->set_found(true);
        resp->set_value(it->second);
      } else {
        resp->set_found(false);
      }
      resp->set_leader_id(owner_->raft_.leader_id());
      return grpc::Status::OK;
    }

    grpc::Status Put(grpc::ServerContext*, const dkv::PutRequest* req, dkv::PutResponse* resp) override {
      std::string owner_id;
      std::string owner_addr;
      if (!owner_->key_owned_by_this_node(req->key(), &owner_id, &owner_addr)) {
        resp->set_ok(false);
        resp->set_leader_id(owner_id);
        resp->set_message("wrong shard owner: " + owner_addr);
        return grpc::Status::OK;
      }
      if (!owner_->replicate_write("put " + req->key() + " " + req->value())) {
        std::lock_guard<std::mutex> lock(owner_->mu_);
        resp->set_ok(false);
        resp->set_leader_id(owner_->raft_.leader_id());
        resp->set_message("not leader or replication failed");
        return grpc::Status::OK;
      }
      resp->set_ok(true);
      resp->set_message("ok");
      return grpc::Status::OK;
    }

    grpc::Status Del(grpc::ServerContext*, const dkv::DelRequest* req, dkv::DelResponse* resp) override {
      std::string owner_id;
      std::string owner_addr;
      if (!owner_->key_owned_by_this_node(req->key(), &owner_id, &owner_addr)) {
        resp->set_ok(false);
        resp->set_leader_id(owner_id);
        resp->set_message("wrong shard owner: " + owner_addr);
        return grpc::Status::OK;
      }
      if (!owner_->replicate_write("del " + req->key())) {
        std::lock_guard<std::mutex> lock(owner_->mu_);
        resp->set_ok(false);
        resp->set_leader_id(owner_->raft_.leader_id());
        resp->set_message("not leader or replication failed");
        return grpc::Status::OK;
      }
      resp->set_ok(true);
      resp->set_message("ok");
      return grpc::Status::OK;
    }

   private:
    Impl* owner_{nullptr};
  };

  bool replicate_write(const std::string& command) {
    std::lock_guard<std::mutex> lock(mu_);
    if (raft_.role() != raft::Role::kLeader) {
      return false;
    }
    if (!raft_.propose(command).has_value()) {
      return false;
    }
    replicate_to_followers_locked();
    apply_committed_locked();
    return raft_.commit_index() >= raft_.last_log_index();
  }

  void run_tick_loop() {
    while (running_.load()) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        raft_.tick();
        if (auto vote = raft_.maybe_start_election(); vote.has_value()) {
          start_election_locked(*vote);
        }
        if (raft_.role() == raft::Role::kLeader) {
          replicate_to_followers_locked();
          apply_committed_locked();
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
  }

  void start_election_locked(const raft::RequestVoteRequest& vote) {
    for (const auto& [peer_id, stub] : peer_stubs_) {
      dkv::RequestVoteRequest req;
      req.set_term(vote.term);
      req.set_candidate_id(vote.candidate_id);
      req.set_last_log_index(vote.last_log_index);
      req.set_last_log_term(vote.last_log_term);
      dkv::RequestVoteResponse resp;
      grpc::ClientContext ctx;
      const auto status = stub->RequestVote(&ctx, req, &resp);
      if (!status.ok()) {
        continue;
      }
      raft_.handle_request_vote_response(peer_id, dkv::raft::RequestVoteResponse{
                                                       .term = resp.term(),
                                                       .vote_granted = resp.vote_granted(),
                                                   });
    }
  }

  void replicate_to_followers_locked() {
    for (const auto& [peer_id, stub] : peer_stubs_) {
      auto maybe = raft_.maybe_build_append_entries(peer_id);
      if (!maybe.has_value()) {
        continue;
      }
      dkv::AppendEntriesRequest req;
      req.set_term(maybe->term);
      req.set_leader_id(maybe->leader_id);
      req.set_prev_log_index(maybe->prev_log_index);
      req.set_prev_log_term(maybe->prev_log_term);
      req.set_leader_commit(maybe->leader_commit);
      for (const auto& entry : maybe->entries) {
        auto* out_entry = req.add_entries();
        out_entry->set_term(entry.term);
        out_entry->set_index(entry.index);
        out_entry->set_command(entry.command);
      }

      dkv::AppendEntriesResponse resp;
      grpc::ClientContext ctx;
      const auto status = stub->AppendEntries(&ctx, req, &resp);
      if (!status.ok()) {
        continue;
      }
      raft_.handle_append_entries_response(peer_id, dkv::raft::AppendEntriesResponse{
                                                        .term = resp.term(),
                                                        .success = resp.success(),
                                                        .match_index = resp.match_index(),
                                                    });
    }
  }

  NodeServerConfig config_;
  raft::RaftNode raft_;
  std::mutex mu_;
  std::unordered_map<std::string, std::string> kv_store_;
  raft::LogIndex last_applied_{0};

  std::atomic<bool> running_{false};
  std::thread tick_thread_;

  std::unique_ptr<grpc::Server> server_;
  std::unordered_map<std::string, std::unique_ptr<dkv::RaftService::Stub>> peer_stubs_;
  std::unique_ptr<dkv::ShardControllerService::Stub> shardctl_stub_;
  RaftServiceImpl raft_service_;
  KvServiceImpl kv_service_;
};

NodeServer::NodeServer(NodeServerConfig config)
    : config_(std::move(config)), impl_(std::make_unique<Impl>(config_)) {}

NodeServer::~NodeServer() = default;

bool NodeServer::start() { return impl_->start(); }

void NodeServer::wait() { impl_->wait(); }

void NodeServer::stop() { impl_->stop(); }

}  // namespace dkv::distributed
