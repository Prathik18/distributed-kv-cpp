#include "distributed/shard_controller_server.h"

#include <algorithm>
#include <functional>
#include <mutex>
#include <unordered_map>

#include <grpcpp/grpcpp.h>

#include "kv.grpc.pb.h"

namespace dkv::distributed {

class ShardControllerServer::Impl {
 public:
  explicit Impl(ShardControllerConfig config) : config_(std::move(config)) {
    for (const auto& node : config_.nodes) {
      nodes_by_id_[node.node_id] = node;
    }
    rebuild_assignments_locked();
  }

  bool start() {
    if (config_.nodes.empty() || config_.num_shards == 0) {
      return false;
    }
    service_.bind(this);

    grpc::ServerBuilder builder;
    builder.AddListeningPort(config_.listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
    return static_cast<bool>(server_);
  }

  void wait() {
    if (server_) {
      server_->Wait();
    }
  }

  void stop() {
    if (server_) {
      server_->Shutdown();
    }
  }

 private:
  void rebuild_assignments_locked() {
    shard_owner_.clear();
    sorted_node_ids_.clear();
    sorted_node_ids_.reserve(nodes_by_id_.size());
    for (const auto& [node_id, _] : nodes_by_id_) {
      sorted_node_ids_.push_back(node_id);
    }
    std::sort(sorted_node_ids_.begin(), sorted_node_ids_.end());
    if (sorted_node_ids_.empty()) {
      return;
    }
    for (std::uint32_t shard = 0; shard < config_.num_shards; ++shard) {
      const auto idx = static_cast<std::size_t>(shard % sorted_node_ids_.size());
      shard_owner_[shard] = sorted_node_ids_.at(idx);
    }
    ++config_version_;
  }

  bool has_node_locked(const std::string& node_id) const {
    return nodes_by_id_.find(node_id) != nodes_by_id_.end();
  }

  std::uint32_t shard_for_key(const std::string& key) const {
    return static_cast<std::uint32_t>(std::hash<std::string>{}(key) % config_.num_shards);
  }

  ControllerNodeTarget route_for_key_locked(const std::string& key) const {
    const auto shard = shard_for_key(key);
    const auto owner_it = shard_owner_.find(shard);
    if (owner_it == shard_owner_.end()) {
      return {};
    }
    const auto node_it = nodes_by_id_.find(owner_it->second);
    if (node_it == nodes_by_id_.end()) {
      return {};
    }
    return node_it->second;
  }

  class ServiceImpl final : public dkv::ShardControllerService::Service {
   public:
    void bind(Impl* owner) { owner_ = owner; }

    grpc::Status RouteKey(grpc::ServerContext*, const dkv::RouteKeyRequest* req,
                          dkv::RouteKeyResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      const auto target = owner_->route_for_key_locked(req->key());
      if (target.node_id.empty()) {
        resp->set_ok(false);
        resp->set_message("no shard owner found");
        return grpc::Status::OK;
      }
      resp->set_ok(true);
      resp->set_shard_id(owner_->shard_for_key(req->key()));
      resp->set_node_id(target.node_id);
      resp->set_address(target.address);
      resp->set_message("ok");
      resp->set_config_version(owner_->config_version_);
      return grpc::Status::OK;
    }

    grpc::Status GetConfig(grpc::ServerContext*, const dkv::GetConfigRequest*,
                           dkv::GetConfigResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      resp->set_ok(true);
      resp->set_config_version(owner_->config_version_);
      resp->set_num_shards(owner_->config_.num_shards);
      for (std::uint32_t shard = 0; shard < owner_->config_.num_shards; ++shard) {
        const auto owner_it = owner_->shard_owner_.find(shard);
        if (owner_it == owner_->shard_owner_.end()) {
          continue;
        }
        const auto node_it = owner_->nodes_by_id_.find(owner_it->second);
        if (node_it == owner_->nodes_by_id_.end()) {
          continue;
        }
        auto* assignment = resp->add_assignments();
        assignment->set_shard_id(shard);
        assignment->set_node_id(node_it->second.node_id);
        assignment->set_address(node_it->second.address);
      }
      resp->set_message("ok");
      return grpc::Status::OK;
    }

    grpc::Status JoinNode(grpc::ServerContext*, const dkv::JoinNodeRequest* req,
                          dkv::ConfigMutationResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      if (req->node_id().empty() || req->address().empty()) {
        resp->set_ok(false);
        resp->set_config_version(owner_->config_version_);
        resp->set_message("node_id/address cannot be empty");
        return grpc::Status::OK;
      }
      owner_->nodes_by_id_[req->node_id()] = ControllerNodeTarget{
          .node_id = req->node_id(),
          .address = req->address(),
      };
      owner_->rebuild_assignments_locked();
      resp->set_ok(true);
      resp->set_config_version(owner_->config_version_);
      resp->set_message("joined");
      return grpc::Status::OK;
    }

    grpc::Status LeaveNode(grpc::ServerContext*, const dkv::LeaveNodeRequest* req,
                           dkv::ConfigMutationResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      if (!owner_->has_node_locked(req->node_id())) {
        resp->set_ok(false);
        resp->set_config_version(owner_->config_version_);
        resp->set_message("node not found");
        return grpc::Status::OK;
      }
      owner_->nodes_by_id_.erase(req->node_id());
      if (owner_->nodes_by_id_.empty()) {
        resp->set_ok(false);
        resp->set_config_version(owner_->config_version_);
        resp->set_message("cannot remove last node");
        return grpc::Status::OK;
      }
      owner_->rebuild_assignments_locked();
      resp->set_ok(true);
      resp->set_config_version(owner_->config_version_);
      resp->set_message("left");
      return grpc::Status::OK;
    }

    grpc::Status MoveShard(grpc::ServerContext*, const dkv::MoveShardRequest* req,
                           dkv::ConfigMutationResponse* resp) override {
      std::lock_guard<std::mutex> lock(owner_->mu_);
      if (req->shard_id() >= owner_->config_.num_shards) {
        resp->set_ok(false);
        resp->set_config_version(owner_->config_version_);
        resp->set_message("invalid shard");
        return grpc::Status::OK;
      }
      if (!owner_->has_node_locked(req->to_node_id())) {
        resp->set_ok(false);
        resp->set_config_version(owner_->config_version_);
        resp->set_message("target node not found");
        return grpc::Status::OK;
      }
      owner_->shard_owner_[req->shard_id()] = req->to_node_id();
      ++owner_->config_version_;
      resp->set_ok(true);
      resp->set_config_version(owner_->config_version_);
      resp->set_message("moved");
      return grpc::Status::OK;
    }

   private:
    Impl* owner_{nullptr};
  };

  ShardControllerConfig config_;
  std::mutex mu_;
  std::unordered_map<std::string, ControllerNodeTarget> nodes_by_id_;
  std::vector<std::string> sorted_node_ids_;
  std::unordered_map<std::uint32_t, std::string> shard_owner_;
  std::uint64_t config_version_{1};
  ServiceImpl service_;
  std::unique_ptr<grpc::Server> server_;
};

ShardControllerServer::ShardControllerServer(ShardControllerConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

ShardControllerServer::~ShardControllerServer() = default;

bool ShardControllerServer::start() { return impl_->start(); }

void ShardControllerServer::wait() { impl_->wait(); }

void ShardControllerServer::stop() { impl_->stop(); }

}  // namespace dkv::distributed
