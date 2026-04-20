#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "raft/raft_node.h"

namespace grpc {
class Channel;
class Server;
}  // namespace grpc

namespace dkv::distributed {

struct PeerConfig {
  std::string node_id;
  std::string address;
};

struct NodeServerConfig {
  std::string node_id;
  std::string listen_address;
  std::vector<PeerConfig> peers;
  std::string shardctl_address;
};

class NodeServer {
 public:
  explicit NodeServer(NodeServerConfig config);
  ~NodeServer();

  NodeServer(const NodeServer&) = delete;
  NodeServer& operator=(const NodeServer&) = delete;

  bool start();
  void wait();
  void stop();

 private:
  class Impl;

  NodeServerConfig config_;
  std::unique_ptr<Impl> impl_;
};

}  // namespace dkv::distributed
