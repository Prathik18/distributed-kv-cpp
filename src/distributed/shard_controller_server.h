#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace dkv::distributed {

struct ControllerNodeTarget {
  std::string node_id;
  std::string address;
};

struct ShardControllerConfig {
  std::string listen_address;
  std::vector<ControllerNodeTarget> nodes;
  std::uint32_t num_shards{16};
};

class ShardControllerServer {
 public:
  explicit ShardControllerServer(ShardControllerConfig config);
  ~ShardControllerServer();

  ShardControllerServer(const ShardControllerServer&) = delete;
  ShardControllerServer& operator=(const ShardControllerServer&) = delete;

  bool start();
  void wait();
  void stop();

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace dkv::distributed
