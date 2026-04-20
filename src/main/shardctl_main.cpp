#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "distributed/shard_controller_server.h"

namespace {

std::vector<dkv::distributed::ControllerNodeTarget> parse_nodes(const std::string& raw) {
  std::vector<dkv::distributed::ControllerNodeTarget> out;
  std::istringstream in(raw);
  std::string item;
  while (std::getline(in, item, ',')) {
    const auto eq = item.find('=');
    if (eq == std::string::npos) {
      continue;
    }
    out.push_back(dkv::distributed::ControllerNodeTarget{
        .node_id = item.substr(0, eq),
        .address = item.substr(eq + 1),
    });
  }
  return out;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    std::cerr << "usage: shardctl <listen_addr> <node1=addr1,node2=addr2,...> [num_shards]\n";
    return 1;
  }

  std::uint32_t num_shards = 16;
  if (argc > 3) {
    num_shards = static_cast<std::uint32_t>(std::stoul(argv[3]));
  }

  dkv::distributed::ShardControllerServer server(dkv::distributed::ShardControllerConfig{
      .listen_address = argv[1],
      .nodes = parse_nodes(argv[2]),
      .num_shards = num_shards,
  });
  if (!server.start()) {
    std::cerr << "failed to start shardctl\n";
    return 1;
  }
  std::cout << "shardctl serving addr=" << argv[1] << " shards=" << num_shards << '\n';
  server.wait();
  return 0;
}
