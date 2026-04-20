#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "common/config.h"
#include "distributed/node_server.h"

namespace {

std::vector<dkv::distributed::PeerConfig> parse_peers(const std::string& raw) {
  std::vector<dkv::distributed::PeerConfig> peers;
  if (raw.empty()) {
    return peers;
  }
  std::istringstream in(raw);
  std::string item;
  while (std::getline(in, item, ',')) {
    const auto eq = item.find('=');
    if (eq == std::string::npos) {
      continue;
    }
    peers.push_back(dkv::distributed::PeerConfig{
        .node_id = item.substr(0, eq),
        .address = item.substr(eq + 1),
    });
  }
  return peers;
}

}  // namespace

int main(int argc, char** argv) {
  const auto cfg = dkv::default_node_config();
  std::string node_id = cfg.node_id;
  std::string listen_addr = cfg.listen_addr;
  std::string peers_arg;
  std::string shardctl_addr;
  if (argc > 1) {
    node_id = argv[1];
  }
  if (argc > 2) {
    listen_addr = argv[2];
  }
  if (argc > 3) {
    peers_arg = argv[3];
  }
  if (argc > 4) {
    shardctl_addr = argv[4];
  }

  dkv::distributed::NodeServer server(dkv::distributed::NodeServerConfig{
      .node_id = node_id,
      .listen_address = listen_addr,
      .peers = parse_peers(peers_arg),
      .shardctl_address = shardctl_addr,
  });

  if (!server.start()) {
    std::cerr << "failed to start kvnode (gRPC may be unavailable)\n";
    return 1;
  }
  std::cout << "kvnode serving id=" << node_id << " addr=" << listen_addr << '\n';
  server.wait();
  return 0;
}
