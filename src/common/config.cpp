#include "common/config.h"

namespace dkv {

NodeConfig default_node_config() {
  return NodeConfig{
      .node_id = "node-1",
      .listen_addr = "127.0.0.1:7001",
  };
}

}  // namespace dkv
