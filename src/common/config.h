#pragma once

#include <string>

namespace dkv {

struct NodeConfig {
  std::string node_id;
  std::string listen_addr;
};

NodeConfig default_node_config();

}  // namespace dkv
