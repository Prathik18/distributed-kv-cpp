#include <gtest/gtest.h>

#include "common/config.h"

TEST(ConfigTest, DefaultNodeConfigHasValues) {
  const auto cfg = dkv::default_node_config();
  EXPECT_FALSE(cfg.node_id.empty());
  EXPECT_FALSE(cfg.listen_addr.empty());
}
