#include <iostream>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>

#include "kv.grpc.pb.h"

namespace {

int run_shardctl_admin(int argc, char** argv) {
  if (argc < 4) {
    std::cerr << "usage: kvcli --shardctl-admin <addr> <get-config|join|leave|move> ...\n";
    return 1;
  }
  const std::string addr = argv[2];
  const std::string cmd = argv[3];
  auto channel = grpc::CreateChannel(addr, grpc::InsecureChannelCredentials());
  auto stub = dkv::ShardControllerService::NewStub(channel);

  if (cmd == "get-config") {
    dkv::GetConfigRequest req;
    dkv::GetConfigResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->GetConfig(&ctx, req, &resp);
    if (!status.ok() || !resp.ok()) {
      std::cerr << "failed to fetch config\n";
      return 1;
    }
    std::cout << "version=" << resp.config_version() << " shards=" << resp.num_shards() << '\n';
    for (const auto& a : resp.assignments()) {
      std::cout << "shard " << a.shard_id() << " -> " << a.node_id() << " (" << a.address() << ")\n";
    }
    return 0;
  }

  if (cmd == "join") {
    if (argc < 6) {
      std::cerr << "usage: kvcli --shardctl-admin <addr> join <node_id> <address>\n";
      return 1;
    }
    dkv::JoinNodeRequest req;
    req.set_node_id(argv[4]);
    req.set_address(argv[5]);
    dkv::ConfigMutationResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->JoinNode(&ctx, req, &resp);
    if (!status.ok() || !resp.ok()) {
      std::cerr << "join failed: " << resp.message() << '\n';
      return 1;
    }
    std::cout << "ok version=" << resp.config_version() << '\n';
    return 0;
  }

  if (cmd == "leave") {
    if (argc < 5) {
      std::cerr << "usage: kvcli --shardctl-admin <addr> leave <node_id>\n";
      return 1;
    }
    dkv::LeaveNodeRequest req;
    req.set_node_id(argv[4]);
    dkv::ConfigMutationResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->LeaveNode(&ctx, req, &resp);
    if (!status.ok() || !resp.ok()) {
      std::cerr << "leave failed: " << resp.message() << '\n';
      return 1;
    }
    std::cout << "ok version=" << resp.config_version() << '\n';
    return 0;
  }

  if (cmd == "move") {
    if (argc < 6) {
      std::cerr << "usage: kvcli --shardctl-admin <addr> move <shard_id> <to_node_id>\n";
      return 1;
    }
    dkv::MoveShardRequest req;
    req.set_shard_id(static_cast<std::uint32_t>(std::stoul(argv[4])));
    req.set_to_node_id(argv[5]);
    dkv::ConfigMutationResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->MoveShard(&ctx, req, &resp);
    if (!status.ok() || !resp.ok()) {
      std::cerr << "move failed: " << resp.message() << '\n';
      return 1;
    }
    std::cout << "ok version=" << resp.config_version() << '\n';
    return 0;
  }

  std::cerr << "unknown shardctl admin command\n";
  return 1;
}

std::string resolve_target_address(int argc, char** argv, std::string* op, std::string* key,
                                   const char** maybe_value) {
  if (argc >= 5 && std::string(argv[1]) == "--shardctl") {
    const std::string shardctl_addr = argv[2];
    *op = argv[3];
    *key = argv[4];
    if (maybe_value != nullptr && argc > 5) {
      *maybe_value = argv[5];
    }
    auto ctl_channel = grpc::CreateChannel(shardctl_addr, grpc::InsecureChannelCredentials());
    auto ctl_stub = dkv::ShardControllerService::NewStub(ctl_channel);
    dkv::RouteKeyRequest req;
    req.set_key(*key);
    dkv::RouteKeyResponse resp;
    grpc::ClientContext ctx;
    const auto status = ctl_stub->RouteKey(&ctx, req, &resp);
    if (!status.ok() || !resp.ok()) {
      return "";
    }
    return resp.address();
  }

  if (argc >= 4) {
    *op = argv[2];
    *key = argv[3];
    if (maybe_value != nullptr && argc > 4) {
      *maybe_value = argv[4];
    }
    return argv[1];
  }

  return "";
}

}  // namespace

int main(int argc, char** argv) {
  if (argc > 1 && std::string(argv[1]) == "--shardctl-admin") {
    return run_shardctl_admin(argc, argv);
  }

  std::string op;
  std::string key;
  const char* maybe_value = nullptr;
  const auto addr = resolve_target_address(argc, argv, &op, &key, &maybe_value);
  if (addr.empty()) {
    std::cerr << "usage: kvcli <addr> <get|put|del> <key> [value]\n";
    std::cerr << "   or: kvcli --shardctl <addr> <get|put|del> <key> [value]\n";
    return 1;
  }

  auto channel = grpc::CreateChannel(addr, grpc::InsecureChannelCredentials());
  auto stub = dkv::KvService::NewStub(channel);

  if (op == "get") {
    dkv::GetRequest req;
    req.set_key(key);
    dkv::GetResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->Get(&ctx, req, &resp);
    if (!status.ok()) {
      std::cerr << "rpc error: " << status.error_message() << '\n';
      return 1;
    }
    if (!resp.ok()) {
      std::cerr << "request failed\n";
      return 1;
    }
    if (resp.found()) {
      std::cout << resp.value() << '\n';
    } else {
      std::cout << "(nil)\n";
    }
    return 0;
  }

  if (op == "put") {
    if (maybe_value == nullptr) {
      std::cerr << "usage: kvcli <addr> put <key> <value>\n";
      return 1;
    }
    dkv::PutRequest req;
    req.set_key(key);
    req.set_value(maybe_value);
    dkv::PutResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->Put(&ctx, req, &resp);
    if (!status.ok()) {
      std::cerr << "rpc error: " << status.error_message() << '\n';
      return 1;
    }
    if (!resp.ok()) {
      std::cerr << "write rejected. leader=" << resp.leader_id() << " message=" << resp.message() << '\n';
      return 2;
    }
    std::cout << "ok\n";
    return 0;
  }

  if (op == "del") {
    dkv::DelRequest req;
    req.set_key(key);
    dkv::DelResponse resp;
    grpc::ClientContext ctx;
    const auto status = stub->Del(&ctx, req, &resp);
    if (!status.ok()) {
      std::cerr << "rpc error: " << status.error_message() << '\n';
      return 1;
    }
    if (!resp.ok()) {
      std::cerr << "delete rejected. leader=" << resp.leader_id() << " message=" << resp.message() << '\n';
      return 2;
    }
    std::cout << "ok\n";
    return 0;
  }

  std::cerr << "unknown operation: " << op << '\n';
  return 0;
}
