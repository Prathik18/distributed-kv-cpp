# Distributed KV (C++)

Sharded distributed key-value store using multi-Raft groups.

## Quick start

See `docs/dependency-setup.md` for vcpkg/Conan setup.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j
```

Run:

```bash
./build/shardctl 127.0.0.1:7100 "node-1=127.0.0.1:7001,node-2=127.0.0.1:7002,node-3=127.0.0.1:7003" 16
./build/kvnode node-1 127.0.0.1:7001 "node-2=127.0.0.1:7002,node-3=127.0.0.1:7003" 127.0.0.1:7100
./build/kvnode node-2 127.0.0.1:7002 "node-1=127.0.0.1:7001,node-3=127.0.0.1:7003" 127.0.0.1:7100
./build/kvnode node-3 127.0.0.1:7003 "node-1=127.0.0.1:7001,node-2=127.0.0.1:7002" 127.0.0.1:7100
./build/kvcli 127.0.0.1:7001 put a 1
./build/kvcli 127.0.0.1:7002 get a
./build/kvcli --shardctl 127.0.0.1:7100 put user42 hello
./build/kvcli --shardctl 127.0.0.1:7100 get user42
./build/kvcli --shardctl-admin 127.0.0.1:7100 get-config
./build/kvcli --shardctl-admin 127.0.0.1:7100 move 3 node-2
```
