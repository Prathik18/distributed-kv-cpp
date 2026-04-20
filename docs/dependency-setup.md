# Dependency Setup

This project supports both **vcpkg** (recommended) and **Conan**.

## Option A: vcpkg (recommended)

1. Install vcpkg and bootstrap it.
2. Install baseline deps:

```bash
vcpkg install protobuf grpc gtest rocksdb
```

3. Configure CMake with the vcpkg toolchain:

```bash
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build -j
ctest --test-dir build --output-on-failure
```

## Option B: Conan

Use Conan when your environment already relies on Conan profiles/lockfiles.

1. Create a `conanfile.txt` with:
   - protobuf
   - grpc
   - gtest
   - rocksdb
2. Install dependencies:

```bash
conan install . --output-folder=build/conan --build=missing
```

3. Configure with Conan-generated toolchain:

```bash
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_TOOLCHAIN_FILE=build/conan/conan_toolchain.cmake
cmake --build build -j
ctest --test-dir build --output-on-failure
```

## Notes

- `protobuf` is required now.
- `grpc` and `rocksdb` are optional in this starter and become required when RPC and storage modules are implemented.
- If `protobuf` is unavailable via package manager, CMake falls back to `FetchContent`.
