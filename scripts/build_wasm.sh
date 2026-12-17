#!/usr/bin/env bash
# Rebuild web/netwatch.wasm (the detection core used by the hosted demo).
# Needs Zig (pip install ziglang) or swap in any wasm32-wasi clang++ toolchain.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m ziglang c++ -target wasm32-wasi -std=c++20 -O2 -mexec-model=reactor \
  -Wl,--no-entry -Wl,--strip-all -o web/netwatch.wasm wasm/netwatch_wasm.cpp
echo "built web/netwatch.wasm ($(wc -c < web/netwatch.wasm) bytes)"
