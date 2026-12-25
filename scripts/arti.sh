#!/bin/sh
# Get the pinned Arti source and apply patches/arti-wasm.patch to it.
set -eu
cd "$(dirname "$0")/.."
rev=2527494a8961a7522a36f96d9c0048096f657c88
if [ -e arti ]; then
  echo "arti/ already exists. Delete it to start again." >&2
  exit 1
fi
git init -q arti
git -C arti fetch -q --depth 1 https://github.com/voltrevo/arti "$rev"
git -C arti checkout -q FETCH_HEAD
git -C arti apply ../patches/arti-wasm.patch
echo "arti/ is ready"
