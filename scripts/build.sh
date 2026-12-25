#!/bin/sh
# Build js/pkg from the Rust crate.
set -eu
cd "$(dirname "$0")/.."
if [ ! -e arti ]; then
  sh scripts/arti.sh
fi
root=$(pwd -P)
# Panic messages hold source paths. Keep the builder's home folder out of them.
sep=$(printf '\037')
export CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=$HOME=~${sep}--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=cargo${sep}--remap-path-prefix=$root=."
cd crates/nukemichi-wasm
wasm-pack build --target web --release --out-dir ../../js/pkg --out-name nukemichi
rm -f ../../js/pkg/.gitignore
