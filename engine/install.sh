#!/bin/bash
# Builds the engine and puts it where a checkout's @animalabs/chronicle is: install.sh <checkout>
set -e; cd "$(dirname "$0")"; cargo build --release --lib --features napi-bindings
case "$(uname -s)-$(uname -m)" in Darwin-arm64) n=darwin-arm64; l=dylib;; Darwin-*) n=darwin-x64; l=dylib;; *-aarch64) n=linux-arm64-gnu; l=so;; *) n=linux-x64-gnu; l=so;; esac
t="$1/node_modules/@animalabs/chronicle"; rm -f "$t"/chronicle.*.node; cp target/release/libchronicle.$l "$t/chronicle.$n.node"; [ "$l" = so ] || codesign -s - -f "$t/chronicle.$n.node" 2>/dev/null; echo "installed in $t"
