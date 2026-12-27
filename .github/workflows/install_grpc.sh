#!/usr/bin/env bash
set -euo pipefail

if ! command -v apt-get >/dev/null 2>&1; then
	echo "install_grpc.sh expects apt-get" >&2
	exit 1
fi

export DEBIAN_FRONTEND=noninteractive
sudo apt-get update
sudo apt-get install -y --no-install-recommends \
	protobuf-compiler \
	libprotobuf-dev \
	protobuf-compiler-grpc \
	libgrpc++-dev

command -v protoc >/dev/null
command -v grpc_cpp_plugin >/dev/null
