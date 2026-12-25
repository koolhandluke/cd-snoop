#!/bin/sh
set -eu
for tool in curl dig mtr tc ss ip nstat openssl jq ethtool conntrack tracepath tcpdump; do
  command -v "$tool" >/dev/null
done
curl --version >/dev/null
openssl version >/dev/null
ip -Version >/dev/null
