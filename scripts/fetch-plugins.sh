#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLUGINS="${ROOT}/plugins"
VERSION="${DEBEZIUM_VERSION:-1.9.7.Final}"
URL="https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/${VERSION}/debezium-connector-mysql-${VERSION}-plugin.tar.gz"

mkdir -p "${PLUGINS}"
cd "${PLUGINS}"
rm -rf debezium-connector-mysql
wget -q "${URL}" -O debezium-mysql.tgz
tar -xzf debezium-mysql.tgz
rm -f debezium-mysql.tgz
echo "Installed Debezium MySQL connector ${VERSION} into ${PLUGINS}/debezium-connector-mysql"
