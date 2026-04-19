#!/bin/sh
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)

publish() {
  path="$root/../$1"
  shift
  if [ ! -d "$path" ]; then
    echo "missing sibling: $path" >&2
    exit 1
  fi
  (cd "$path" && sbt -batch "$@")
}

publish kots-cache +publishLocal
publish kots-messaging +publishLocal +amqp/publishLocal +prometheus/publishLocal
publish kots-oauth2 +publishLocal
