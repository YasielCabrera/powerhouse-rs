#!/usr/bin/env bash
# Install Ubuntu packages: packages.sh <directory for .deb files> <package>...
# With a filled directory this needs no network. A slow mirror once held one
# job for 37 minutes, so every download has a time limit.
set -euo pipefail
archives="$1"
shift

if ! compgen -G "$archives/*.deb" > /dev/null; then
  mkdir -p "$archives/partial"
  apt=(sudo apt-get -qq -o Acquire::Retries=3 -o Acquire::http::Timeout=20)
  for attempt in 1 2 3 4; do
    # The first attempts use the mirror of the runner's own network.
    if [ "$attempt" = 3 ] && [ -f /etc/apt/apt-mirrors.txt ]; then
      sudo sed -i '/azure/d' /etc/apt/apt-mirrors.txt
    fi
    if timeout 120 "${apt[@]}" update &&
      timeout 180 "${apt[@]}" -o "Dir::Cache::archives=$archives" \
        install --download-only --no-install-recommends "$@" > /dev/null; then
      break
    fi
    if [ "$attempt" = 4 ]; then
      echo "::error::Could not download the system packages"
      exit 1
    fi
    echo "Attempt $attempt to download the system packages failed"
  done
  sudo rm -rf "$archives/partial" "$archives/lock"
  sudo chown -R "$(id -u)" "$archives"
fi

if compgen -G "$archives/*.deb" > /dev/null; then
  sudo DEBIAN_FRONTEND=noninteractive NEEDRESTART_SUSPEND=1 \
    dpkg --install "$archives"/*.deb > "$RUNNER_TEMP/dpkg.log" 2>&1 ||
    { tail -50 "$RUNNER_TEMP/dpkg.log"; exit 1; }
fi
