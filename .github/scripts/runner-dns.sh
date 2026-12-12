#!/usr/bin/env bash
# Only on the disposable CI VM: point the runner at public DNS so Docker builds (which inherit its upstream DNS)
# can reach the Ubuntu and Alpine package mirrors.
set -euo pipefail
interface=$(ip -4 route show default | awk '{print $5; exit}')
test -n "$interface"
sudo resolvectl dns "$interface" 1.1.1.1 8.8.8.8
sudo resolvectl domain "$interface" '~.'
sudo resolvectl flush-caches
timeout 15 getent ahostsv4 archive.ubuntu.com
timeout 15 getent ahostsv4 security.ubuntu.com
