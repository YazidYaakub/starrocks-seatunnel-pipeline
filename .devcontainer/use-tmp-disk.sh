#!/usr/bin/env bash
# A 4-core Codespace has a 32 GB disk, and the stack's images alone take about
# 15 GB, so a Run fills it. Codespaces also mount a large temporary disk at
# /tmp: move Docker's storage there. That disk can be emptied when the Codespace
# stops, so this runs on every start (images are downloaded again if needed).
set -euo pipefail

# already done: Docker's folder is on the same disk as /tmp
[ "$(stat -c %d /var/lib/docker)" = "$(stat -c %d /tmp)" ] && exit 0

sudo pkill dockerd || true
sudo pkill containerd || true
for _ in $(seq 1 15); do pgrep -x dockerd >/dev/null || pgrep -x containerd >/dev/null || break; sleep 1; done

# /tmp carries a default ACL (other::rw-) that new folders inherit; it leaves
# image folders untraversable, so clear it on Docker's folders
command -v setfacl >/dev/null || { sudo apt-get update -qq && sudo apt-get install -y -qq acl >/dev/null; }
sudo install -d -m 711 /tmp/dind
sudo setfacl -b -k /tmp/dind
sudo install -d -m 711 /tmp/dind/docker /tmp/dind/containerd
sudo mount --bind /tmp/dind/docker /var/lib/docker
sudo mount --bind /tmp/dind/containerd /var/lib/containerd

# the docker-in-docker feature's own start script brings dockerd back
sudo /usr/local/share/docker-init.sh true >/tmp/dind-init.log 2>&1
for _ in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 2; done
docker info >/dev/null
echo "Docker storage is on the /tmp disk: $(df -h --output=avail /var/lib/docker | tail -1 | tr -d ' ') free"
