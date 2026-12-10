#!/usr/bin/env bash
#
# One PQ validator on loopback (a validator set of itself), mempool source;
# runs until ctrl-c or for --secs. Same flags as swarm.sh, without -n.
#
# usage: single.sh [--secs S] [--dir DIR] [--no-build]
set -euo pipefail
exec "$(dirname "${BASH_SOURCE[0]}")/swarm.sh" -n 1 "$@"
