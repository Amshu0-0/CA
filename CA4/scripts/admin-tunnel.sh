#!/usr/bin/env bash
# The control path: an SSH forward so that kubectl on this computer can reach the Kubernetes API of the cloud site.
#
# The Kubernetes API (port 6443) is NOT open to the internet. It is reachable in two ways only: through the WireGuard tunnel (from the edge
# site), and through this SSH forward (from the administrator's computer, which SSH lets in from one address only, the admin address).
# The forward makes port 16443 on this computer (127.0.0.1 only) lead to port 6443 on the k3s server; the kubeconfig (.secrets/kubeconfig.yaml)
# points at https://127.0.0.1:16443.
#
#   scripts/admin-tunnel.sh start    open the forward in the background (does nothing when it is open already)
#   scripts/admin-tunnel.sh status   say whether it is open, and whether the Kubernetes API answers through it
#   scripts/admin-tunnel.sh stop     close it
#
# It uses an SSH "control socket", so there is no process id file to get stale: the socket answers "is the forward alive?".
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TERRAFORM="${TERRAFORM:-terraform}"
KEY="$ROOT/.secrets/ca4-key"
KNOWN_HOSTS="$ROOT/infra/ansible/known_hosts"
SOCKET="/tmp/ca4-admin-$(id -u).sock"

# The same flat file that Terraform and Ansible read: the port on this computer, the user name on the machines.
config() { sed -n "s/^$1:[[:space:]]*\"\{0,1\}\([^#\" ]*\).*/\1/p" "$ROOT/infra/config.yml" | head -1; }
PORT="$(config admin_forward_port)"
USER_NAME="$(config ssh_user)"
PORT="${PORT:-16443}"
USER_NAME="${USER_NAME:-ubuntu}"

alive() { ssh -S "$SOCKET" -O check ca4-admin >/dev/null 2>&1; }

case "${1:-status}" in
  start)
    if alive; then
      echo "The SSH forward is open already (127.0.0.1:$PORT -> the Kubernetes API of the server)."
      exit 0
    fi
    if [ ! -s "$KEY" ]; then
      echo "There is no SSH key (.secrets/ca4-key) and so no cluster yet. Run: make cluster-up" >&2
      exit 1
    fi
    rm -f "$SOCKET"
    SERVER_IP="$("$TERRAFORM" -chdir="$ROOT/infra/terraform" output -raw server_public_ip 2>/dev/null || true)"
    if [ -z "$SERVER_IP" ]; then
      echo "Terraform knows no server, so there is nothing to connect to. Run: make cluster-up" >&2
      exit 1
    fi
    # -M -S: make this connection the master of a control socket. -f -N: go to the background, run no command. ExitOnForwardFailure: fail
    # at once if port $PORT is taken. ServerAlive*: notice a dead link within about 45 seconds.
    if ! ssh -M -S "$SOCKET" -f -N -i "$KEY" \
        -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$KNOWN_HOSTS" \
        -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -o ConnectTimeout=15 \
        -L "127.0.0.1:$PORT:127.0.0.1:6443" "$USER_NAME@$SERVER_IP"; then
      echo "The SSH forward could not be opened. If your internet address changed (new Wi-Fi, a hotspot, a VPN) run: make cluster-up (it updates the firewall)." >&2
      echo "If port $PORT is in use on this computer, close the program that uses it." >&2
      exit 1
    fi
    echo "The SSH forward is open: kubectl on this computer now reaches the Kubernetes API (127.0.0.1:$PORT -> server port 6443)."
    ;;
  status)
    if alive; then
      echo "The SSH forward is open (127.0.0.1:$PORT -> the Kubernetes API of the server)."
    else
      echo "The SSH forward is closed. Open it with: make admin-up"
      exit 1
    fi
    ;;
  stop)
    if alive; then
      ssh -S "$SOCKET" -O exit ca4-admin >/dev/null 2>&1 || true
      echo "The SSH forward is closed."
    else
      echo "The SSH forward was not open."
    fi
    rm -f "$SOCKET"
    ;;
  *)
    echo "usage: scripts/admin-tunnel.sh start|status|stop" >&2
    exit 2
    ;;
esac
