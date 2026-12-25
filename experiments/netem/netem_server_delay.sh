#!/usr/bin/env bash

set -euo pipefail

ACTION="${1:-}"
IFACE="${2:-lo}"
PORT="${3:-9000}"
DELAY="${4:-150ms}"

if [[ "${FLEETPULSE_ISOLATED_NETEM:-}" != 1 || "$IFACE" != lo || "$(uname -s)" != Linux ]]; then
    echo "Use this script only on loopback inside an isolated Linux experiment namespace." >&2
    exit 2
fi

case "$ACTION" in
  apply)
    if [[ "$(tc qdisc show dev "$IFACE")" != "qdisc noqueue "* ]]; then
        echo "Loopback already has a queueing discipline." >&2
        exit 2
    fi
    tc qdisc add dev "$IFACE" root handle 1: prio bands 3 \
      priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
    trap 'tc qdisc del dev "$IFACE" root' ERR
    tc qdisc add dev "$IFACE" parent 1:3 handle 30: netem delay "$DELAY"
    tc filter add dev "$IFACE" parent 1: protocol ip prio 1 u32 \
      match ip protocol 17 0xff \
      match ip sport "$PORT" 0xffff \
      match u8 6 0xff at 31 \
      flowid 1:3
    trap - ERR
    echo "Applied $DELAY to ACK_RESULT packets from UDP source port $PORT on $IFACE."
    tc qdisc show dev "$IFACE"
    tc filter show dev "$IFACE"
    ;;
  show)
    tc qdisc show dev "$IFACE"
    tc filter show dev "$IFACE"
    ;;
  remove)
    if tc qdisc show dev "$IFACE" | grep -q '^qdisc netem 30: parent 1:3 '; then
        tc qdisc del dev "$IFACE" root
    fi
    tc qdisc show dev "$IFACE"
    ;;
  *)
    echo "usage: $0 apply|show|remove [iface] [server_port] [delay]" >&2
    echo "defaults: iface=lo server_port=9000 delay=150ms" >&2
    exit 2
    ;;
esac
