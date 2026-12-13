#!/usr/bin/env bash

set -euo pipefail

ACTION="${1:-}"
IFACE="${2:-lo}"
PORT="${3:-9000}"
DELAY="${4:-150ms}"

case "$ACTION" in
  apply)
    tc qdisc del dev "$IFACE" root 2>/dev/null || true
    tc qdisc add dev "$IFACE" root handle 1: prio bands 4
    tc qdisc add dev "$IFACE" parent 1:4 handle 40: netem delay "$DELAY"
    tc filter add dev "$IFACE" parent 1:0 protocol ip prio 1 u32 \
      match ip protocol 17 0xff \
      match ip sport "$PORT" 0xffff \
      flowid 1:4
    echo "applied: $DELAY on $IFACE for UDP source port $PORT (server -> workers)"
    tc qdisc show dev "$IFACE"
    tc filter show dev "$IFACE"
    ;;
  show)
    tc qdisc show dev "$IFACE"
    tc filter show dev "$IFACE"
    ;;
  remove)
    tc qdisc del dev "$IFACE" root 2>/dev/null || true
    echo "removed all qdiscs from $IFACE"
    tc qdisc show dev "$IFACE"
    ;;
  *)
    echo "usage: sudo $0 apply|show|remove [iface] [server_port] [delay]" >&2
    echo "defaults: iface=lo server_port=9000 delay=150ms" >&2
    exit 2
    ;;
esac
