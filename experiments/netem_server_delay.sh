#!/usr/bin/env bash
# 150 ms delay on SERVER OUTBOUND traffic only (Delayed ACKs scenario).
#
# Everything runs on one machine over loopback, so delaying the whole "lo"
# interface would also delay worker -> server packets (heartbeats, results).
# Instead we only delay UDP packets whose SOURCE port is the server port.
#
#   sudo ./experiments/netem_server_delay.sh apply  [iface] [server_port] [delay]
#   sudo ./experiments/netem_server_delay.sh show   [iface]
#   sudo ./experiments/netem_server_delay.sh remove [iface]
#
# defaults: iface=lo server_port=9000 delay=150ms
#
# If the server runs on its own machine, delaying that machine's whole
# interface is enough:  sudo tc qdisc add dev eth0 root netem delay 150ms
#
# capture while it runs (server side):
#   sudo tcpdump -i lo -w delayed_ack_run1.pcap udp port 9000

set -euo pipefail

ACTION="${1:-}"
IFACE="${2:-lo}"
PORT="${3:-9000}"
DELAY="${4:-150ms}"

case "$ACTION" in
  apply)
    tc qdisc del dev "$IFACE" root 2>/dev/null || true
    # 3 normal bands + a 4th band that carries the netem delay
    tc qdisc add dev "$IFACE" root handle 1: prio bands 4
    tc qdisc add dev "$IFACE" parent 1:4 handle 40: netem delay "$DELAY"
    # UDP (protocol 17) with source port = server port -> delayed band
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
    echo "usage: $0 apply|show|remove [iface] [server_port] [delay]" >&2
    exit 2
    ;;
esac
