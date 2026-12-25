#!/bin/bash
DEV=lo
LOSS=10%
DELAY=150ms

usage() {
    echo "usage: sudo bash scripts/netem_apply.sh loss|delay [hub_port] [seed]" >&2
    exit 2
}

run() {
    echo "+ $*"
    if [ -z "$DRY_RUN" ]; then
        "$@"
    fi
}

fail() {
    echo "FAILED: removing what was added" >&2
    run tc qdisc del dev "$DEV" root
    exit 1
}

PROFILE=$1
PORT=${2:-9000}
SEED=$3

if [ "$PROFILE" != "loss" ] && [ "$PROFILE" != "delay" ]; then
    usage
fi
case "$PORT" in
    ''|*[!0-9]*) usage ;;
esac
if [ "$PORT" -lt 1 ] || [ "$PORT" -gt 65535 ]; then
    usage
fi
case "$SEED" in
    *[!0-9]*) usage ;;
esac

if [ -z "$DRY_RUN" ]; then
    if [ "$(id -u)" -ne 0 ]; then
        echo "ABORT: run this with sudo" >&2
        exit 1
    fi
    if ! tc qdisc show dev "$DEV" | grep -q noqueue; then
        echo "ABORT: $DEV does not have the default qdisc. Run netem_clear.sh first or check it by hand:" >&2
        tc qdisc show dev "$DEV" >&2
        exit 1
    fi
fi

if [ "$PROFILE" = "loss" ]; then
    if [ -n "$SEED" ]; then
        run tc qdisc add dev "$DEV" root netem loss "$LOSS" seed "$SEED" || exit 1
    else
        run tc qdisc add dev "$DEV" root netem loss "$LOSS" || exit 1
    fi
    run tc qdisc show dev "$DEV"
    exit 0
fi

run tc qdisc add dev "$DEV" root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 || exit 1
run tc qdisc add dev "$DEV" parent 1:3 handle 30: netem delay "$DELAY" || fail
run tc filter add dev "$DEV" protocol ip parent 1:0 prio 1 u32 match ip protocol 17 0xff match ip sport "$PORT" 0xffff flowid 1:3 || fail
run tc qdisc show dev "$DEV"
run tc filter show dev "$DEV"
