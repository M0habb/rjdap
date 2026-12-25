#!/bin/bash
DEV=lo

run() {
    echo "+ $*"
    if [ -z "$DRY_RUN" ]; then
        "$@"
    fi
}

if [ -z "$DRY_RUN" ]; then
    if [ "$(id -u)" -ne 0 ]; then
        echo "ABORT: run this with sudo" >&2
        exit 1
    fi
    CURRENT=$(tc qdisc show dev "$DEV")
    if echo "$CURRENT" | grep -q noqueue; then
        echo "nothing to clear: $DEV has the default qdisc"
        exit 0
    fi
    if ! echo "$CURRENT" | grep -q -e netem -e prio; then
        echo "ABORT: $DEV has a qdisc that this project did not add:" >&2
        echo "$CURRENT" >&2
        exit 1
    fi
fi

run tc qdisc del dev "$DEV" root || exit 1
run tc qdisc show dev "$DEV"
