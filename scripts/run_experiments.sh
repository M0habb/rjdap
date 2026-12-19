#!/bin/bash
# All official runs: 4 scenarios, seeds 1 to 5. A failed run is kept and the next one starts.
# usage: sudo bash scripts/run_experiments.sh RANGE_SIZE
RANGE_SIZE=$1
case "$RANGE_SIZE" in
    ''|*[!0-9]*)
        echo "usage: sudo bash scripts/run_experiments.sh RANGE_SIZE" >&2
        exit 2 ;;
esac

cd "$(dirname "$0")/.." || exit 1
FAILED=0
for SCENARIO in baseline crash loss delay; do
    for SEED in 1 2 3 4 5; do
        python3 scripts/run_experiments.py --scenario "$SCENARIO" --seed "$SEED" \
            --range-size "$RANGE_SIZE" || FAILED=$((FAILED + 1))
    done
done
echo "failed runs: $FAILED of 20"
[ "$FAILED" -eq 0 ]
