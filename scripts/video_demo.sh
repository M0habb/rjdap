#!/bin/bash
# Small demo for the video. Start it, explain the architecture while it runs, then come back.
# It runs all four scenarios without stopping and ends with one summary table.
# usage: sudo bash scripts/video_demo.sh [tasks per scenario]
TASKS=${1:-60}
RANGE_SIZE=700000
RESULTS=results/demo

cd "$(dirname "$0")/.." || exit 1
if [ "$(id -u)" -ne 0 ]; then
    echo "ABORT: run this with sudo (netem and tcpdump need it)" >&2
    exit 1
fi

# SECONDS counts from the start of the script.
now() {
    printf '%d:%02d' $((SECONDS / 60)) $((SECONDS % 60))
}

# Read one value from the metrics of a run.
metric() {
    echo "$METRICS" | grep "^$1=" | cut -d= -f2
}

# Show one task whose fragment was lost: the Hub log, the capture and the NACK bytes.
show_nack() {
    CAP="$LOSS_FOLDER/capture.pcap"
    # A NACK can be lost too, so take the first one that is in the capture.
    for TASK in $(awk -F, '$3 == "nack" { print $5 }' "$LOSS_FOLDER"/*/hub.csv); do
        if [ -n "$(tcpdump -n -r "$CAP" "udp[10:4] == $TASK and udp[9] == 7" 2>/dev/null)" ]; then
            break
        fi
    done
    if [ -z "$TASK" ]; then
        echo "no FRAGMENT_NACK in this run"
        return
    fi

    echo "--- Hub log for task $TASK ---"
    grep -h ",$TASK," "$LOSS_FOLDER"/*/hub.csv | grep -E ",(dispatch|nack|result|duplicate_fragment)," \
        | cut -d, -f1,3- | cut -c12-
    echo
    echo "--- packets of task $TASK in the capture ---"
    tcpdump -n -r "$CAP" "udp[10:4] == $TASK and (udp[9] == 5 or udp[9] == 6 or udp[9] == 7)" 2>/dev/null
    echo
    echo "--- the FRAGMENT_NACK bytes (the RJDAP header starts at 01 07) ---"
    tcpdump -n -r "$CAP" -c 1 -X "udp[10:4] == $TASK and udp[9] == 7" 2>/dev/null
}

bash scripts/netem_clear.sh
clear
SECONDS=0
echo "RJDAP demo: 4 scenarios, $TASKS tasks each, 4 Workers"

TABLE=""
NUMBER=0
FAILED=0
for SCENARIO in baseline crash loss delay; do
    NUMBER=$((NUMBER + 1))
    echo
    echo "===== [$(now)] running $SCENARIO ($NUMBER of 4) ====="
    STATUS=PASS
    python3 scripts/run_experiments.py --scenario "$SCENARIO" --seed 1 --tasks "$TASKS" \
        --range-size "$RANGE_SIZE" --results "$RESULTS" || STATUS=FAIL
    if [ "$STATUS" = "FAIL" ]; then
        FAILED=$((FAILED + 1))
    fi

    # The newest run folder is last by name, because the name starts with the date.
    FOLDER=$(ls -d "$RESULTS/$SCENARIO"/* | tail -n 1)
    if [ "$SCENARIO" = "loss" ]; then
        LOSS_FOLDER=$FOLDER
    fi
    METRICS=$(python3 src/analyze.py "$FOLDER"/*/)
    TABLE+=$(printf '%-10s %-6s %10s %11s %11s' "$SCENARIO" "$STATUS" \
        "$(metric total_completion_time_ms)" "$(metric reassigned_task_count)" \
        "$(metric duplicate_results_dropped)")$'\n'
done

clear
echo "===== results after $(now): $TASKS tasks in each scenario ====="
echo
printf '%-10s %-6s %10s %11s %11s\n' scenario status time_ms reassigned duplicates
printf '%s' "$TABLE"
echo
if [ "$FAILED" -eq 0 ]; then
    echo "EVERYTHING IS WORKING: all 4 scenarios passed"
else
    echo "NOT WORKING: $FAILED of 4 scenarios failed"
fi

echo
read -r -p "Press Enter for: how a lost fragment is repaired "
clear
show_nack

echo
read -r -p "Press Enter for: fragments arriving out of order "
clear
python3 -B -m unittest -v tests.test_fragments 2>&1 | grep -E "order|nack|^Ran|^OK|FAIL|ERROR"
