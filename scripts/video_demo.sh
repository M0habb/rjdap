#!/bin/bash
# Demo for the video. It stops before each part so you can explain it.
# usage: sudo bash scripts/video_demo.sh
TASKS=60
RANGE_SIZE=700000
RESULTS=results/demo

cd "$(dirname "$0")/.." || exit 1
if [ "$(id -u)" -ne 0 ]; then
    echo "ABORT: run this with sudo (netem and tcpdump need it)" >&2
    exit 1
fi

# Wait for Enter, then clear the screen. SECONDS counts from the start of the script.
pause() {
    echo
    printf '[time %d:%02d]  ' $((SECONDS / 60)) $((SECONDS % 60))
    read -r -p "Press Enter for: $1 "
    clear
    echo "===== $1 ====="
}

# Run one scenario, then show the Hub's output and the metrics.
run_scenario() {
    python3 scripts/run_experiments.py --scenario "$1" --seed 1 --tasks "$TASKS" \
        --range-size "$RANGE_SIZE" --results "$RESULTS"
    # The newest run folder is last by name, because the name starts with the date.
    FOLDER=$(ls -d "$RESULTS/$1"/* | tail -n 1)
    cat "$FOLDER/output.txt"
    python3 src/analyze.py "$FOLDER"/*/
}

# Show one task whose fragment was lost: the Hub log, the capture and the NACK bytes.
show_nack() {
    CAP="$FOLDER/capture.pcap"
    # A NACK can be lost too, so take the first one that is in the capture.
    for TASK in $(awk -F, '$3 == "nack" { print $5 }' "$FOLDER"/*/hub.csv); do
        if [ -n "$(tcpdump -n -r "$CAP" "udp[10:4] == $TASK and udp[9] == 7" 2>/dev/null)" ]; then
            break
        fi
    done
    if [ -z "$TASK" ]; then
        echo "no FRAGMENT_NACK in this run"
        return
    fi

    echo "--- Hub log for task $TASK ---"
    grep -h ",$TASK," "$FOLDER"/*/hub.csv | grep -E ",(dispatch|nack|result|duplicate_fragment)," \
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

echo "RJDAP: Reliable Job Dispatch & Aggregation Protocol"
echo
echo "22-byte header:"
echo "  Version 1 | Type 1 | Task_ID 4 | Worker_ID 2 | Attempt_Num 2 | CRC-32 4"
echo "  Payload_Length 2 | Fragment_ID 2 | Fragment_Index 2 | Fragment_Count 2"

pause "1. baseline"
run_scenario baseline

pause "2. one Worker crash"
run_scenario crash

pause "3. 10% packet loss"
run_scenario loss

pause "4. how a lost fragment is repaired"
show_nack

pause "5. 150 ms delay"
run_scenario delay

pause "6. fragments arriving out of order"
python3 -B -m unittest -v tests.test_fragments 2>&1 | grep -E "order|nack|^Ran|^OK|FAIL|ERROR"

pause "7. results of the 1000-task runs"
sed -n '/^## Results/,/^## Project files/p' README.md | sed '$d'

echo
printf 'end of demo, total time %d:%02d\n' $((SECONDS / 60)) $((SECONDS % 60))
