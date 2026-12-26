# RJDAP: Reliable Job Dispatch & Aggregation Protocol

RJDAP is an application-layer protocol over UDP. One Command Hub gives tasks to
at least four Workers and registers exactly one result for each task, even when
packets are lost or delayed, or a Worker crashes. Each task asks for the 32
smallest SHA-256 digests in a number range.

CSE361 Computer Networks, Project 2.
Team: Mina Malak, Giovanni Ayman, Mohab Mohamed.

- Final Mini-RFC: [sections 1 to 9](docs/Networks%20Phase%203%20Mini-RFC.pdf)
- Final technical report: [architecture, decisions and results](docs/RJDAP_Technical_Architecture_Report.pdf)
- Phase 2 Mini-RFC: [sections 4 to 7](docs/Networks%20Phase%202.pdf)
- Sample packets: [docs/message_examples.md](docs/message_examples.md)
- [Demo video](https://drive.google.com/file/d/1QOvAKRsMP8VZ33LPmMsCFijljELs_e5d/view?usp=sharing) (Phase 1 prototype)

## Main features

- 22-byte binary header, CRC-32 checksum and packets of at most 512 bytes.
- The Hub starts only when four Workers are ready.
- Retransmission with a timeout that adapts to the measured round-trip time.
- Results are split into three packets, and only the missing ones are sent again.
- A 3-second task lease: the task of a crashed or stuck Worker goes to another one.
- Repeated results are recognised and never stored twice.

## Requirements

Python 3. The Hub and the Workers use only the standard library. `matplotlib` is
needed only to draw the plots. The loss and delay experiments need Linux with
`sudo`, `tc` and `tcpdump`.

Run every command from the repository root. The commands in the first sections
are for Windows PowerShell; all Linux commands are in the [Linux guide](#linux-guide).

## Quick start

Each script starts the Hub and four Workers, then checks the run:

```powershell
py scripts\run_baseline.py --tasks 60 --range-size 700000
py scripts\run_crash.py --tasks 60 --range-size 700000
```

They print `BASELINE_PASS` and `CRASH_PASS`. The CSV logs are saved in
`results\baseline\` and `results\crash\`.

### Run the parts by hand

Start the Hub in one terminal:

```powershell
py src\server.py --tasks 100 --range-size 700000
```

Then start four Workers, each in its own terminal and with its own log file
(`worker1.csv` to `worker4.csv`). All four must be ready within 15 seconds:

```powershell
py src\worker.py --log results\worker1.csv
```

The Hub prints `HUB_COMPLETE` and exits about 6.5 seconds after the last result.
Stop each Worker with Ctrl-C. To see crash recovery, stop one Worker while it is
computing: the Hub gives its task to another Worker after about 3 seconds.

### Tests

```powershell
py -m unittest discover -s tests -t .
```

## Linux guide

Tested on an Ubuntu VM in VirtualBox. Run every command from the project folder.

### 1. Setup (once)

```bash
sudo apt update
sudo apt install -y git python3 python3-matplotlib tcpdump iproute2
git clone https://github.com/M0habb/rjdap.git ~/rjdap
cd ~/rjdap
```

To copy from a VirtualBox shared folder named `rjdap` instead of cloning (repeat
after editing files on Windows):

```bash
mkdir -p ~/rjdap
cp -r /media/sf_rjdap/. ~/rjdap/
cd ~/rjdap
```

### 2. Demo (about one minute)

```bash
sudo bash scripts/demo.sh
```

It runs all four scenarios with 60 tasks each: baseline, Worker crash, 10% loss
and 150 ms delay. For each one it prints `PASS` or `FAIL`, the Hub's output and
the metrics, and it ends with `failed runs: 0 of 4`. netem is added and removed
automatically. The logs and packet captures are saved in `results/demo/`.

Without `sudo` (baseline and crash only):

```bash
python3 scripts/run_baseline.py --tasks 60 --range-size 700000
python3 scripts/run_crash.py --tasks 60 --range-size 700000
```

### 3. Watch the Hub and Workers live

Use three terminals, all in the project folder.

Terminal 1, the Hub:

```bash
python3 src/server.py --tasks 300 --range-size 700000
```

Terminal 2, four Workers (start them within 15 seconds):

```bash
for i in 1 2 3 4; do python3 src/worker.py --log results/worker$i.csv & done
```

Terminal 3, kill Worker 1 while the run is going:

```bash
pkill -9 -f worker1.csv
```

The Hub gives the dead Worker's task to another one after about 3 seconds, and
prints `HUB_COMPLETE ... reassigned=1` when all tasks are done. (`reassigned=0`
means the Worker had no task at the moment it was killed.) Then stop the other
Workers and print the metrics:

```bash
pkill -f src/worker.py
python3 src/analyze.py results
```

### 4. Unit tests

```bash
python3 -m unittest discover -s tests -t .
```

### 5. Loss and delay by hand

The run scripts use ports 9001 and 9002 by default. The delay rule only matches
port 9000, so give `--port 9000` here.

```bash
# 10% loss (the last number is the seed)
sudo bash scripts/netem_apply.sh loss 9000 1
python3 scripts/run_baseline.py --port 9000 --tasks 60 --range-size 700000
sudo bash scripts/netem_clear.sh

# 150 ms delay on the Hub's outgoing packets
sudo bash scripts/netem_apply.sh delay 9000
python3 scripts/netem_probe.py --expect-delay 150    # prints DIRECTION_OK
python3 scripts/run_baseline.py --port 9000 --tasks 60 --range-size 700000
sudo bash scripts/netem_clear.sh
```

`DRY_RUN=1 bash scripts/netem_apply.sh loss` prints the `tc` commands without
running them.

### 6. Official tests

Four scenarios, 1000 tasks each, five runs each: baseline, one Worker killed
while computing, 10% packet loss, and 150 ms delay on the Hub's outgoing packets.

All 20 runs, about one hour:

```bash
sudo bash scripts/run_experiments.sh 700000
```

It ends with `failed runs: 0 of 20`. On a laptop, keep the charger plugged in and
do not use the machine during the runs, because both change the timing.

One run of one scenario (`--seed` is 1 to 5):

```bash
sudo python3 scripts/run_experiments.py --scenario baseline --seed 1 --range-size 700000
sudo python3 scripts/run_experiments.py --scenario crash --seed 1 --range-size 700000
sudo python3 scripts/run_experiments.py --scenario loss --seed 1 --range-size 700000
sudo python3 scripts/run_experiments.py --scenario delay --seed 1 --range-size 700000
```

After the runs:

```bash
# tables and plots from the saved runs
python3 scripts/plot.py

# metrics of one run (the folder that holds hub.csv)
python3 src/analyze.py results/official/<scenario>/<date_time>_seed<N>/<run_folder>
```

Each full run is saved in `results/official/<scenario>/<date_time>_seed<N>/` with
its settings (`metadata.json`), packet capture, logs and metrics. `--range-size`
sets how long one task takes; 700000 gave about 450 ms on our test VM.

### 7. netem commands

The run scripts in sections 2 and 6 run these by themselves. `<N>` is the seed.

10% loss, in both directions on loopback:

```bash
sudo tc qdisc add dev lo root netem loss 10% seed <N>
```

150 ms delay, only on UDP packets sent from the Hub's port 9000:

```bash
sudo tc qdisc add dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms
sudo tc filter add dev lo protocol ip parent 1:0 prio 1 u32 match ip protocol 17 0xff match ip sport 9000 0xffff flowid 1:3
```

Show what is active, and remove it:

```bash
tc qdisc show dev lo
sudo tc qdisc del dev lo root
```

### 8. Packet capture

Start this in its own terminal before a run, and stop it with Ctrl-C:

```bash
sudo tcpdump -i lo -Z root -U -w capture.pcap udp port 9000
```

Use the port of the run (the Hub's default is 9000). Show the first packets:

```bash
tcpdump -r capture.pcap -X | head -n 40
```

### 9. If something goes wrong

| Problem | What to do |
|---|---|
| Everything on `lo` is slow or loses packets | `sudo bash scripts/netem_clear.sh` |
| `loopback already has a netem or other qdisc` | the same command |
| `Address already in use` | `pkill -f src/server.py; pkill -f src/worker.py` |
| `Fewer than 4 workers became ready` | start all four Workers within 15 seconds |

## Results

Five passed runs per scenario on an Ubuntu VM with 6 virtual CPUs: 1000 tasks,
4 Workers, `--range-size 700000`. Every run registered all 1000 tasks.

| Scenario | Median time | Fastest to slowest | Tasks reassigned per run | Duplicate results dropped per run |
|---|---|---|---|---|
| Baseline | 112.4 s | 110.3 to 113.6 s | 0 | 0 |
| 10% loss | 121.9 s | 120.2 to 124.1 s | 0 | 14 to 26 |
| One Worker crash | 138.5 s | 127.3 to 139.8 s | 1 | 0 |
| 150 ms delay | 150.4 s | 149.0 to 153.5 s | 0 | 0 to 3 |

All 20 runs passed. They were made on 25 December 2026 with the code of commit
`74a4d63` and are saved in `results/official_25dec/`. To make their tables and
plots again:

```bash
python3 scripts/plot.py --results results/official_25dec
```

## Project files

| Path | Contents |
|---|---|
| `src/protocol.py` | Header, checksum and the eight message types |
| `src/server.py` | Command Hub |
| `src/task_manager.py` | Task queue and result checks |
| `src/worker.py` | Worker |
| `src/rtt.py` | Adaptive timeout |
| `src/eventlog.py`, `src/analyze.py` | CSV logs and the metrics taken from them |
| `scripts/` | Run scripts, netem scripts and plots |
| `tests/` | Unit tests |
| `results/` | Logs of your own runs (not stored in Git) |

## Limits

- The Hub keeps everything in memory, so it cannot continue after a restart.
- Packets are not encrypted or authenticated.
- All experiments ran on one machine over loopback.
