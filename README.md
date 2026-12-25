# RJDAP: Reliable Job Dispatch & Aggregation Protocol

RJDAP is an application-layer protocol over UDP. One Command Hub gives tasks to
at least four Workers and registers exactly one result for each task, even when
packets are lost or delayed, or a Worker crashes. Each task asks for the 32
smallest SHA-256 digests in a number range.

CSE361 Computer Networks, Project 2.
Team: Mina Malak, Giovanni Ayman, Mohab Mohamed.

- Final Mini-RFC: [sections 1 to 9](docs/Networks%20Phase%203%20Mini-RFC.pdf)
- Final technical report: [architecture, decisions and results](docs/Networks%20Phase%203%20Technical%20Report.pdf)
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

Run every command from the repository root. On Linux, use `python3` and `/`
instead of `py` and `\`.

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

## Experiments (Linux only)

Four scenarios, 1000 tasks each, five runs each: baseline, one Worker killed
while computing, 10% packet loss, and 150 ms delay on the Hub's outgoing packets.

```bash
# one short run, kept apart from the official results
sudo python3 scripts/run_experiments.py --scenario loss --seed 1 --tasks 60 \
    --range-size 700000 --results results/demo

# one full run (scenario: baseline, crash, loss or delay)
sudo python3 scripts/run_experiments.py --scenario loss --seed 1 --range-size 700000

# all 20 runs, about one hour
sudo bash scripts/run_experiments.sh 700000

# tables and plots from the saved runs (needs matplotlib)
python3 scripts/plot.py
```

Each full run is saved in `results/official/<scenario>/<date_time>_seed<N>/` with
its settings (`metadata.json`), packet capture, logs and metrics. `--range-size`
sets how long one task takes; 700000 gave about 450 ms on our test VM.

### netem commands

The run script applies and removes these by itself, using
`scripts/netem_apply.sh` and `scripts/netem_clear.sh`. `<N>` is the run's seed.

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

Remove either one:

```bash
sudo tc qdisc del dev lo root
```

To check that the delay is on one direction only, apply it and run
`python3 scripts/netem_probe.py --expect-delay 150`.

Packet capture:

```bash
sudo tcpdump -i lo -Z root -U -w capture.pcap udp port 9000
```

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
