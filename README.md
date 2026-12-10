# rjdap

## RJDAP: UDP job dispatch (Phase 2, in progress)

DEMO Video Link: https://drive.google.com/file/d/1QOvAKRsMP8VZ33LPmMsCFijljELs_e5d/view?usp=sharing (Phase 1 prototype)

One Command Hub sends tasks to at least four Workers over UDP. Each task asks for
the smallest SHA-256 digests in a number range. Only the Python standard library
is used.

Run the baseline (one Hub, four Workers, 1000 tasks) from the repository root:

```powershell
py scripts\run_baseline.py
```

The script prints `BASELINE_PASS` and writes the CSV logs to
`results\baseline\<date_time>\`. To run the parts separately, in different
terminals:

```powershell
py src\server.py --port 9000 --tasks 20
py src\worker.py --port 9000 --log results\worker1.csv
```

Start four workers; stop each one with Ctrl-C. Run the tests with:

```powershell
py -m unittest discover -s tests -t .
```

## Status

- [x] Message formats, join, four-worker barrier, task queue, dispatch and ACK,
      result registration (K = 1 development setting).
- [ ] Task lease, adaptive timeout, crash recovery.
- [ ] Fragmentation (K = 32).
- [ ] Linux `tc netem` experiments and plots.
