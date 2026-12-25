import argparse
import socket
import statistics
import struct
import time


def run_probe(port, rounds, wait):
    hub = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    hub.bind(("127.0.0.1", port))
    hub.settimeout(wait)
    worker = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    worker.bind(("127.0.0.1", 0))
    worker.settimeout(wait)
    hub_address = hub.getsockname()

    up = []
    down = []
    trips = []
    lost = 0
    for number in range(rounds):
        worker.sendto(struct.pack("!d", time.perf_counter()), hub_address)
        try:
            data, address = hub.recvfrom(100)
        except socket.timeout:
            lost = lost + 1
            continue
        up_ms = (time.perf_counter() - struct.unpack("!d", data)[0]) * 1000
        up.append(up_ms)

        hub.sendto(struct.pack("!d", time.perf_counter()), address)
        try:
            data, address = worker.recvfrom(100)
        except socket.timeout:
            lost = lost + 1
            continue
        down_ms = (time.perf_counter() - struct.unpack("!d", data)[0]) * 1000
        down.append(down_ms)
        trips.append(up_ms + down_ms)

    hub.close()
    worker.close()
    return up, down, trips, lost


def judge(up, down, delay_ms):
    if len(up) == 0 or len(down) == 0:
        return False
    if statistics.median(up) >= 20:
        return False
    if statistics.median(down) < delay_ms - 20 or statistics.median(down) > delay_ms + 30:
        return False
    return True


def show(name, values):
    if len(values) == 0:
        print(name + " no packets arrived")
        return
    print(name + " median=" + str(round(statistics.median(values), 1))
          + " max=" + str(round(max(values), 1)))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--rounds", type=int, default=30)
    parser.add_argument("--wait", type=float, default=1.0)
    parser.add_argument("--expect-delay", type=float, default=None)
    args = parser.parse_args()

    up, down, trips, lost = run_probe(args.port, args.rounds, args.wait)
    print("rounds=" + str(args.rounds) + " lost=" + str(lost))
    show("worker_to_hub_ms", up)
    show("hub_to_worker_ms", down)
    show("round_trip_ms", trips)
    if args.expect_delay is not None:
        if judge(up, down, args.expect_delay):
            print("DIRECTION_OK: only the Hub's outgoing packets are delayed")
        else:
            raise SystemExit("DIRECTION_WRONG: the delay is not only on the Hub's outgoing packets")


if __name__ == "__main__":
    main()
