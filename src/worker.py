import argparse
import hashlib
import os
import select
import socket
import time

import protocol as p
from eventlog import EventLog
from rtt import RttEstimator

JOIN_SENDS = 6
RESULT_SENDS = 6
NACK_BURSTS = 3
ACTIVE_HEARTBEAT = 0.25
IDLE_HEARTBEAT = 1.0
SLICE_TIME = 0.005
HASHES_PER_CHECK = 128


class Worker:
    def __init__(self, sock, hub_address, k=p.TOP_K, log=None):
        self.sock = sock
        self.hub_address = hub_address
        self.k = k
        self.log = log
        self.worker_id = 0
        self.failed = False
        self.join_sends = 0
        self.rtt = RttEstimator()    # for the Hub
        self.join_sent_at = 0.0
        self.join_deadline = 0.0
        self.assign_seq = 0
        self.assignment = None
        self.computing = False
        self.next_number = 0
        self.progress = 0
        self.best = []
        self.result_packets = []
        self.fragment_id = 0
        self.nack_bursts = 0
        self.result_sends = 0
        self.result_sent_at = 0.0
        self.result_deadline = 0.0
        self.next_heartbeat = 0.0

    def write(self, event, task_id=0, detail=""):
        if self.log is not None:
            self.log.write("worker", event, "hub", task_id, detail)

    def send(self, packet):
        message = p.decode(packet)
        try:
            self.sock.sendto(packet, self.hub_address)
        except OSError as error:
            self.write("send_failed", message.task_id, str(error))
            return
        self.write("send", message.task_id, "type=" + str(message.message_type) + " bytes=" + str(len(packet)))

    def send_heartbeat(self, now):
        if self.computing or self.result_packets:
            task_id = self.assignment[0]
            attempt = self.assignment[1]
            progress = self.progress
            self.next_heartbeat = now + ACTIVE_HEARTBEAT
        else:
            task_id = 0
            attempt = 0
            progress = 0
            self.next_heartbeat = now + IDLE_HEARTBEAT
        payload = p.pack_heartbeat(task_id, progress)
        self.send(p.encode(p.Message(p.HEARTBEAT, task_id, self.worker_id, attempt, payload)))

    def tick(self, now):
        if self.worker_id == 0:
            self.send_join(now)
            return
        if self.result_packets and now >= self.result_deadline:
            self.resend_result(now)
        if now >= self.next_heartbeat:
            self.send_heartbeat(now)

    def send_join(self, now):
        if now < self.join_deadline:
            return
        if self.join_sends > 0:
            self.rtt.backoff()    # the last JOIN timed out
        if self.join_sends >= JOIN_SENDS:
            self.failed = True
            self.write("join_failed")
            return
        self.send(p.encode(p.Message(p.WORKER_JOIN)))
        self.join_sends = self.join_sends + 1
        self.join_sent_at = now
        self.join_deadline = now + self.rtt.rto

    def measure(self, sent_at, task_id, now):
        seconds = now - sent_at
        self.rtt.sample(seconds)
        self.write("rtt_sample", task_id,
                   "sample_ms=" + str(round(seconds * 1000)) + " rto_ms=" + str(round(self.rtt.rto * 1000)))

    def resend_result(self, now):
        self.rtt.backoff()
        if self.result_sends >= RESULT_SENDS:
            self.write("result_given_up", self.assignment[0])
            self.result_packets = []
            self.send_heartbeat(now)
            return
        self.send_result()
        self.result_sends = self.result_sends + 1
        self.result_deadline = now + self.rtt.rto

    def handle(self, packet, address, now):
        if address != self.hub_address:
            return
        try:
            message = p.validate(p.decode(packet), p.FROM_HUB)
        except p.ProtocolError as error:
            self.write("drop", detail=str(error))
            return
        self.write("recv", message.task_id, "type=" + str(message.message_type) + " bytes=" + str(len(packet)))

        if self.worker_id == 0:
            if message.message_type == p.JOIN_ACK:
                self.worker_id = message.worker_id
                if self.join_sends == 1:    # Karn's rule
                    self.measure(self.join_sent_at, 0, now)
                print("Joined as worker", self.worker_id)
                self.send_heartbeat(now)
            return
        if message.worker_id != self.worker_id:
            return

        if message.message_type == p.TASK_DISPATCH:
            self.handle_dispatch(message, now)
        elif message.message_type == p.ACK_RESULT:
            self.handle_ack_result(message, now)
        elif message.message_type == p.FRAGMENT_NACK:
            self.handle_nack(message)

    def handle_dispatch(self, message, now):
        start, end, assign_seq = p.unpack_dispatch(message.payload)
        offered = (message.task_id, message.attempt, start, end)
        if assign_seq < self.assign_seq:
            self.write("old_dispatch", message.task_id)
            return
        if assign_seq == self.assign_seq:
            if offered == self.assignment:
                self.send_ack_dispatch(message)
            else:
                self.write("dispatch_conflict", message.task_id)
            return

        self.assign_seq = assign_seq
        self.assignment = offered
        self.computing = True
        self.next_number = start
        self.progress = 0
        self.best = []
        self.result_packets = []
        self.send_ack_dispatch(message)
        self.next_heartbeat = min(self.next_heartbeat, now + ACTIVE_HEARTBEAT)
        self.write("compute_start", message.task_id)

    def send_ack_dispatch(self, message):
        ack = p.Message(p.ACK_DISPATCH, message.task_id, self.worker_id, message.attempt)
        self.send(p.encode(ack))

    def handle_ack_result(self, message, now):
        if not self.is_current_result(message):
            return
        # Karn's rule: no sample if the result or any of its fragments was sent again.
        if self.result_sends == 1 and self.nack_bursts == 0:
            self.measure(self.result_sent_at, message.task_id, now)
        self.result_packets = []
        self.send_heartbeat(now)

    def is_current_result(self, message):
        if not self.result_packets:
            return False
        return message.task_id == self.assignment[0] and message.attempt == self.assignment[1]

    def handle_nack(self, message):
        # A NACK resends only the missing packets and never touches the full-result timer.
        if not self.is_current_result(message) or message.fragment_id != self.fragment_id:
            return
        if len(self.result_packets) == 1 or self.nack_bursts >= NACK_BURSTS:
            return
        missing = p.unpack_nack(message.payload)
        for index in missing:
            if index >= len(self.result_packets):
                self.write("bad_nack", message.task_id)
                return
        self.nack_bursts = self.nack_bursts + 1
        self.write("nack_burst", message.task_id, "missing=" + str(missing))
        for index in missing:
            self.send(self.result_packets[index])

    def add_number(self, number):
        digest = hashlib.sha256(str(number).encode("ascii")).digest()
        pair = (digest, number)
        if len(self.best) < self.k or pair < self.best[-1]:
            self.best.append(pair)
            self.best.sort()
            del self.best[self.k:]

    def compute_slice(self):
        end = self.assignment[3]
        stop_time = time.monotonic() + SLICE_TIME
        while self.next_number <= end:
            last = min(self.next_number + HASHES_PER_CHECK - 1, end)
            for number in range(self.next_number, last + 1):
                self.add_number(number)
            self.progress = self.progress + last - self.next_number + 1
            self.next_number = last + 1
            if time.monotonic() >= stop_time:
                break
        if self.next_number > end:
            self.finish_task(time.monotonic())

    def finish_task(self, now):
        task_id = self.assignment[0]
        attempt = self.assignment[1]
        entries = []
        for digest, number in self.best:
            entries.append((number, digest))
        payload = p.pack_result(p.STATUS_OK, entries)
        self.result_packets = self.make_result_packets(task_id, attempt, payload)
        self.nack_bursts = 0
        self.computing = False
        self.write("compute_end", task_id)
        self.send_result()
        self.result_sends = 1
        self.result_sent_at = now
        self.result_deadline = now + self.rtt.rto

    def make_result_packets(self, task_id, attempt, payload):
        chunks = []
        for offset in range(0, len(payload), p.MAX_PAYLOAD_SIZE):
            chunks.append(payload[offset:offset + p.MAX_PAYLOAD_SIZE])
        fragment_id = 0
        if len(chunks) > 1:
            # Fragment_ID is 16 bits and 0 means "not fragmented", so it wraps back to 1.
            self.fragment_id = self.fragment_id % 65535 + 1
            fragment_id = self.fragment_id
        packets = []
        for index in range(len(chunks)):
            message = p.Message(p.TASK_RESULT, task_id, self.worker_id, attempt, chunks[index],
                                fragment_id, index, len(chunks))
            packets.append(p.encode(message))
        return packets

    def send_result(self):
        for packet in self.result_packets:
            self.send(packet)

    def receive(self, wait):
        for count in range(50):
            readable = select.select([self.sock], [], [], wait)[0]
            if not readable:
                return
            wait = 0
            try:
                packet, address = self.sock.recvfrom(65535)
            except ConnectionResetError:
                continue
            self.handle(packet, address, time.monotonic())

    def run(self, stop_file=None):
        while not self.failed:
            if stop_file is not None and os.path.exists(stop_file):
                break
            self.tick(time.monotonic())
            if self.computing:
                self.receive(0)
            else:
                self.receive(0.01)
            if self.computing:
                self.compute_slice()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--k", type=int, default=p.TOP_K)
    parser.add_argument("--log", default="results/worker.csv")
    parser.add_argument("--stop-file", default=None)
    args = parser.parse_args()
    if args.k < 1 or args.k > p.MAX_ENTRIES:
        raise SystemExit("--k must be 1 to " + str(p.MAX_ENTRIES))

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("", 0))
    hub_address = (socket.gethostbyname(args.host), args.port)
    log = EventLog(args.log)
    worker = Worker(sock, hub_address, args.k, log)
    try:
        worker.run(args.stop_file)
    finally:
        log.close()
        sock.close()
    if worker.failed:
        raise SystemExit("could not join the Hub")


if __name__ == "__main__":
    main()
