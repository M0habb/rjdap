import argparse
import select
import socket
import time

import protocol as p
from eventlog import EventLog
from task_manager import ASSIGNED, TaskManager

RTO = 0.2
MAX_RTO = 1.0
DISPATCH_SENDS = 4
SETUP_DEADLINE = 15.0
GRACE = 6.5

JOINED = "JOINED"
AVAILABLE = "AVAILABLE"
BUSY = "BUSY"


class WorkerRecord:
    def __init__(self, worker_id, address):
        self.worker_id = worker_id
        self.address = address
        self.state = JOINED
        self.task = None
        self.assign_seq = 0
        self.packet = b""
        self.sends = 0
        self.timeout = RTO
        self.deadline = 0.0
        self.confirmed = False
        self.last_beat = None


class Hub:
    def __init__(self, sock, manager, k=1, workers=4, max_inflight=4, grace=GRACE, log=None):
        self.sock = sock
        self.manager = manager
        self.k = k
        self.needed_workers = workers
        self.max_inflight = max_inflight
        self.grace = grace
        self.log = log
        self.workers = {}
        self.next_worker_id = 1
        self.started = False
        self.start_time = time.monotonic()
        self.first_dispatch = None
        self.finished_at = None
        self.duplicates = 0
        self.longest_gap = 0.0

    def write(self, event, address=None, task_id=0, detail=""):
        if self.log is None:
            return
        peer = ""
        if address is not None:
            peer = address[0] + ":" + str(address[1])
        self.log.write("hub", event, peer, task_id, detail)

    def send(self, packet, address):
        message = p.decode(packet)
        try:
            self.sock.sendto(packet, address)
        except OSError as error:
            self.write("send_failed", address, message.task_id, str(error))
            return
        self.write("send", address, message.task_id, "type=" + str(message.message_type) + " bytes=" + str(len(packet)))

    def handle(self, packet, address, now):
        try:
            message = p.validate(p.decode(packet), p.FROM_WORKER)
        except p.ProtocolError as error:
            self.write("drop", address, detail=str(error))
            return
        self.write("recv", address, message.task_id, "type=" + str(message.message_type) + " bytes=" + str(len(packet)))

        if message.message_type == p.WORKER_JOIN:
            self.handle_join(address)
            return

        worker = self.workers.get(address)
        if worker is None or worker.worker_id != message.worker_id:
            self.write("drop", address, message.task_id, "unknown sender")
            return

        if message.message_type == p.HEARTBEAT:
            self.handle_heartbeat(worker, message, now)
        elif message.message_type == p.ACK_DISPATCH:
            if self.matches(worker, message):
                worker.confirmed = True
        elif message.message_type == p.TASK_RESULT:
            self.handle_result(worker, message, now)

    def matches(self, worker, message):
        if worker.task is None:
            return False
        return worker.task.task_id == message.task_id and worker.task.attempt == message.attempt

    def handle_join(self, address):
        worker = self.workers.get(address)
        if worker is None:
            worker = WorkerRecord(self.next_worker_id, address)
            self.next_worker_id = self.next_worker_id + 1
            self.workers[address] = worker
            print("Worker", worker.worker_id, "joined from", address)
            self.write("join", address, detail="worker_id=" + str(worker.worker_id))
        self.send(p.encode(p.Message(p.JOIN_ACK, worker_id=worker.worker_id)), address)

    def handle_heartbeat(self, worker, message, now):
        if message.task_id == 0:
            if worker.state == JOINED:
                worker.state = AVAILABLE
                self.write("ready", worker.address, detail="worker_id=" + str(worker.worker_id))
        elif self.matches(worker, message):
            worker.confirmed = True
            if worker.last_beat is not None:
                self.longest_gap = max(self.longest_gap, now - worker.last_beat)
            worker.last_beat = now

    def handle_result(self, worker, message, now):
        if message.fragment_count > 1:
            self.write("drop", worker.address, message.task_id, "fragments are not supported yet")
            return
        code = self.manager.classify(message.task_id, message.worker_id, message.attempt,
                                     message.payload, self.k)
        self.write("result", worker.address, message.task_id, "code=" + str(code))
        if code == p.ACK_DUPLICATE:
            self.duplicates = self.duplicates + 1

        if self.matches(worker, message) and worker.task.state != ASSIGNED:
            worker.task = None
            if code == p.ACK_ACCEPTED:
                worker.state = AVAILABLE
            else:
                worker.state = JOINED

        if self.manager.all_done() and self.finished_at is None:
            self.finished_at = now
            self.write("run_complete")
            print("All tasks are complete")

        ack = p.Message(p.ACK_RESULT, message.task_id, message.worker_id, message.attempt,
                        p.pack_ack_result(code))
        self.send(p.encode(ack), worker.address)

    def check_timers(self, now):
        for worker in self.workers.values():
            if worker.state != BUSY or worker.confirmed or now < worker.deadline:
                continue
            if worker.sends >= DISPATCH_SENDS:
                self.write("dispatch_failed", worker.address, worker.task.task_id)
                self.manager.requeue(worker.task)
                worker.task = None
                worker.state = JOINED
            else:
                self.send(worker.packet, worker.address)
                worker.sends = worker.sends + 1
                worker.timeout = min(worker.timeout * 2, MAX_RTO)
                worker.deadline = now + worker.timeout

    def assign(self, now):
        ready = 0
        busy = 0
        for worker in self.workers.values():
            if worker.state == AVAILABLE:
                ready = ready + 1
            if worker.state == BUSY:
                busy = busy + 1
        if not self.started:
            if ready < self.needed_workers:
                return
            self.started = True

        for worker in self.workers.values():
            if busy >= self.max_inflight:
                break
            if worker.state != AVAILABLE:
                continue
            task = self.manager.next_task(worker.worker_id)
            if task is None:
                break
            self.dispatch(worker, task, now)
            busy = busy + 1

    def dispatch(self, worker, task, now):
        worker.assign_seq = worker.assign_seq + 1
        payload = p.pack_dispatch(task.start, task.end, worker.assign_seq)
        message = p.Message(p.TASK_DISPATCH, task.task_id, worker.worker_id, task.attempt, payload)
        worker.packet = p.encode(message)
        worker.task = task
        worker.state = BUSY
        worker.confirmed = False
        worker.sends = 1
        worker.timeout = RTO
        worker.deadline = now + RTO
        worker.last_beat = None
        if self.first_dispatch is None:
            self.first_dispatch = now
        self.write("dispatch", worker.address, task.task_id, "attempt=" + str(task.attempt))
        self.send(worker.packet, worker.address)

    def setup_expired(self, now):
        return not self.started and now - self.start_time >= SETUP_DEADLINE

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

    def run(self):
        while True:
            self.check_timers(time.monotonic())
            self.receive(0.01)
            now = time.monotonic()
            self.assign(now)
            if self.setup_expired(now):
                self.write("setup_failed")
                print("Fewer than", self.needed_workers, "workers became ready")
                return False
            if self.finished_at is not None and now - self.finished_at >= self.grace:
                return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--tasks", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--max-inflight", type=int, default=4)
    parser.add_argument("--k", type=int, default=1)
    parser.add_argument("--base", type=int, default=1000000)
    parser.add_argument("--range-size", type=int, default=20000)
    parser.add_argument("--grace", type=float, default=GRACE)
    parser.add_argument("--log", default="results/hub.csv")
    args = parser.parse_args()
    if args.k < 1 or args.k > 12 or args.k > args.range_size:
        raise SystemExit("--k must be 1 to 12 and not larger than --range-size")

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((args.host, args.port))
    log = EventLog(args.log)
    manager = TaskManager(args.tasks, args.base, args.range_size)
    hub = Hub(sock, manager, args.k, args.workers, args.max_inflight, args.grace, log)
    print("HUB_READY", args.port, flush=True)
    try:
        finished = hub.run()
    finally:
        log.close()
        sock.close()
    if not finished:
        raise SystemExit(1)
    time_ms = int((hub.finished_at - hub.first_dispatch) * 1000)
    print("HUB_COMPLETE tasks=" + str(manager.completed)
          + " time_ms=" + str(time_ms)
          + " duplicates=" + str(hub.duplicates)
          + " longest_heartbeat_gap_ms=" + str(int(hub.longest_gap * 1000)))


if __name__ == "__main__":
    main()
