import argparse
import select
import socket
import time

import protocol as p
from eventlog import EventLog
from rtt import RttEstimator
from task_manager import ASSIGNED, TaskManager

DISPATCH_SENDS = 4
SETUP_DEADLINE = 15.0
GRACE = 6.5
LEASE = 3.0
LIVENESS = 3.0
NACK_WAIT = 0.05
NACK_ROUNDS = 3
RECORD_LIFETIME = 1.0
RECORDS_PER_WORKER = 4
MAX_RECORDS = 64

JOINED = "JOINED"
AVAILABLE = "AVAILABLE"
BUSY = "BUSY"
QUARANTINED = "QUARANTINED"
DEAD = "DEAD"


class WorkerRecord:
    def __init__(self, worker_id, address):
        self.worker_id = worker_id
        self.address = address
        self.state = JOINED
        self.task = None
        self.assign_seq = 0
        self.packet = b""
        self.sends = 0
        self.rtt = RttEstimator()
        self.sent_at = 0.0
        self.deadline = 0.0
        self.confirmed = False
        self.last_beat = None
        self.last_seen = 0.0
        self.lease_deadline = 0.0
        self.last_progress = 0


class FragmentRecord:
    # One result that has only partly arrived.
    def __init__(self, address, count, now):
        self.address = address
        self.count = count
        self.parts = {}    # fragment index -> payload bytes
        self.first_seen = now
        self.next_nack = now + NACK_WAIT
        self.rounds = 0


class Hub:
    def __init__(self, sock, manager, k=p.TOP_K, workers=4, max_inflight=4, grace=GRACE, log=None):
        self.sock = sock
        self.manager = manager
        self.k = k
        self.needed_workers = workers
        self.max_inflight = max_inflight
        self.grace = grace
        self.log = log
        self.workers = {}
        self.records = {}    # (worker_id, task_id, attempt, fragment_id) -> FragmentRecord
        # 2 header bytes and 40 bytes per entry, split into packets (rounded up).
        result_size = 2 + k * p.ENTRY_LAYOUT.size
        self.fragment_count = (result_size + p.MAX_PAYLOAD_SIZE - 1) // p.MAX_PAYLOAD_SIZE
        self.next_worker_id = 1
        self.started = False
        self.start_time = time.monotonic()
        self.first_dispatch = None
        self.finished_at = None
        self.duplicates = 0
        self.longest_gap = 0.0
        self.expired_from = {}    # task_id -> worker_id that timed out on it
        self.reassigned = set()   # task_ids later given to a different worker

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
            self.handle_join(address, now)
            return

        worker = self.workers.get(address)
        if worker is None or worker.worker_id != message.worker_id:
            self.write("drop", address, message.task_id, "unknown sender")
            return

        # Apply any deadline that has already passed before the packet can change state.
        self.check_deadlines(worker, now)
        worker.last_seen = now

        if message.message_type == p.HEARTBEAT:
            self.handle_heartbeat(worker, message, now)
        elif message.message_type == p.ACK_DISPATCH:
            if self.matches(worker, message):
                self.measure(worker, message.task_id, now)
                self.confirm(worker, 0, now)
        elif message.message_type == p.TASK_RESULT:
            self.handle_result(worker, message, now)

    def matches(self, worker, message):
        if worker.task is None:
            return False
        return worker.task.task_id == message.task_id and worker.task.attempt == message.attempt

    def confirm(self, worker, progress, now):
        # Only the first confirmation starts the lease; repeats change nothing.
        if not worker.confirmed:
            worker.confirmed = True
            worker.last_progress = progress
            worker.lease_deadline = now + LEASE

    def measure(self, worker, task_id, now):
        # Karn's rule: only the ACK of a dispatch that was sent once is measured.
        # An ACK that arrives after the dispatch is already confirmed is ignored.
        if worker.confirmed or worker.sends != 1:
            return
        seconds = now - worker.sent_at
        worker.rtt.sample(seconds)
        self.write("rtt_sample", worker.address, task_id,
                   "sample_ms=" + str(round(seconds * 1000)) + " rto_ms=" + str(round(worker.rtt.rto * 1000)))

    def handle_join(self, address, now):
        worker = self.workers.get(address)
        if worker is None:
            worker = WorkerRecord(self.next_worker_id, address)
            self.next_worker_id = self.next_worker_id + 1
            self.workers[address] = worker
            print("Worker", worker.worker_id, "joined from", address)
            self.write("join", address, detail="worker_id=" + str(worker.worker_id))
        worker.last_seen = now
        self.send(p.encode(p.Message(p.JOIN_ACK, worker_id=worker.worker_id)), address)

    def handle_heartbeat(self, worker, message, now):
        if message.task_id == 0:
            # A BUSY worker stays BUSY: this beat may have overtaken its result.
            if worker.state in (JOINED, QUARANTINED, DEAD):
                worker.state = AVAILABLE
                self.write("ready", worker.address, detail="worker_id=" + str(worker.worker_id))
        elif self.matches(worker, message):
            progress = p.unpack_heartbeat(message.payload)[1]
            if not worker.confirmed:
                self.confirm(worker, progress, now)
            elif progress > worker.last_progress:
                worker.last_progress = progress
                worker.lease_deadline = now + LEASE
            if worker.last_beat is not None:
                self.longest_gap = max(self.longest_gap, now - worker.last_beat)
            worker.last_beat = now

    def handle_result(self, worker, message, now):
        if message.fragment_count > 1:
            message = self.reassemble(worker, message, now)
            if message is None:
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
                worker.state = QUARANTINED
                # An error is not a timeout, so the next assignment is not counted.
                self.expired_from.pop(message.task_id, None)

        if self.manager.all_done() and self.finished_at is None:
            self.finished_at = now
            self.write("run_complete")
            print("All tasks are complete")

        ack = p.Message(p.ACK_RESULT, message.task_id, message.worker_id, message.attempt,
                        p.pack_ack_result(code))
        self.send(p.encode(ack), worker.address)

    def reassemble(self, worker, message, now):
        # Returns the whole result once every fragment is here, otherwise None.
        if message.fragment_count != self.fragment_count:
            self.write("drop", worker.address, message.task_id, "wrong fragment count")
            return None
        key = (message.worker_id, message.task_id, message.attempt, message.fragment_id)
        record = self.records.get(key)
        if record is not None and now >= record.first_seen + RECORD_LIFETIME:
            self.discard(key, "reassembly_timeout")
            record = None
        if record is None:
            self.make_room(message.worker_id)
            record = FragmentRecord(worker.address, message.fragment_count, now)
            self.records[key] = record

        index = message.fragment_index
        if index in record.parts:
            if record.parts[index] == message.payload:
                self.write("duplicate_fragment", worker.address, message.task_id, "index=" + str(index))
            else:
                self.discard(key, "fragment_conflict")
            return None
        record.parts[index] = message.payload
        record.next_nack = now + NACK_WAIT
        if len(record.parts) < record.count:
            return None

        del self.records[key]
        payload = b""
        for number in range(record.count):
            payload = payload + record.parts[number]
        return p.Message(p.TASK_RESULT, message.task_id, message.worker_id, message.attempt, payload)

    def make_room(self, worker_id):
        # Before adding a record, evict the oldest one if a limit has been reached.
        own = []
        for key in self.records:
            if key[0] == worker_id:
                own.append(key)
        if len(own) >= RECORDS_PER_WORKER:
            self.discard(self.oldest(own), "record_evicted")
        elif len(self.records) >= MAX_RECORDS:
            self.discard(self.oldest(self.records), "record_evicted")

    def oldest(self, keys):
        best = None
        for key in keys:
            if best is None or self.records[key].first_seen < self.records[best].first_seen:
                best = key
        return best

    def discard(self, key, reason):
        record = self.records.pop(key)
        self.write(reason, record.address, key[1], "fragment_id=" + str(key[3]))

    def check_records(self, now):
        # list() because discard() changes the dictionary while we loop.
        for key, record in list(self.records.items()):
            if now >= record.first_seen + RECORD_LIFETIME:
                self.discard(key, "reassembly_timeout")
            elif now >= record.next_nack:
                if record.rounds >= NACK_ROUNDS:
                    self.discard(key, "reassembly_failed")
                else:
                    self.send_nack(key, record, now)

    def send_nack(self, key, record, now):
        missing = []
        for index in range(record.count):
            if index not in record.parts:
                missing.append(index)
        worker_id, task_id, attempt, fragment_id = key
        nack = p.Message(p.FRAGMENT_NACK, task_id, worker_id, attempt, p.pack_nack(missing),
                         fragment_id=fragment_id)
        record.rounds = record.rounds + 1
        record.next_nack = now + NACK_WAIT
        self.write("nack", record.address, task_id, "missing=" + str(missing))
        self.send(p.encode(nack), record.address)

    def expire(self, worker, new_state, reason):
        task = worker.task
        if task is not None:
            self.write(reason, worker.address, task.task_id, "attempt=" + str(task.attempt))
            self.expired_from[task.task_id] = worker.worker_id
            self.manager.requeue(task)
            worker.task = None
        else:
            self.write(reason, worker.address)
        worker.state = new_state

    def check_deadlines(self, worker, now):
        # Liveness comes first, so a crashed worker is logged as dead, not quarantined.
        if worker.state != DEAD and now >= worker.last_seen + LIVENESS:
            self.expire(worker, DEAD, "worker_dead")
        elif worker.state == BUSY and worker.confirmed and now >= worker.lease_deadline:
            self.expire(worker, QUARANTINED, "lease_expired")

    def check_timers(self, now):
        self.check_records(now)
        for worker in self.workers.values():
            self.check_deadlines(worker, now)
            if worker.state != BUSY or worker.confirmed or now < worker.deadline:
                continue
            worker.rtt.backoff()
            if worker.sends >= DISPATCH_SENDS:
                self.expire(worker, QUARANTINED, "dispatch_failed")
            else:
                self.send(worker.packet, worker.address)
                worker.sends = worker.sends + 1
                worker.deadline = now + worker.rtt.rto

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
        worker.sent_at = now
        worker.deadline = now + worker.rtt.rto
        worker.last_beat = None
        if task.task_id in self.expired_from and self.expired_from[task.task_id] != worker.worker_id:
            self.reassigned.add(task.task_id)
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
    parser.add_argument("--k", type=int, default=p.TOP_K)
    parser.add_argument("--base", type=int, default=1000000)
    parser.add_argument("--range-size", type=int, default=20000)
    parser.add_argument("--grace", type=float, default=GRACE)
    parser.add_argument("--log", default="results/hub.csv")
    args = parser.parse_args()
    if args.k < 1 or args.k > p.MAX_ENTRIES or args.k > args.range_size:
        raise SystemExit("--k must be 1 to 255 and not larger than --range-size")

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
          + " reassigned=" + str(len(hub.reassigned))
          + " longest_heartbeat_gap_ms=" + str(int(hub.longest_gap * 1000)))


if __name__ == "__main__":
    main()
