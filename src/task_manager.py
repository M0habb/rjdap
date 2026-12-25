from collections import deque

import protocol as p

PENDING = "PENDING"
ASSIGNED = "ASSIGNED"
COMPLETED = "COMPLETED"


class Task:
    def __init__(self, task_id, start, end):
        self.task_id = task_id
        self.start = start
        self.end = end
        self.state = PENDING
        self.attempt = 0
        self.worker_id = 0
        self.result = None


class TaskManager:
    def __init__(self, count, base, size):
        self.tasks = {}
        self.queue = deque()
        self.completed = 0
        for task_id in range(1, count + 1):
            start = base + (task_id - 1) * size
            task = Task(task_id, start, start + size - 1)
            self.tasks[task_id] = task
            self.queue.append(task)

    def next_task(self, worker_id):
        if len(self.queue) == 0:
            return None
        task = self.queue.popleft()
        task.state = ASSIGNED
        task.attempt = task.attempt + 1
        task.worker_id = worker_id
        return task

    def requeue(self, task):
        if task.state != ASSIGNED:
            return
        task.state = PENDING
        self.queue.appendleft(task)

    def all_done(self):
        return self.completed == len(self.tasks)

    def classify(self, task_id, worker_id, attempt, payload, k):
        task = self.tasks.get(task_id)
        if task is None:
            return p.ACK_REJECTED
        try:
            status, entries = p.unpack_result(payload, k)
        except p.ProtocolError:
            return p.ACK_REJECTED
        for number, digest in entries:
            if number < task.start or number > task.end:
                return p.ACK_REJECTED

        same_assignment = worker_id == task.worker_id and attempt == task.attempt
        if task.state == COMPLETED:
            if same_assignment and payload == task.result:
                return p.ACK_DUPLICATE
            return p.ACK_REJECTED
        if task.state != ASSIGNED or not same_assignment:
            return p.ACK_REJECTED
        if status == p.STATUS_ERROR:
            self.requeue(task)
            return p.ACK_REJECTED

        task.state = COMPLETED
        task.result = payload
        self.completed = self.completed + 1
        return p.ACK_ACCEPTED
