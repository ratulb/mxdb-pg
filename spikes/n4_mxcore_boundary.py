from collections import deque
from dataclasses import dataclass, field


@dataclass
class Command:
    id: int
    kind: str
    payload: str


@dataclass
class Outbox:
    entries: deque = field(default_factory=deque)
    durable: list = field(default_factory=list)

    def enqueue(self, cmd: Command):
        self.entries.append(cmd)
        self.durable.append(cmd.id)

    def drain_one(self):
        if not self.entries:
            return None
        return self.entries.popleft()


@dataclass
class Scheduler:
    applied: list = field(default_factory=list)

    def apply(self, cmd: Command):
        self.applied.append((cmd.id, cmd.kind, cmd.payload))


@dataclass
class Completion:
    acked: list = field(default_factory=list)

    def ack(self, cmd_id: int):
        self.acked.append(cmd_id)


def network_handler(outbox: Outbox) -> str:
    outbox.enqueue(Command(1, "insert", "user:1"))
    return "202"


def mxcore_pump(outbox: Outbox, scheduler: Scheduler, completion: Completion):
    cmd = outbox.drain_one()
    if cmd is None:
        return
    scheduler.apply(cmd)
    completion.ack(cmd.id)


def main():
    outbox = Outbox()
    scheduler = Scheduler()
    completion = Completion()

    status = network_handler(outbox)
    assert status == "202"
    assert outbox.durable == [1]
    assert scheduler.applied == []

    mxcore_pump(outbox, scheduler, completion)
    assert scheduler.applied == [(1, "insert", "user:1")]
    assert completion.acked == [1]
    assert outbox.entries == deque()

    print("N4 OK")


if __name__ == "__main__":
    main()
