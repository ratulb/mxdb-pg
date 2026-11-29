#!/usr/bin/env python3
"""Reference model + deterministic simulation of the mxcore remote-actor delivery protocol.

Protocol (HTTP POST /v1/actors/{to}/messages, body = <message>; modelled here as dicts):
  sender : durable outbox + per-(from,to) seq. Sends in seq order within a window, retries with
           backoff until it gets a definitive answer.   202/200 -> done.  404/413 -> dead-letter.
           429 -> back off (receiver full).  401/403 -> pause the LINK (never dead-letter).  timeout -> retry.
  receiver: authenticates the node (transport identity), checks `from` belongs to that node, dedups by
           seq, buffers out-of-order within a window, drains in order into the actor mailbox (bounded),
           records TOMBSTONES for permanently rejected seqs so the stream never gets a gap.
           202 is returned only after the durable write.
The Mojo implementation must pass the same properties (SimNet behind the HttpOut interface)."""
import heapq, random, itertools, collections

WINDOW, TIMEOUT, MAXSIZE, PAUSE = 8, 20, 100, 40
TOMB = object()


def node_of(actor): return actor.split("@")[1]


class Net:
    def __init__(s, seed, drop_req=0.0, drop_resp=0.0, dup=0.0, dmin=1, dmax=6):
        s.rng, s.t, s.q, s.n = random.Random(seed), 0, [], itertools.count()
        s.p = dict(drop_req=drop_req, drop_resp=drop_resp, dup=dup)
        s.dmin, s.dmax, s.parts, s.down, s.nodes = dmin, dmax, set(), set(), {}

    def at(s, delay, fn): heapq.heappush(s.q, (s.t + delay, next(s.n), fn))

    def run_until(s, t_end):
        while s.q and s.q[0][0] <= t_end:
            s.t, _, fn = heapq.heappop(s.q); fn()
        s.t = max(s.t, t_end)

    def blocked(s, a, b): return frozenset((a, b)) in s.parts or b in s.down or a in s.down

    def request(s, src, dst, req, cb, timeout=TIMEOUT):
        st = {"done": False}

        def finish(resp):
            if not st["done"]: st["done"] = True; cb(resp)
        s.at(timeout, lambda: finish(None))                      # client-side timeout
        if s.blocked(src, dst): return
        for _ in range(2 if s.rng.random() < s.p["dup"] else 1):
            if s.rng.random() < s.p["drop_req"]: continue

            def deliver(req=dict(req)):
                if s.blocked(src, dst): return
                resp = s.nodes[dst].handle(src, req)             # server effect happens here
                if s.rng.random() < s.p["drop_resp"] or s.blocked(src, dst): return
                s.at(s.rng.randint(s.dmin, s.dmax), lambda: finish(resp))
            s.at(s.rng.randint(s.dmin, s.dmax), deliver)


class Node:
    def __init__(s, name, net, actors, cap=4, bugs=()):
        s.name, s.net, s.actors, s.cap, s.bugs = name, net, set(actors), cap, set(bugs)
        net.nodes[name] = s
        # ---- durable state (survives crashes)
        s.outbox, s.next_seq = collections.OrderedDict(), collections.Counter()
        s.exp, s.buf, s.tombs = collections.defaultdict(lambda: 1), {}, set()
        s.mailbox, s.consumed, s.dead = {a: [] for a in actors}, [], []
        s.hw = 0
        s.cred_ok = True
        # ---- volatile
        s.epoch, s.inflight, s.retry_at, s.pause = 0, set(), {}, {}
        s.timer_epoch = -1

    # ---- lifecycle
    def crash(s):
        s.epoch += 1; s.inflight, s.retry_at, s.pause = set(), {}, {}; s.net.down.add(s.name)

    def recover(s):
        s.net.down.discard(s.name); s.start_timers(); s.pump()

    def start_timers(s):
        s.timer_epoch = s.epoch
        s.net.at(5, lambda e=s.epoch: s.tick(e))

    def tick(s, e):
        if e != s.epoch or s.name in s.net.down: return
        s.pump(); s.consume(); s.net.at(5, lambda: s.tick(e))

    # ---- sender side
    def send(s, frm, to, mid, size=1):
        k = (frm, to); s.next_seq[k] += 1
        s.outbox[(frm, to, s.next_seq[k])] = dict(frm=frm, to=to, seq=s.next_seq[k], id=mid, size=size, attempt=0)
        s.pump()

    def pump(s):
        if s.name in s.net.down: return
        now = s.net.t
        for key, m in list(s.outbox.items()):
            dst = node_of(m["to"])
            if s.pause.get(dst, 0) > now or key in s.inflight or s.retry_at.get(key, 0) > now: continue
            low = min(sq for (f, t, sq) in s.outbox if (f, t) == (m["frm"], m["to"]))
            if "no_window" not in s.bugs and m["seq"] >= low + WINDOW: continue
            s.inflight.add(key); ep = s.epoch

            def cb(resp, key=key, m=m, dst=dst, ep=ep):
                if s.epoch != ep: return
                s.inflight.discard(key)
                if key not in s.outbox: return
                now = s.net.t
                if resp is None:
                    m["attempt"] += 1; s.retry_at[key] = now + min(2 ** m["attempt"], 30)
                elif resp["status"] in (200, 202): del s.outbox[key]
                elif resp["status"] in (404, 413): s.dead.append(s.outbox.pop(key))
                elif resp["status"] == 429: s.retry_at[key] = now + 6
                else: s.pause[dst] = now + PAUSE                   # 401/403: pause the link, keep the message
            s.net.request(s.name, dst, dict(m, cred_ok=s.cred_ok), cb)

    # ---- receiver side
    def handle(s, src, req):
        if not req.get("cred_ok", True): return {"status": 401}
        frm, to, seq = req["frm"], req["to"], req["seq"]
        if "trust_from" not in s.bugs and node_of(frm) != src: return {"status": 403}
        k, full = (frm, to), (frm, to, seq)
        if full in s.tombs: return {"status": 404}
        if "no_dedup" not in s.bugs and seq < s.exp[k]: return {"status": 200}
        if "no_window" not in s.bugs and seq >= s.exp[k] + WINDOW: return {"status": 429}
        if full in s.buf: return {"status": 202}
        if to not in s.actors or req["size"] > MAXSIZE:
            if "no_tomb" not in s.bugs: s.buf[full] = TOMB; s.tombs.add(full); s.drain(k)
            return {"status": 404 if to not in s.actors else 413}
        if seq == s.exp[k] and len(s.mailbox[to]) >= s.cap: return {"status": 429}
        s.buf[full] = req
        s.hw = max(s.hw, sum(1 for (f, t, _) in s.buf if (f, t) == k))
        s.drain(k)
        return {"status": 202}

    def drain(s, k):
        frm, to = k
        while True:
            e = s.exp[k]; item = s.buf.get((frm, to, e))
            if item is None: return
            if item is TOMB: del s.buf[(frm, to, e)]; s.exp[k] = e + 1; continue
            if len(s.mailbox[to]) >= s.cap: return
            s.mailbox[to].append(item); del s.buf[(frm, to, e)]; s.exp[k] = e + 1
            assert len(s.mailbox[to]) <= s.cap, "mailbox overflow"

    def consume(s):
        for a in s.actors:
            if s.mailbox[a] and s.net.rng.random() < 0.6:
                m = s.mailbox[a].pop(0); s.consumed.append((m["frm"], m["to"], m["seq"], m["id"]))
                for (f, t) in {(f, t) for (f, t, _) in list(s.buf)} | {(f, t) for (f, t) in list(s.exp) if t == a}:
                    if t == a: s.drain((f, t))


def run_scenario(seed, n_msgs=60, bugs=(), faults=True, burst=False):
    rng = random.Random(seed * 7919)
    net = Net(seed, *([0.15, 0.15, 0.1] if faults else [0, 0, 0]))
    spec = {"A": ["a1@A", "a2@A"], "B": ["b1@B", "b2@B"], "C": ["c1@C"]}
    nodes = {n: Node(n, net, acts, bugs=bugs) for n, acts in spec.items()}
    for n in nodes.values(): n.start_timers()
    all_actors = [a for acts in spec.values() for a in acts]
    sent = []                                               # (frm,to,seq,id) as created
    horizon = 400
    for i in range(n_msgs):
        frm = rng.choice(all_actors)
        to = rng.choice(all_actors + ["ghost@B"] * 2) if rng.random() < 0.9 else rng.choice(all_actors)
        if node_of(frm) == node_of(to): continue
        size = 500 if rng.random() < 0.05 else 1
        def do(frm=frm, to=to, i=i, size=size):
            n = nodes[node_of(frm)]
            if n.name in net.down: net.at(10, do); return    # app retries submit after restart
            n.send(frm, to, f"m{i}", size); sent.append((frm, to, n.next_seq[(frm, to)], f"m{i}"))
        net.at(rng.randint(0, horizon), do)
    if burst:                                               # 40 messages on ONE pair while A|B is partitioned
        net.at(5, lambda: net.parts.add(frozenset(("A", "B")))); net.at(120, lambda: net.parts.discard(frozenset(("A", "B"))))
        for i in range(40):
            def do(i=i):
                n = nodes["A"]; n.send("a1@A", "b1@B", f"burst{i}"); sent.append(("a1@A", "b1@B", n.next_seq[("a1@A", "b1@B")], f"burst{i}"))
            net.at(10 + i // 2, do)
    if faults:
        for _ in range(4):                                  # partitions
            a, b = rng.sample(list(nodes), 2); t0 = rng.randint(0, horizon); d = rng.randint(30, 120)
            net.at(t0, lambda a=a, b=b: net.parts.add(frozenset((a, b)))); net.at(t0 + d, lambda a=a, b=b: net.parts.discard(frozenset((a, b))))
        for _ in range(4):                                  # crashes
            n = rng.choice(list(nodes)); t0 = rng.randint(0, horizon); d = rng.randint(10, 80)
            net.at(t0, nodes[n].crash); net.at(t0 + d, nodes[n].recover)
        for _ in range(2):                                  # bad credentials window
            n = rng.choice(list(nodes)); t0 = rng.randint(0, horizon); d = rng.randint(20, 100)
            net.at(t0, lambda n=n: setattr(nodes[n], "cred_ok", False)); net.at(t0 + d, lambda n=n: setattr(nodes[n], "cred_ok", True))
        for _ in range(10):                                 # spoofer: authenticated node C claims A's actor
            def spoof(i=_):
                guess = nodes["B"].exp[("a1@A", "b1@B")]
                net.request("C", "B", dict(frm="a1@A", to="b1@B", seq=guess, id=f"spoof{i}", size=1, cred_ok=True), lambda r: None)
            net.at(rng.randint(0, horizon), spoof)
    net.run_until(horizon + 150)
    # heal and drain
    net.parts.clear(); net.p.update(drop_req=0, drop_resp=0, dup=0)
    for n in nodes.values():
        n.cred_ok = True
        if n.name in net.down: n.recover()
    return net, nodes, sent


def settle(net, nodes, limit=4000):
    t_end = net.t + limit
    while net.t < t_end:
        net.run_until(net.t + 50)
        if all(not n.outbox and not n.buf and not any(n.mailbox.values()) for n in nodes.values()): return True
    return False


def check(net, nodes, sent):
    errs = []
    if not settle(net, nodes): errs.append("liveness: did not quiesce")
    consumed = [c for n in nodes.values() for c in n.consumed]
    dead = [(m["frm"], m["to"], m["seq"], m["id"]) for n in nodes.values() for m in n.dead]
    if len(consumed) != len(set(consumed)): errs.append("duplicate delivery")
    if any(c[3].startswith("spoof") for c in consumed): errs.append("spoofed message delivered")
    for n in nodes.values():
        per = collections.defaultdict(list)
        for f, t, q, _ in n.consumed: per[(f, t)].append(q)
        for k, qs in per.items():
            if qs != sorted(qs): errs.append(f"order violated on {k}")
    if set(consumed) & set(dead): errs.append("message both delivered and dead-lettered")
    lost = set(sent) - set(consumed) - set(dead)
    if lost: errs.append(f"lost {len(lost)} message(s)")
    if any(n.hw > WINDOW for n in nodes.values()): errs.append("receiver buffer exceeded the window")
    return errs


if __name__ == "__main__":
    import sys
    bad = 0
    for seed in range(int(sys.argv[1]) if len(sys.argv) > 1 else 200):
        net, nodes, sent = run_scenario(seed, burst=seed % 2 == 0)
        e = check(net, nodes, sent)
        if e: bad += 1; print("seed", seed, e)
    print("OK" if not bad else f"{bad} failing seeds")
