#!/usr/bin/env python3
"""actor_sys - Actor model with message passing and supervision."""
import threading, queue, time, sys, argparse, traceback

class Message:
    def __init__(self, content, sender=None):
        self.content = content; self.sender = sender; self.ts = time.time()

class Actor:
    def __init__(self, name):
        self.name = name; self._mailbox = queue.Queue()
        self._running = False; self._thread = None; self._children = {}
        self._message_count = 0; self._error_count = 0

    def receive(self, message):
        raise NotImplementedError

    def send(self, target, content):
        target._mailbox.put(Message(content, sender=self))

    def spawn(self, actor_class, name, *args, **kwargs):
        child = actor_class(name, *args, **kwargs)
        self._children[name] = child
        child.start()
        return child

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        for c in self._children.values(): c.stop()

    def _loop(self):
        while self._running:
            try:
                msg = self._mailbox.get(timeout=0.1)
                self._message_count += 1
                self.receive(msg)
            except queue.Empty:
                pass
            except Exception as e:
                self._error_count += 1
                self._on_error(e)

    def _on_error(self, error):
        print(f"[{self.name}] Error: {error}", file=sys.stderr)

    def status(self):
        return {"name": self.name, "running": self._running, "messages": self._message_count,
                "errors": self._error_count, "children": list(self._children.keys()),
                "mailbox_size": self._mailbox.qsize()}

class CounterActor(Actor):
    def __init__(self, name):
        super().__init__(name); self.count = 0
    def receive(self, msg):
        if msg.content == "inc": self.count += 1
        elif msg.content == "dec": self.count -= 1
        elif msg.content == "get":
            if msg.sender: self.send(msg.sender, f"count={self.count}")

class EchoActor(Actor):
    def receive(self, msg):
        if msg.sender: self.send(msg.sender, f"echo:{msg.content}")

class RouterActor(Actor):
    def __init__(self, name, workers=3):
        super().__init__(name); self._idx = 0; self._worker_count = workers
    def receive(self, msg):
        if msg.content == "init":
            for i in range(self._worker_count):
                self.spawn(EchoActor, f"worker-{i}")
        else:
            workers = list(self._children.values())
            if workers:
                self.send(workers[self._idx % len(workers)], msg.content)
                self._idx += 1

class CollectorActor(Actor):
    def __init__(self, name):
        super().__init__(name); self.collected = []
    def receive(self, msg):
        self.collected.append(msg.content)

def demo():
    router = RouterActor("router", workers=3)
    collector = CollectorActor("collector")
    router.start(); collector.start()
    router._mailbox.put(Message("init"))
    time.sleep(0.2)
    for i in range(10):
        router._mailbox.put(Message(f"task-{i}", sender=collector))
    time.sleep(0.5)
    print(f"Router: {router.status()}")
    print(f"Collector got: {collector.collected}")
    counter = CounterActor("counter")
    counter.start()
    for _ in range(100): counter._mailbox.put(Message("inc"))
    for _ in range(30): counter._mailbox.put(Message("dec"))
    time.sleep(0.3)
    print(f"Counter: {counter.count}")
    router.stop(); collector.stop(); counter.stop()

def main():
    p = argparse.ArgumentParser(description="Actor model framework")
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    if args.demo: demo()
    else: p.print_help()

if __name__ == "__main__":
    main()
