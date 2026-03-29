#!/usr/bin/env python3
"""actor_sys: Actor model message-passing system."""
import threading, queue, sys, time

class Actor:
    def __init__(self, name, system):
        self.name = name
        self.system = system
        self.mailbox = queue.Queue()
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self):
        while self._running:
            try:
                msg = self.mailbox.get(timeout=0.1)
            except queue.Empty:
                continue
            self.receive(msg)

    def receive(self, msg):
        pass  # Override

    def send(self, target_name, msg):
        self.system.send(target_name, msg)

    def stop(self):
        self._running = False

class ActorSystem:
    def __init__(self):
        self.actors = {}
        self._lock = threading.Lock()

    def spawn(self, actor_cls, name, *args, **kwargs):
        actor = actor_cls(name, self, *args, **kwargs)
        with self._lock:
            self.actors[name] = actor
        return actor

    def send(self, target_name, msg):
        with self._lock:
            actor = self.actors.get(target_name)
        if actor:
            actor.mailbox.put(msg)

    def shutdown(self):
        with self._lock:
            for a in self.actors.values():
                a.stop()

def test():
    results = []
    lock = threading.Lock()

    class Echoer(Actor):
        def receive(self, msg):
            with lock:
                results.append(("echo", msg))

    class Forwarder(Actor):
        def __init__(self, name, system, target):
            self.target = target
            super().__init__(name, system)
        def receive(self, msg):
            self.send(self.target, f"fwd:{msg}")

    sys_ = ActorSystem()
    echoer = sys_.spawn(Echoer, "echo")
    fwd = sys_.spawn(Forwarder, "fwd", target="echo")
    sys_.send("echo", "hello")
    sys_.send("fwd", "world")
    time.sleep(0.3)
    with lock:
        msgs = [r[1] for r in results]
    assert "hello" in msgs
    assert "fwd:world" in msgs
    sys_.shutdown()
    print("All tests passed!")

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "test": test()
    else: print("Usage: actor_sys.py test")
