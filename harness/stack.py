"""Disposable native stack with independent signer and receiver key files."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

import httpx


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def until(read, predicate, timeout=65):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
            if predicate(last):
                return last
        except httpx.TransportError as exc:
            last = str(exc)
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {read}. Last observation: {str(last)[:500]}")


class Stack:
    def __init__(self, root, client, cleanup, subscriptions, limit):
        self.root = Path(root)
        self.client = client
        self.cleanup = cleanup
        api_port, partner_port = port(), port()
        while partner_port == api_port:
            partner_port = port()
        self.api = f"http://127.0.0.1:{api_port}"
        self.receiver = f"http://127.0.0.1:{partner_port}"
        self.db = self.root / "events.db"
        self.receipt_db = self.root / "partner.db"
        self.key_file = self.root / "signing.json"
        self.keys = {"v1": "old-fixture-secret", "v2": "new-fixture-secret"}
        self.rotate(self.keys)
        verification = self.root / "verification.json"
        verification.write_text(json.dumps(self.keys))
        config = {
            tenant: {"weight": weight, "endpoints": [
                [mode, self.receiver + "/hooks/" + mode, rate] for mode, rate in endpoints
            ]} for tenant, (weight, endpoints) in subscriptions.items()
        }
        self.env = dict(os.environ, LEDGER_DB=str(self.db), RECEIPT_DB=str(self.receipt_db),
                        SIGNING_KEYS_FILE=str(self.key_file), VERIFY_KEYS_FILE=str(verification),
                        SUBSCRIPTIONS=json.dumps(config), MAX_ATTEMPTS=str(limit))
        self.launch("uvicorn", "app.api:app", "--port", str(api_port))
        self.launch("uvicorn", "harness.partner:app", "--port", str(partner_port))
        until(lambda: client.get(self.api + "/health").status_code, lambda code: code == 200)
        until(lambda: self.receipts("startup"), lambda rows: rows == [])

    def rotate(self, keys):
        replacement = self.root / "next.json"
        replacement.write_text(json.dumps(keys))
        deadline = time.monotonic() + 2
        while True:
            try:
                replacement.replace(self.key_file)
                return
            except PermissionError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(.01)

    def launch(self, *args):
        proc = subprocess.Popen([sys.executable, "-m", *args], env=self.env, stdout=subprocess.DEVNULL)
        def stop():
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=30)
        self.cleanup.callback(stop)
        return proc

    def workers(self):
        return [self.launch("app.worker") for _ in range(2)]

    def send(self, tenant, event, part="order", payload=None):
        response = self.client.post(self.api + "/events", json={
            "tenant": tenant, "event_id": str(event), "partition_key": part,
            "payload": {"event": event} if payload is None else payload})
        response.raise_for_status()
        return response.json()["deliveries"]

    def receipts(self, tenant):
        response = self.client.get(self.receiver + "/receipts", params={"tenant": tenant})
        response.raise_for_status()
        return response.json()

    def explain(self, delivery):
        response = self.client.get(f"{self.api}/deliveries/{delivery}/explain")
        response.raise_for_status()
        return response.json()


@contextmanager
def stack(subscriptions, limit=8):
    with tempfile.TemporaryDirectory() as root, httpx.Client(trust_env=False, timeout=30) as client, ExitStack() as cleanup:
        yield Stack(root, client, cleanup, subscriptions, limit)
