import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.worker import signatures
from harness import partner


class SigningTests(unittest.TestCase):
    def test_overlap_accepts_either_trusted_key(self):
        keys = {"v1": "fixture-old", "v2": "fixture-new"}
        body = b'{"delivery_id":"rotation","tenant":"A","partition_key":"p","sequence":1}'
        with tempfile.TemporaryDirectory() as folder:
            trust = Path(folder) / "trust.json"
            settings = {"VERIFY_KEYS_FILE": str(trust), "SIGNING_KEYS_FILE": "",
                        "SIGNING_KEYS": json.dumps(keys)}
            with patch.dict(os.environ, settings), patch.object(partner, "PATH", str(Path(folder) / "receipts.db")):
                dual = signatures(body)
                old, new = dual.split(",")
                with TestClient(partner.app) as client:
                    for version, valid, retired in [("v1", old, new), ("v2", new, old)]:
                        trust.write_text(json.dumps({version: keys[version]}))
                        for payload, header, expected in [
                            (body, valid, 200), (body, dual, 200), (body, retired, 401),
                            (body + b" ", dual, 401), (body, version + "=invalid", 401),
                        ]:
                            response = client.post("/hooks/healthy", content=payload, headers={"X-Signature": header})
                            self.assertEqual(response.status_code, expected, (version, header))
                    self.assertEqual(len(client.get("/receipts").json()), 1)

    def test_flapping_fault_phase(self):
        statuses = [partner.flapping_status(i) for i in range(25)]
        self.assertEqual(statuses[:5], [500] * 5)
        self.assertEqual(statuses.count(500), 10)
        self.assertEqual(partner.flapping_status(25), 200)
