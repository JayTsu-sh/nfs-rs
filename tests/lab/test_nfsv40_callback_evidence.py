"""Callback evidence must not report recall coverage when delegation is absent."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


RECORDER = Path(__file__).with_name("record-nfsv40-evidence.sh")


class CallbackEvidenceTests(unittest.TestCase):
    def record(self, output):
        with tempfile.TemporaryDirectory() as directory:
            env = os.environ.copy()
            env.update(NFS_RS_LAB_V40_EVIDENCE_RUN_ID="nightly-callback-test",
                       NFS_RS_LAB_V40_EVIDENCE_COMMIT="test-commit",
                       NFS_RS_LAB_V40_SVM="usmp_test")
            subprocess.run([str(RECORDER), directory, "callback-fault", "printf", "%s\\n", output],
                           env=env, check=True, capture_output=True, text=True)
            return json.loads((Path(directory) / "callback-fault.json").read_text())

    def test_absent_delegation_is_an_exception(self):
        record = self.record("NFS40_CALLBACK_FAULT_OUTCOME=SKIP_NOT_GRANTED")
        self.assertEqual(record["outcome"], "EXCEPTION")
        self.assertIn("recall unverified", record["reason"])
        self.assertEqual(record["topology"]["svm"], "usmp_test")

    def test_observed_callback_can_pass(self):
        record = self.record("NFS40_CALLBACK_FAULT_OUTCOME=GRANTED_CALLBACK_UNREACHABLE")
        self.assertEqual(record["outcome"], "PASS")


if __name__ == "__main__":
    unittest.main()
