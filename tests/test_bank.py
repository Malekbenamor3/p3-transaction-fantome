import contextlib
import io
import json
import socket
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import controller
from client import Client
from run_scenarios import ServerProcess

ACCOUNTS = {"A": 100, "B": 50, "C": 40}


class BankTestCase(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.journal_path = self.directory / "server_journal.jsonl"
        self.state_path = self.directory / "state.json"

    def start(self, crash_point=None):
        self.server = ServerProcess(self.directory, ACCOUNTS, crash_point)
        self.addCleanup(self.server.stop)
        self.client = Client(self.server.port, self.directory / "client_history.jsonl")

    def restart(self):
        self.server.stop()
        self.start()

    def transfer(self, *transfer):
        return self.client.transfer(*transfer)["response"]

    def crash_on(self, point):
        self.start(point)
        entry = self.client.transfer("TX-001", "A", "B", 30)
        self.assertEqual(entry["outcome"], "NO_RESPONSE_OR_TIMEOUT")
        self.assertEqual(self.server.wait_crash(), 1)

    def events(self, name):
        return [e for e in controller.read_jsonl(self.journal_path) if e["event"] == name]

    def assert_balances(self, **expected):
        self.assertEqual(self.client.balances()["response"]["balances"], expected)

    def anomalies(self):
        return controller.verify(self.directory, ACCOUNTS)[1]


class TransferTest(BankTestCase):
    def setUp(self):
        super().setUp()
        self.start()

    def test_transfer(self):
        response = self.transfer("TX-001", "A", "B", 30)
        self.assertEqual(response, {"status": "OK", "tx_id": "TX-001",
                                    "balances": {"A": 70, "B": 80}, "replayed": False})
        self.assert_balances(A=70, B=80, C=40)
        self.assertEqual(self.anomalies(), 0)

    def test_refusals_leave_balances_unchanged(self):
        cases = [(("A", "B", 101), "INSUFFICIENT_FUNDS"), (("A", "B", 0), "INVALID_AMOUNT"),
                 (("A", "B", -5), "INVALID_AMOUNT"), (("A", "A", 10), "SAME_ACCOUNT"),
                 (("A", "Z", 10), "UNKNOWN_ACCOUNT"), (("A", "B", "10"), "INVALID_REQUEST"),
                 (("A", "B", True), "INVALID_REQUEST"), (("A", "B", 1.5), "INVALID_REQUEST")]
        for number, (transfer, status) in enumerate(cases):
            with self.subTest(transfer=transfer):
                self.assertEqual(self.transfer(f"TX-{number:03}", *transfer)["status"], status)
        self.assert_balances(**ACCOUNTS)
        self.assertEqual(self.anomalies(), 0)

    def test_refusal_is_kept_after_restart(self):
        self.transfer("TX-001", "A", "B", 120)
        self.transfer("TX-002", "B", "A", 50)
        self.restart()
        # A pourrait payer maintenant, mais TX-001 a déjà une réponse définitive.
        response = self.transfer("TX-001", "A", "B", 120)
        self.assertEqual((response["status"], response["replayed"]), ("INSUFFICIENT_FUNDS", True))
        self.assert_balances(A=150, B=0, C=40)

    def test_reused_id_with_other_data(self):
        self.transfer("TX-001", "A", "B", 30)
        for transfer in (("A", "B", 35), ("A", "C", 30), ("C", "B", 30)):
            with self.subTest(transfer=transfer):
                self.assertEqual(self.transfer("TX-001", *transfer)["status"], "CONFLICT")
        self.assert_balances(A=70, B=80, C=40)
        self.assertEqual(len(self.events("CONFLICT_REJECTED")), 3)
        self.assertEqual(self.anomalies(), 0)

    def test_malformed_lines(self):
        with socket.create_connection(("127.0.0.1", self.server.port), 3) as connection:
            stream = connection.makefile("rwb")
            for line in (b"bonjour", b"[1]", b'{"cmd": "TRANSFER"}', b'{"cmd": "AUTRE"}'):
                stream.write(line + b"\n")
                stream.flush()
                self.assertEqual(json.loads(stream.readline())["status"], "INVALID_REQUEST")
            stream.close()

    def test_single_balance(self):
        response = self.client.send({"cmd": "BALANCE", "account": "B"})["response"]
        self.assertEqual(response["balances"], {"B": 50})


class ConcurrencyTest(BankTestCase):
    def setUp(self):
        super().setUp()
        self.start()

    def test_no_overdraft(self):
        entries = self.client.concurrent([(f"TX-{n:03}", "A", "B", 10) for n in range(20)])
        statuses = [entry["response"]["status"] for entry in entries]
        self.assertEqual(statuses.count("OK"), 10)
        self.assertEqual(statuses.count("INSUFFICIENT_FUNDS"), 10)
        self.assert_balances(A=0, B=150, C=40)
        self.assertEqual(self.anomalies(), 0)

    def test_same_id_sent_together(self):
        entries = self.client.concurrent([("TX-001", "A", "B", 30)] * 10)
        self.assertEqual([e["response"]["replayed"] for e in entries].count(False), 1)
        self.assertEqual(len(self.events("TRANSFER_COMMITTED")), 1)
        self.assert_balances(A=70, B=80, C=40)
        self.assertEqual(self.anomalies(), 0)


class CrashTest(BankTestCase):
    def retry(self, replayed):
        response = self.transfer("TX-001", "A", "B", 30)
        self.assertEqual((response["status"], response["replayed"]), ("OK", replayed))
        self.assertEqual(response["balances"], {"A": 70, "B": 80})
        self.assertEqual(len(self.events("TRANSFER_COMMITTED")), 1)
        self.assert_balances(A=70, B=80, C=40)
        self.assertEqual(self.anomalies(), 0)

    def test_before_commit(self):
        self.crash_on("before_commit")
        self.assertEqual(self.events("TRANSFER_COMMITTED"), [])
        self.start()
        self.assert_balances(**ACCOUNTS)
        self.retry(replayed=False)

    def test_after_journal_before_state(self):
        self.crash_on("after_journal_before_state")
        self.assertEqual(json.loads(self.state_path.read_text())["accounts"], ACCOUNTS)
        self.assertEqual(self.anomalies(), 0)
        self.start()
        self.assert_balances(A=70, B=80, C=40)
        self.retry(replayed=True)

    def test_after_commit_before_reply(self):
        self.crash_on("after_commit_before_reply")
        self.assertEqual(json.loads(self.state_path.read_text())["accounts"]["A"], 70)
        self.start()
        self.retry(replayed=True)

    def test_retry_with_another_transfer(self):
        self.crash_on("after_commit_before_reply")
        self.start()
        entries = self.client.concurrent([("TX-001", "A", "B", 30), ("TX-002", "B", "C", 20)])
        self.assertEqual([e["response"]["replayed"] for e in entries], [True, False])
        self.assert_balances(A=70, B=60, C=60)
        self.assertEqual(self.anomalies(), 0)

    def test_truncated_last_line(self):
        self.start()
        self.transfer("TX-001", "A", "B", 30)
        self.server.stop()
        with open(self.journal_path, "ab") as file:
            file.write(b'{"seq": 3, "event": "TRANSFER_COMM')
        self.start()
        self.assert_balances(A=70, B=80, C=40)
        self.assertEqual(self.anomalies(), 0)


class ControllerTest(BankTestCase):
    def setUp(self):
        super().setUp()
        self.start()
        self.transfer("TX-001", "A", "B", 30)
        self.transfer("TX-001", "A", "B", 30)
        self.transfer("TX-001", "A", "B", 35)
        self.server.stop()
        self.journal = controller.read_jsonl(self.journal_path)
        self.commit = self.journal[1]
        self.assertEqual(self.anomalies(), 0)

    def failed_checks(self):
        text = "".join(json.dumps(entry) + "\n" for entry in self.journal)
        self.journal_path.write_text(text, encoding="utf-8")
        report, _ = controller.verify(self.directory, ACCOUNTS)
        return {line.split("] ")[1] for line in report if line.startswith("[ANOMALIE]")}

    def test_double_debit(self):
        second = {**self.commit, "seq": len(self.journal) + 1,
                  "result": {**self.commit["result"], "balances": {"A": 100 - 60, "B": 50 + 60}}}
        self.journal.append(second)
        self.state_path.write_text(json.dumps(
            {"seq": second["seq"], "accounts": {**ACCOUNTS, **second["result"]["balances"]}}))
        self.assertEqual(self.failed_checks(), {"Unicité des débits"})
        with mock.patch.object(sys, "argv", ["controller.py", str(self.directory)]):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(controller.main(), 1)

    def test_total_not_conserved(self):
        self.commit["result"]["balances"]["B"] = 90
        self.assertIn("Conservation du total", self.failed_checks())

    def test_wrong_final_state(self):
        self.state_path.write_text(json.dumps(
            {"seq": len(self.journal), "accounts": {"A": 75, "B": 75, "C": 40}}))
        self.assertEqual(self.failed_checks(), {"Exactitude des soldes"})

    def test_effect_without_request(self):
        self.commit["tx_id"] = "TX-999"
        self.assertIn("Rattachement du journal aux demandes", self.failed_checks())

    def test_conflict_logged_as_retry(self):
        self.journal[3]["event"] = "RETRY_HIT"
        self.assertEqual(self.failed_checks(), {"Refus des identifiants réutilisés"})


if __name__ == "__main__":
    unittest.main()
