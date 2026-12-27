"""Rejoue les scénarios du projet avec de vrais arrêts du serveur."""
import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

from client import Client, describe

ROOT = Path(__file__).resolve().parent
UTF8 = {**os.environ, "PYTHONUTF8": "1"}


class ServerProcess:
    def __init__(self, data_dir, accounts, crash_point=None):
        command = [sys.executable, str(ROOT / "server.py"), "--port", "0", "--data", str(data_dir),
                   "--accounts", *(f"{name}={value}" for name, value in accounts.items())]
        if crash_point:
            command += ["--crash-point", crash_point]
        self.process = subprocess.Popen(command, stdout=subprocess.PIPE, encoding="utf-8", env=UTF8)
        self.output = []
        for line in self.process.stdout:
            self.output.append(line.strip())
            if line.startswith("Écoute"):
                self.port = int(line.rsplit(":", 1)[1])
                return
        self.stop()
        raise RuntimeError("le serveur n'a pas démarré")

    def wait_crash(self):
        code = self.process.wait(timeout=5)
        self.output += self.process.stdout.read().splitlines()
        self.process.stdout.close()
        return code

    def stop(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()
        self.process.stdout.close()


class Scenario:
    def __init__(self, name, accounts, pause):
        self.directory = ROOT / "logs" / name
        shutil.rmtree(self.directory, ignore_errors=True)
        self.directory.mkdir(parents=True)
        self.accounts = accounts
        self.pause = pause
        self.server = None

    def expect(self, text):
        print(f"\nAttendu : {text}")
        if self.pause:
            input("Entrée pour lancer ")

    def start(self, crash_point=None):
        self.server = ServerProcess(self.directory, self.accounts, crash_point)
        self.client = Client(self.server.port, self.directory / "client_history.jsonl")
        for line in self.server.output:
            print(f"  serveur | {line}")

    def crash(self):
        code = self.server.wait_crash()
        self.server = None
        self.check("code de sortie du serveur", code, 1)

    def transfer(self, *transfer, status):
        crashing = self.server
        entry = self.client.transfer(*transfer)
        print(f"  client  | {describe(entry)}")
        if status is None:
            self.check("issue", entry["outcome"], "NO_RESPONSE_OR_TIMEOUT")
            self.crash()
            print(f"  serveur | {crashing.output[-1]}")
        else:
            self.check("statut", entry["response"]["status"], status)
        return entry

    def balances(self, **expected):
        entry = self.client.balances()
        print(f"  client  | {describe(entry)}")
        self.check("soldes", entry["response"]["balances"], expected)

    def control(self, filename="rapport.txt"):
        command = [sys.executable, str(ROOT / "controller.py"), str(self.directory),
                   "--initial", *(f"{name}={value}" for name, value in self.accounts.items())]
        result = subprocess.run(command, stdout=subprocess.PIPE, encoding="utf-8", env=UTF8)
        (self.directory / filename).write_text(result.stdout, encoding="utf-8")
        print("\nContrôleur :")
        print(result.stdout, end="")
        self.check("code de sortie du contrôleur", result.returncode, 0)

    def stop(self):
        if self.server:
            self.server.stop()
            self.server = None

    @staticmethod
    def check(label, actual, expected):
        if actual != expected:
            raise AssertionError(f"{label} : obtenu {actual}, attendu {expected}")


def scenario_1(pause):
    """Vérification complémentaire de la fiche P3"""
    run = Scenario("scenario1_verification_complementaire", {"A": 100, "B": 50}, pause)
    try:
        run.expect("TX-001 enregistré (A=70 B=80), arrêt du serveur, aucune réponse au client")
        run.start("after_commit_before_reply")
        run.transfer("TX-001", "A", "B", 30, status=None)

        run.expect("après la relance identique, toujours A=70 B=80")
        run.start()
        entry = run.transfer("TX-001", "A", "B", 30, status="OK")
        run.check("réponse rejouée", entry["response"]["replayed"], True)
        run.balances(A=70, B=80)

        run.expect("TX-001 avec un montant de 35 : CONFLICT, soldes inchangés")
        run.transfer("TX-001", "A", "B", 35, status="CONFLICT")
        run.balances(A=70, B=80)
        run.control()
    finally:
        run.stop()


def scenario_2(pause):
    """Cas inédit : relance pendant qu'un autre virement arrive"""
    run = Scenario("scenario2_concurrence_reprise", {"A": 100, "B": 50, "C": 40}, pause)
    try:
        run.expect("TX-101 enregistré (A=70 B=80), arrêt du serveur, aucune réponse au client")
        run.start("after_commit_before_reply")
        run.transfer("TX-101", "A", "B", 30, status=None)

        run.expect("relance de TX-101 et TX-102 (B vers C, 20) ensemble : A=70 B=60 C=60, total 190")
        run.start()
        entries = run.client.concurrent([("TX-101", "A", "B", 30), ("TX-102", "B", "C", 20)])
        for entry in entries:
            print(f"  client  | {describe(entry)}")
        run.check("réponses", [(e["response"]["status"], e["response"]["replayed"]) for e in entries],
                  [("OK", True), ("OK", False)])
        run.balances(A=70, B=60, C=60)
        run.control()
    finally:
        run.stop()


def scenario_3(pause):
    """Audit : pas de réponse ne veut pas dire virement échoué"""
    run = Scenario("scenario3_audit_journal", {"A": 100, "B": 50}, pause)
    try:
        run.expect("TX-201 dans le journal, mais state.json encore à A=100 B=50")
        run.start("after_journal_before_state")
        run.transfer("TX-201", "A", "B", 30, status=None)
        shutil.copy(run.directory / "state.json", run.directory / "state_avant_reprise.json")
        run.control("rapport_avant_relance.txt")

        run.expect("la reprise rétablit A=70 B=80, la relance ne débite pas")
        run.start()
        run.balances(A=70, B=80)
        entry = run.transfer("TX-201", "A", "B", 30, status="OK")
        run.check("réponse rejouée", entry["response"]["replayed"], True)
        run.balances(A=70, B=80)
        run.control("rapport_apres_relance.txt")
    finally:
        run.stop()


SCENARIOS = {1: scenario_1, 2: scenario_2, 3: scenario_3}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("numbers", nargs="*", type=int, metavar="NUMERO",
                        help="1, 2 ou 3 ; tous par défaut")
    parser.add_argument("--pause", action="store_true", help="attendre Entrée après chaque annonce")
    args = parser.parse_args()
    for number in args.numbers:
        if number not in SCENARIOS:
            parser.error(f"scénario inconnu : {number}")

    for number in args.numbers or SCENARIOS:
        print(f"\nScénario {number}. {SCENARIOS[number].__doc__}")
        try:
            SCENARIOS[number](args.pause)
        except AssertionError as error:
            print(f"Scénario {number} en échec : {error}")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
