"""Serveur TCP de la mini-banque : virements durables et idempotents."""
import argparse
import json
import os
import socketserver
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

CRASH_POINTS = ("before_commit", "after_journal_before_state", "after_commit_before_reply")
REQUEST_FIELDS = ("source", "destination", "amount")


class CorruptedData(Exception):
    pass


def sync_directory(path):
    # Sous Windows, un répertoire ne peut pas être ouvert pour fsync.
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


class Bank:
    """Le journal fait foi, state.json n'est qu'un instantané des soldes."""

    def __init__(self, data_dir, accounts, crash_point=None, crash_tx=None):
        self.data_dir = Path(data_dir)
        self.journal_path = self.data_dir / "server_journal.jsonl"
        self.state_path = self.data_dir / "state.json"
        self.crash_point = crash_point
        self.crash_tx = crash_tx
        self.lock = threading.Lock()
        self.seq = 0
        self.accounts = {}
        self.decisions = {}  # tx_id -> ligne du journal qui a accepté ou refusé le virement

        self.data_dir.mkdir(parents=True, exist_ok=True)
        entries = self._read_journal()
        state = None
        if self.state_path.exists():
            state = json.loads(self.state_path.read_text(encoding="utf-8"))

        self.journal = open(self.journal_path, "ab")
        sync_directory(self.data_dir)
        if entries:
            self._recover(entries, state)
        elif state:
            raise CorruptedData("state.json existe mais le journal est vide")
        else:
            self._apply(self._append("INIT", accounts=accounts))
            self._save_state()

    def balances(self):
        with self.lock:
            return dict(self.accounts)

    def transfer(self, tx_id, source, destination, amount, attempt=None):
        request = {"tx_id": tx_id, "source": source, "destination": destination,
                   "amount": amount, "attempt": attempt}
        # Le verrou couvre tout, de la recherche de l'identifiant à l'écriture :
        # deux envois simultanés du même tx_id ne peuvent pas être tous deux « nouveaux ».
        with self.lock:
            known = self.decisions.get(tx_id)
            if known:
                return self._answer_known(known, request)

            refusal = self._refusal(source, destination, amount)
            if refusal:
                status, message = refusal
                result = {"status": status, "tx_id": tx_id, "message": message}
                self._apply(self._append("TRANSFER_REJECTED", **request, result=result))
                return {**result, "replayed": False}

            result = {"status": "OK", "tx_id": tx_id, "balances": {
                source: self.accounts[source] - amount,
                destination: self.accounts[destination] + amount,
            }}
            self._crash_if("before_commit", tx_id)
            entry = self._append("TRANSFER_COMMITTED", **request, result=result)
            self._crash_if("after_journal_before_state", tx_id)
            self._apply(entry)
            self._save_state()
            self._crash_if("after_commit_before_reply", tx_id)
            return {**result, "replayed": False}

    def _answer_known(self, known, request):
        if any(known[field] != request[field] for field in REQUEST_FIELDS):
            self._append("CONFLICT_REJECTED", **request, original_seq=known["seq"])
            return {"status": "CONFLICT", "tx_id": request["tx_id"],
                    "message": "identifiant déjà utilisé avec d'autres données"}
        self._append("RETRY_HIT", **request, original_seq=known["seq"])
        return {**known["result"], "replayed": True}

    def _refusal(self, source, destination, amount):
        for account in (source, destination):
            if account not in self.accounts:
                return "UNKNOWN_ACCOUNT", f"compte inconnu : {account}"
        if source == destination:
            return "SAME_ACCOUNT", "source et destination identiques"
        if amount <= 0:
            return "INVALID_AMOUNT", "le montant doit être positif"
        if self.accounts[source] < amount:
            return "INSUFFICIENT_FUNDS", f"solde insuffisant sur {source}"
        return None

    def _append(self, event, **fields):
        entry = {"seq": self.seq + 1, "at": datetime.now(timezone.utc).isoformat(),
                 "event": event, **fields}
        try:
            self.journal.write(json.dumps(entry, ensure_ascii=False).encode() + b"\n")
            self.journal.flush()
            os.fsync(self.journal.fileno())
        except OSError as error:
            # On ne sait plus ce qui est sur le disque : seule une reprise peut trancher.
            print(f"Écriture du journal impossible : {error}", file=sys.stderr, flush=True)
            os._exit(2)
        self.seq += 1
        return entry

    def _apply(self, entry):
        """Utilisée en marche normale et à la reprise."""
        if entry["event"] == "INIT":
            self.accounts = dict(entry["accounts"])
        elif entry["event"] == "TRANSFER_COMMITTED":
            self.accounts.update(entry["result"]["balances"])
            self.decisions[entry["tx_id"]] = entry
        elif entry["event"] == "TRANSFER_REJECTED":
            self.decisions[entry["tx_id"]] = entry

    def _save_state(self):
        temporary = self.state_path.with_suffix(".tmp")
        with open(temporary, "w", encoding="utf-8") as file:
            json.dump({"seq": self.seq, "accounts": self.accounts}, file, ensure_ascii=False)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, self.state_path)
        sync_directory(self.data_dir)

    def _read_journal(self):
        if not self.journal_path.exists():
            return []
        content = self.journal_path.read_bytes()
        complete = content[:content.rfind(b"\n") + 1]
        if len(complete) < len(content):
            # Ligne coupée par une panne : l'écriture n'était pas finie, donc rien n'a été confirmé.
            with open(self.journal_path, "r+b") as file:
                file.truncate(len(complete))
                os.fsync(file.fileno())
        return [json.loads(line) for line in complete.splitlines()]

    def _recover(self, entries, state):
        state_seq = state["seq"] if state else 0
        if state_seq > len(entries):
            raise CorruptedData("state.json est en avance sur le journal")
        missing = []
        for position, entry in enumerate(entries, 1):
            if entry["seq"] != position:
                raise CorruptedData(f"numérotation incorrecte à la ligne {position} du journal")
            self._apply(entry)
            if position == state_seq and self.accounts != state["accounts"]:
                raise CorruptedData("state.json contredit le journal")
            if position > state_seq and entry["event"] == "TRANSFER_COMMITTED":
                missing.append(entry["tx_id"])
        self.seq = len(entries)
        self._append("RECOVERY", state_seq=state_seq, restored=missing)
        self._save_state()
        print(f"Reprise : {len(entries)} lignes relues, "
              f"virements absents de state.json : {', '.join(missing) or 'aucun'}", flush=True)

    def _crash_if(self, point, tx_id):
        if self.crash_point == point and self.crash_tx in (None, tx_id):
            print(f"Arrêt brutal au point {point} ({tx_id})", flush=True)
            os._exit(1)


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            for line in self.rfile:
                response = self.answer(line)
                self.wfile.write(json.dumps(response, ensure_ascii=False).encode() + b"\n")
        except ConnectionError:
            pass  # client parti ; il retrouvera son résultat en relançant

    def answer(self, line):
        bank = self.server.bank
        try:
            request = json.loads(line)
        except ValueError:
            return invalid("JSON illisible")
        if not isinstance(request, dict):
            return invalid("objet JSON attendu")

        command = request.get("cmd")
        if command == "PING":
            return {"status": "OK"}
        if command == "BALANCES":
            return {"status": "OK", "balances": bank.balances()}
        if command == "BALANCE":
            account, balances = request.get("account"), bank.balances()
            if not isinstance(account, str) or account not in balances:
                return {"status": "UNKNOWN_ACCOUNT", "message": f"compte inconnu : {account}"}
            return {"status": "OK", "balances": {account: balances[account]}}
        if command == "TRANSFER":
            names = [request.get(key) for key in ("tx_id", "source", "destination")]
            amount = request.get("amount")
            if not all(isinstance(name, str) and name for name in names):
                return invalid("tx_id, source et destination sont obligatoires")
            if type(amount) is not int:  # isinstance accepterait True
                return invalid("le montant doit être un entier")
            return bank.transfer(*names, amount, request.get("attempt"))
        return invalid("commande inconnue")


def invalid(message):
    return {"status": "INVALID_REQUEST", "message": message}


class Server(socketserver.ThreadingTCPServer):
    # Sous Windows, cette option laisserait deux serveurs prendre le même port.
    allow_reuse_address = os.name == "posix"
    daemon_threads = True
    request_queue_size = 128


def parse_account(text):
    name, _, balance = text.partition("=")
    if not name or not balance.isdecimal():
        raise argparse.ArgumentTypeError(f"format attendu NOM=SOLDE, reçu {text}")
    return name, int(balance)


def main():
    parser = argparse.ArgumentParser(description="Serveur de la mini-banque")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--data", default="data", help="dossier du journal et de l'état")
    parser.add_argument("--accounts", nargs="+", type=parse_account, metavar="NOM=SOLDE",
                        default=[("A", 100), ("B", 50)],
                        help="soldes initiaux, ignorés si un journal existe déjà")
    parser.add_argument("--crash-point", choices=CRASH_POINTS)
    parser.add_argument("--crash-tx", help="limiter l'arrêt à cet identifiant")
    args = parser.parse_args()

    try:
        bank = Bank(args.data, dict(args.accounts), args.crash_point, args.crash_tx)
    except (CorruptedData, ValueError, KeyError) as error:
        sys.exit(f"Démarrage refusé, données incohérentes : {error}")
    with Server((args.host, args.port), Handler) as server:
        server.bank = bank
        balances = " ".join(f"{name}={value}" for name, value in bank.balances().items())
        print(f"Soldes : {balances}", flush=True)
        print(f"Écoute sur {args.host}:{server.server_address[1]}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("Serveur arrêté")


if __name__ == "__main__":
    main()
