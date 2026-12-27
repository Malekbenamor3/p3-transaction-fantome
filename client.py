"""Client de test : envoie les demandes et garde l'historique de chaque tentative."""
import argparse
import json
import socket
import sys
import threading
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


def now():
    return datetime.now(timezone.utc).isoformat()


class Client:
    def __init__(self, port=5000, history="data/client_history.jsonl", host="127.0.0.1", timeout=3):
        self.address = (host, port)
        self.timeout = timeout
        self.history = Path(history)
        self.lock = threading.Lock()
        self.attempts = Counter()
        if self.history.exists():
            for line in self.history.read_text(encoding="utf-8").splitlines():
                entry = json.loads(line)
                if entry["cmd"] == "TRANSFER":
                    self.attempts[entry["tx_id"]] += 1

    def transfer(self, tx_id, source, destination, amount):
        with self.lock:
            self.attempts[tx_id] += 1
            attempt = self.attempts[tx_id]
        return self.send({"cmd": "TRANSFER", "tx_id": tx_id, "source": source,
                          "destination": destination, "amount": amount, "attempt": attempt})

    def balances(self):
        return self.send({"cmd": "BALANCES"})

    def ping(self):
        return self.send({"cmd": "PING"})

    def concurrent(self, transfers):
        """Envoie les virements en même temps, un thread par demande."""
        barrier = threading.Barrier(len(transfers))
        results = [None] * len(transfers)

        def run(index):
            barrier.wait()
            results[index] = self.transfer(*transfers[index])

        threads = [threading.Thread(target=run, args=(i,)) for i in range(len(transfers))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        return results

    def send(self, request):
        entry = {"sent_at": now(), **request}
        entry["outcome"], entry["response"] = self._exchange(request)
        entry["ended_at"] = now()
        with self.lock:
            self.history.parent.mkdir(parents=True, exist_ok=True)
            with open(self.history, "a", encoding="utf-8") as file:
                file.write(json.dumps(entry, ensure_ascii=False) + "\n")
        return entry

    def _exchange(self, request):
        try:
            connection = socket.create_connection(self.address, self.timeout)
        except OSError:
            return "SERVER_UNREACHABLE", None
        with connection:
            try:
                connection.sendall(json.dumps(request).encode() + b"\n")
                with connection.makefile("rb") as stream:
                    line = stream.readline()
            except OSError:
                line = b""
        # Une ligne incomplète vaut une absence de réponse.
        if not line.endswith(b"\n"):
            return "NO_RESPONSE_OR_TIMEOUT", None
        return "RESPONSE", json.loads(line)


def describe(entry):
    if entry["cmd"] == "TRANSFER":
        label = (f"{entry['tx_id']} tentative {entry['attempt']} "
                 f"({entry['source']} vers {entry['destination']}, {entry['amount']})")
    else:
        label = entry["cmd"]
    if entry["outcome"] == "SERVER_UNREACHABLE":
        return f"{label} : serveur injoignable, demande non envoyée"
    if entry["outcome"] == "NO_RESPONSE_OR_TIMEOUT":
        return f"{label} : aucune réponse du serveur"

    response = entry["response"]
    text = f"{label} : {response['status']}"
    if response.get("replayed"):
        text += " (résultat déjà enregistré)"
    if "balances" in response:
        text += " " + " ".join(f"{name}={value}" for name, value in response["balances"].items())
    if "message" in response:
        text += f", {response['message']}"
    return text


def parse_transfer(text):
    try:
        tx_id, source, destination, amount = text.split(":")
        return tx_id, source, destination, int(amount)
    except ValueError:
        raise argparse.ArgumentTypeError(f"format attendu ID:SOURCE:DESTINATION:MONTANT, reçu {text}")


def main():
    parser = argparse.ArgumentParser(description="Client de test de la mini-banque")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--timeout", type=float, default=3)
    parser.add_argument("--history", default="data/client_history.jsonl")
    commands = parser.add_subparsers(dest="command", required=True)
    transfer = commands.add_parser("transfer", help="envoyer ou relancer un virement")
    transfer.add_argument("tx_id")
    transfer.add_argument("source")
    transfer.add_argument("destination")
    transfer.add_argument("amount", type=int)
    concurrent = commands.add_parser("concurrent", help="envoyer plusieurs virements en même temps")
    concurrent.add_argument("transfers", nargs="+", type=parse_transfer,
                            metavar="ID:SOURCE:DESTINATION:MONTANT")
    commands.add_parser("balances", help="afficher les soldes")
    commands.add_parser("ping", help="tester la connexion")
    args = parser.parse_args()

    client = Client(args.port, args.history, args.host, args.timeout)
    if args.command == "transfer":
        entries = [client.transfer(args.tx_id, args.source, args.destination, args.amount)]
    elif args.command == "concurrent":
        entries = client.concurrent(args.transfers)
    elif args.command == "balances":
        entries = [client.balances()]
    else:
        entries = [client.ping()]
    for entry in entries:
        print(describe(entry))
    return 0 if all(e["response"] and e["response"]["status"] == "OK" for e in entries) else 1


if __name__ == "__main__":
    sys.exit(main())
