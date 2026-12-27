"""Contrôleur indépendant : confronte le journal du serveur à l'historique du client.

Il n'importe rien du serveur et refait tous les calculs à partir des fichiers.
"""
import argparse
import json
import sys
from pathlib import Path

DECISIONS = ("TRANSFER_COMMITTED", "TRANSFER_REJECTED")
REQUEST_EVENTS = DECISIONS + ("RETRY_HIT", "CONFLICT_REJECTED")


def read_jsonl(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def same_data(a, b):
    return all(a[field] == b[field] for field in ("source", "destination", "amount"))


def show(balances):
    return " ".join(f"{name}={value}" for name, value in balances.items())


class Case:
    def __init__(self, directory, initial=None):
        directory = Path(directory)
        self.journal = read_jsonl(directory / "server_journal.jsonl")
        self.history = [entry for entry in read_jsonl(directory / "client_history.jsonl")
                        if entry["cmd"] == "TRANSFER"]
        state = directory / "state.json"
        self.state = json.loads(state.read_text(encoding="utf-8")) if state.exists() else None

        if not self.journal or self.journal[0]["event"] != "INIT":
            raise ValueError("le journal ne commence pas par INIT")
        if [entry["seq"] for entry in self.journal] != list(range(1, len(self.journal) + 1)):
            raise ValueError("la numérotation du journal n'est pas continue")
        self.initial = self.journal[0]["accounts"]
        if initial and initial != self.initial:
            raise ValueError(f"soldes initiaux attendus {show(initial)}, journal {show(self.initial)}")

        self.requests = {(entry["tx_id"], entry["attempt"]): entry for entry in self.history}
        self.commits = [entry for entry in self.journal if entry["event"] == "TRANSFER_COMMITTED"]
        self.decisions = {}
        for entry in self.journal:
            if entry["event"] in DECISIONS:
                self.decisions.setdefault(entry["tx_id"], entry)


# Chaque contrôle renvoie (détails, anomalies).

def check_unique_debits(case):
    details, anomalies = [], []
    lines = {}
    for entry in case.commits:
        lines.setdefault(entry["tx_id"], []).append(entry["seq"])
    for tx_id, positions in lines.items():
        if len(positions) == 1:
            details.append(f"{tx_id} : un débit, ligne {positions[0]}")
        else:
            anomalies.append(f"{tx_id} : {len(positions)} débits, lignes {positions}")
    return details, anomalies


def check_requests(case):
    details, anomalies = [], []
    logged = set()
    for entry in case.journal:
        if entry["event"] not in REQUEST_EVENTS:
            continue
        key = entry["tx_id"], entry["attempt"]
        logged.add(key)
        request = case.requests.get(key)
        label = f"ligne {entry['seq']} {entry['event']}"
        if request is None:
            anomalies.append(f"{label} : aucune demande {key[0]} tentative {key[1]} chez le client")
        elif not same_data(entry, request):
            anomalies.append(f"{label} : données différentes de la demande du client")
        else:
            details.append(f"{label} : {key[0]} tentative {key[1]}")

    for request in case.history:
        response = request["response"]
        if not response or response["status"] in ("INVALID_REQUEST", "CONFLICT"):
            continue
        label = f"{request['tx_id']} tentative {request['attempt']}"
        decision = case.decisions.get(request["tx_id"])
        if decision is None or (request["tx_id"], request["attempt"]) not in logged:
            anomalies.append(f"{label} : réponse reçue sans trace dans le journal")
        elif {k: v for k, v in response.items() if k != "replayed"} != decision["result"]:
            anomalies.append(f"{label} : la réponse diffère du résultat enregistré")
    return details, anomalies


def check_balances(case):
    details, anomalies = [], []
    computed = dict(case.initial)
    at_state = dict(computed)
    late = 0
    for entry in case.commits:
        source, destination = entry["source"], entry["destination"]
        if source not in computed or destination not in computed:
            anomalies.append(f"ligne {entry['seq']} : compte inconnu")
            continue
        computed[source] -= entry["amount"]
        computed[destination] += entry["amount"]
        if computed[source] < 0:
            anomalies.append(f"ligne {entry['seq']} : {source} passe à {computed[source]}")
        expected = {source: computed[source], destination: computed[destination]}
        if entry["result"]["balances"] != expected:
            anomalies.append(f"ligne {entry['seq']} : journal {show(entry['result']['balances'])}, "
                             f"recalcul {show(expected)}")
        if case.state and entry["seq"] <= case.state["seq"]:
            at_state = dict(computed)
        else:
            late += 1
    details.append(f"recalcul depuis {show(case.initial)} : {show(computed)}")

    if case.state is None:
        details.append("state.json absent, soldes vérifiés sur le journal seul")
    elif case.state["accounts"] != at_state:
        anomalies.append(f"state.json {show(case.state['accounts'])}, recalcul {show(at_state)}")
    elif late > 1:
        # Les virements passent un par un : une panne ne peut en laisser qu'un hors de state.json.
        anomalies.append(f"state.json a {late} virements de retard")
    elif late:
        details.append(f"state.json {show(case.state['accounts'])} : un virement de retard, "
                       "à rejouer au redémarrage")
    else:
        details.append(f"state.json : {show(case.state['accounts'])}")
    return details, anomalies


def check_total(case):
    total = sum(case.initial.values())
    anomalies = []
    # Soldes annoncés par le serveur, pas notre recalcul, qui conserverait toujours le total.
    announced = dict(case.initial)
    for entry in case.commits:
        announced.update(entry["result"]["balances"])
        if sum(announced.values()) != total:
            anomalies.append(f"ligne {entry['seq']} : total {sum(announced.values())} au lieu de {total}")
    if case.state and sum(case.state["accounts"].values()) != total:
        anomalies.append(f"state.json : total {sum(case.state['accounts'].values())} au lieu de {total}")
    return [f"total initial {total}, total final {sum(announced.values())}"], anomalies


def check_conflicts(case):
    details, anomalies = [], []
    for request in case.history:
        decision = case.decisions.get(request["tx_id"])
        if decision is None or same_data(request, decision) or not request["response"]:
            continue
        label = f"{request['tx_id']} tentative {request['attempt']} (montant {request['amount']})"
        status = request["response"]["status"]
        if status == "CONFLICT":
            details.append(f"{label} : refusée, original ligne {decision['seq']} "
                           f"(montant {decision['amount']})")
        else:
            anomalies.append(f"{label} : réponse {status} au lieu de CONFLICT")
    for entry in case.journal:
        if entry["event"] not in ("RETRY_HIT", "CONFLICT_REJECTED"):
            continue
        original = case.decisions.get(entry["tx_id"])
        if original is None or original["seq"] > entry["seq"]:
            anomalies.append(f"ligne {entry['seq']} : {entry['event']} sans virement original")
        elif same_data(entry, original) != (entry["event"] == "RETRY_HIT"):
            anomalies.append(f"ligne {entry['seq']} : {entry['event']} ne correspond pas aux données")
    return details or ["aucun identifiant réutilisé avec d'autres données"], anomalies


def explain_unanswered(case):
    lines = []
    for request in case.history:
        if request["outcome"] != "NO_RESPONSE_OR_TIMEOUT":
            continue
        tx_id, attempt = request["tx_id"], request["attempt"]
        label = f"{tx_id} tentative {attempt}, sans réponse"
        decision = case.decisions.get(tx_id)
        if decision is None:
            lines.append(f"{label} : absente du journal, aucun effet")
        elif decision["attempt"] != attempt and not any(
                entry["event"] in REQUEST_EVENTS
                and (entry["tx_id"], entry["attempt"]) == (tx_id, attempt)
                for entry in case.journal):
            lines.append(f"{label} : non enregistrée. {tx_id} est traité par la tentative "
                         f"{decision['attempt']}, ligne {decision['seq']}")
        elif decision["event"] == "TRANSFER_REJECTED":
            lines.append(f"{label} : refus enregistré ligne {decision['seq']}")
        else:
            lines.append(f"{label} : virement confirmé ligne {decision['seq']}, "
                         f"soldes {show(decision['result']['balances'])}")
            retries = [entry["seq"] for entry in case.journal
                       if entry["event"] == "RETRY_HIT" and entry["tx_id"] == tx_id]
            if retries:
                lines.append(f"{tx_id} relancé, ligne(s) {', '.join(map(str, retries))} : "
                             "résultat enregistré renvoyé, aucun débit")
            else:
                lines.append(f"{tx_id} pas encore relancé : le virement est déjà effectif")
    return lines or ["toutes les demandes ont reçu une réponse"]


CHECKS = (
    ("Unicité des débits", check_unique_debits),
    ("Rattachement du journal aux demandes", check_requests),
    ("Exactitude des soldes", check_balances),
    ("Conservation du total", check_total),
    ("Refus des identifiants réutilisés", check_conflicts),
)


def verify(directory, initial=None):
    """Renvoie (lignes du rapport, nombre d'anomalies)."""
    case = Case(directory, initial)
    report, count = [], 0
    for title, check in CHECKS:
        details, anomalies = check(case)
        count += len(anomalies)
        report.append(f"[{'ANOMALIE' if anomalies else 'OK'}] {title}")
        report += [f"    {line}" for line in anomalies + details]
    report.append("[AUDIT] Demandes sans réponse")
    report += [f"    {line}" for line in explain_unanswered(case)]
    return report, count


def parse_account(text):
    try:
        name, balance = text.split("=")
        return name, int(balance)
    except ValueError:
        raise argparse.ArgumentTypeError(f"format attendu NOM=SOLDE, reçu {text}")


def main():
    parser = argparse.ArgumentParser(description="Contrôleur indépendant de la mini-banque")
    parser.add_argument("directory", nargs="?", default="data",
                        help="dossier contenant server_journal.jsonl et client_history.jsonl")
    parser.add_argument("--initial", nargs="+", type=parse_account, metavar="NOM=SOLDE",
                        help="soldes initiaux attendus, comparés à ceux du journal")
    args = parser.parse_args()
    try:
        report, count = verify(args.directory, dict(args.initial) if args.initial else None)
    except (OSError, ValueError, KeyError) as error:
        print(f"Contrôle impossible : {error}")
        return 1
    print("\n".join(report))
    print(f"Résultat : {f'{count} anomalie(s)' if count else 'conforme'}")
    return 1 if count else 0


if __name__ == "__main__":
    sys.exit(main())
