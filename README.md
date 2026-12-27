# P3 – Transaction fantôme

Mini-projet de Sécurité Informatique, 3LI, ESSTHS, 2026/2027. Enseignant : Ala Eddine Kharrat.

Binôme : Malek Ben Amor et Salim Benabdelahfidh

Une mini-banque TCP dont les virements restent corrects quand le serveur tombe en panne et que le client relance sa demande. Un contrôleur indépendant le vérifie à partir du journal du serveur et de l'historique du client.

## Installation

Python 3.9 ou plus, sans autre dépendance.

```
git clone https://github.com/Malekbenamor3/p3-transaction-fantome.git
cd p3-transaction-fantome
```

Les commandes ci-dessous utilisent `python`. Sous Linux et macOS, taper `python3`.

## Lancement

```
python server.py                          # A=100, B=50, port 5000, dossier data/
python client.py transfer TX-001 A B 30
python client.py balances
python controller.py                      # contrôle le dossier data/
```

Scénarios et tests :

```
python run_scenarios.py                   # les trois scénarios
python run_scenarios.py 1 --pause         # un seul, avec une pause après chaque annonce
python -m unittest discover -s tests -v
```

Chaque programme accepte `--help`.

## Fichiers

| Fichier | Rôle |
|---|---|
| `server.py` | serveur TCP, journal, reprise, points d'arrêt |
| `client.py` | envoi des demandes, historique de chaque tentative |
| `controller.py` | vérification du journal et de l'historique, sans code partagé avec le serveur |
| `run_scenarios.py` | scénarios avec de vrais arrêts du serveur |
| `tests/test_bank.py` | tests automatisés |
| `logs/` | journaux et rapports produits par `run_scenarios.py` |

## Fonctionnement

Le protocole échange un objet JSON par ligne :

```
{"cmd": "TRANSFER", "tx_id": "TX-001", "source": "A", "destination": "B", "amount": 30, "attempt": 1}
{"status": "OK", "tx_id": "TX-001", "balances": {"A": 70, "B": 80}, "replayed": false}
```

`attempt` est le numéro de tentative du client. Le serveur le recopie dans son journal pour que le contrôleur puisse rattacher chaque ligne à un envoi précis. Il ne sert pas à décider.

Autres commandes : `BALANCE` (un compte), `BALANCES`, `PING`.

### Traitement d'un virement

Sous un seul verrou, le serveur :

1. cherche `tx_id` parmi les virements déjà traités ;
2. s'il existe avec les mêmes données, renvoie le résultat enregistré (`replayed: true`) sans débiter ;
3. s'il existe avec une source, une destination ou un montant différent, répond `CONFLICT` ;
4. sinon, vérifie la demande, écrit le virement dans `server_journal.jsonl` avec `fsync`, met à jour `state.json`, puis répond.

Un refus (solde insuffisant, compte inconnu, etc.) est aussi enregistré : la même demande recevra toujours la même réponse. Pour retenter, il faut un nouvel identifiant. Seules les demandes mal formées ne laissent pas de trace.

Une relance renvoie les soldes tels qu'ils étaient juste après le virement, même si d'autres virements sont passés depuis. `BALANCES` donne les soldes actuels.

### Points d'arrêt

`--crash-point` arrête le serveur avec `os._exit(1)`, sans fermeture propre. `--crash-tx TX-001` limite l'arrêt à un identifiant.

| Point d'arrêt | Journal | `state.json` | Effet de la relance |
|---|---|---|---|
| `before_commit` | sans le virement | ancien | exécute le virement, une fois |
| `after_journal_before_state` | avec le virement | ancien | renvoie le résultat enregistré |
| `after_commit_before_reply` | avec le virement | à jour | renvoie le résultat enregistré |

Dans les trois cas, le client ne reçoit aucune réponse.

### Règle de reprise

**Un virement existe si et seulement si sa ligne est complète dans le journal.**

Au démarrage, le serveur relit tout le journal, reconstruit les soldes et la table des identifiants, puis réécrit `state.json`. Une dernière ligne coupée par la panne est supprimée : le client n'a jamais reçu de confirmation pour elle. Si `state.json` contredit le journal, le serveur refuse de démarrer.

## Reproduire la démonstration

C'est la vérification complémentaire de la fiche, automatisée par `python run_scenarios.py 1`. Pour la faire à la main, supprimer d'abord le dossier `data/` s'il existe, puis ouvrir deux terminaux.

1. Terminal 1, serveur programmé pour s'arrêter après l'enregistrement :

   ```
   python server.py --accounts A=100 B=50 --crash-point after_commit_before_reply
   ```

2. Terminal 2, premier envoi. Attendu : aucune réponse, serveur arrêté, virement déjà dans le journal (A=70, B=80).

   ```
   python client.py transfer TX-001 A B 30
   ```

3. Terminal 1, redémarrage :

   ```
   python server.py
   ```

4. Terminal 2, même demande. Attendu : `OK (résultat déjà enregistré) A=70 B=80`.

   ```
   python client.py transfer TX-001 A B 30
   ```

5. Même identifiant avec 35. Attendu : `CONFLICT`, puis A=70 et B=80.

   ```
   python client.py transfer TX-001 A B 35
   python client.py balances
   ```

6. Contrôle. Attendu : `Résultat : conforme`, un seul débit pour TX-001, total 150.

   ```
   python controller.py data --initial A=100 B=50
   ```

### Autres scénarios

| Scénario | Situation | Résultat attendu |
|---|---|---|
| 2 | A=100, B=50, C=40. TX-101 (A vers B, 30) est enregistré sans réponse. Il est relancé en même temps que TX-102 (B vers C, 20). | A=70, B=60, C=60, total 190 |
| 3 | TX-201 (A vers B, 30) est dans le journal, mais la panne arrive avant `state.json`. Contrôle avant puis après la relance. | A=70, B=80, un seul débit |

`run_scenarios.py` remplace les fichiers de `logs/`. D'une exécution à l'autre, les dates changent, et dans le scénario 2 l'ordre des deux demandes concurrentes aussi. Les soldes finaux ne changent pas.

## Contrôleur

Il vérifie que :

- chaque `tx_id` est débité une seule fois ;
- chaque ligne du journal correspond à une tentative du client, avec les mêmes données, et chaque réponse au résultat enregistré ;
- les soldes recalculés depuis les soldes initiaux sont ceux du serveur ;
- le total des soldes annoncés par le serveur ne change pas ;
- un identifiant réutilisé avec d'autres données a été refusé.

Il explique aussi le sort de chaque demande restée sans réponse. Le code de sortie est 0 si tout est conforme, 1 sinon. Les tests falsifient le journal (double débit, total modifié, virement sans demande) pour vérifier qu'il détecte l'erreur.

## Audit du rapport

Le rapport conclut que le virement a échoué parce que le client n'a pas reçu de réponse. Les fichiers du scénario 3 montrent le contraire.

**Avant la relance.** `client_history.jsonl` indique `NO_RESPONSE_OR_TIMEOUT` pour la tentative 1 de TX-201. La ligne 2 de `server_journal.jsonl` contient `TRANSFER_COMMITTED` pour cette même tentative : le virement est effectif, A=70 et B=80.

**Après la relance.** La tentative 2 correspond à une ligne `RETRY_HIT`, qui ne débite rien. Il n'y a toujours qu'un seul `TRANSFER_COMMITTED`, et les soldes restent A=70 et B=80.

L'absence de réponse ne prouve donc ni l'échec ni la réussite : avec `before_commit`, le client voit exactement la même chose alors que rien n'est enregistré. Seul le journal permet de trancher, et relancer avec le même identifiant est sans risque dans les deux cas.

## Limites

- Un seul serveur à la fois par dossier de données.
- Le journal est relu en entier au démarrage et n'est jamais compacté.
- Pas d'authentification ni de chiffrement.
- Le contrôleur détecte les incohérences entre les fichiers. Il ne détecterait pas une falsification cohérente du journal, de l'historique et de l'état à la fois.
