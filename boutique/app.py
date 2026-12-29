"""Boutique de démonstration : chaque achat part en direct dans l'Eventstream Fabric.

Lancement :  python app.py   puis http://127.0.0.1:5000
Sans EVENTSTREAM_CONNEXION dans .env, les événements vont dans evenements.jsonl (mode essai).
"""
import json
import os
import random
import threading
import time
from collections import deque
from pathlib import Path

from flask import Flask, jsonify, render_template, request

import simulateur as sim

ICI = Path(__file__).parent
if (ICI / ".env").exists():
    for ligne in (ICI / ".env").read_text(encoding="utf-8").splitlines():
        if "=" in ligne and not ligne.startswith("#"):
            nom, valeur = ligne.split("=", 1)
            os.environ.setdefault(nom.strip(), valeur.strip().strip('"'))

CONNEXION = os.environ.get("EVENTSTREAM_CONNEXION", "")
CATALOGUE = json.loads((ICI / "catalogue.json").read_text(encoding="utf-8"))
app = Flask(__name__)
verrou = threading.Lock()
etat = {"actif": False, "par_minute": 20, "promo": False, "panne": False, "commandes": 0, "refus": 0, "erreur": ""}
journal = deque(maxlen=12)
producteur = None


def envoyer(evts):
    global producteur
    with verrou:
        if CONNEXION:
            from azure.eventhub import EventData, EventHubProducerClient
            if producteur is None:
                producteur = EventHubProducerClient.from_connection_string(CONNEXION)
            producteur.send_batch([EventData(json.dumps(e)) for e in evts])
        else:
            with open(ICI / "evenements.jsonl", "a", encoding="utf-8") as f:
                f.writelines(json.dumps(e) + "\n" for e in evts)
        tete = evts[0]
        etat["commandes" if tete["event_type"] == "commande" else "refus"] += 1
        etat["erreur"] = ""
        journal.appendleft({k: tete[k] for k in ("event_time", "event_type", "customer_city", "category", "price")})


def visiteurs():
    """Des clients virtuels passent commande tant que la simulation est active."""
    while True:
        if not etat["actif"]:
            time.sleep(0.5)
            continue
        rythme = etat["par_minute"] * (5 if etat["promo"] else 1)
        time.sleep(random.expovariate(rythme / 60))      # arrivées irrégulières, comme de vrais clients
        try:
            envoyer(sim.creer_commande([random.choice(CATALOGUE)], sim.maintenant(),
                                       taux_refus=0.4 if etat["panne"] else 0.04))
        except Exception as e:                           # le site doit survivre à une coupure réseau
            etat["erreur"] = str(e)[:200]
            time.sleep(5)


@app.get("/")
def accueil():
    return render_template("index.html", produits=CATALOGUE[:12], direct=bool(CONNEXION))


@app.post("/acheter")
def acheter():
    p = next((p for p in CATALOGUE if p["product_id"] == request.json.get("product_id")), None)
    if p is None:
        return jsonify(erreur="produit inconnu"), 404
    evts = sim.creer_commande([p], sim.maintenant(), taux_refus=0.4 if etat["panne"] else 0.04)
    envoyer(evts)
    return jsonify(resultat=evts[0]["event_type"])


@app.post("/reglages")
def reglages():
    r = request.json
    for nom in ("actif", "promo", "panne"):
        if nom in r:
            etat[nom] = bool(r[nom])
    if "par_minute" in r:
        etat["par_minute"] = max(1, min(120, int(r["par_minute"])))
    return jsonify(etat)


@app.get("/etat")
def lire_etat():
    return jsonify(**etat, journal=list(journal))


if __name__ == "__main__":
    threading.Thread(target=visiteurs, daemon=True).start()
    app.run(host="127.0.0.1", port=5000)
