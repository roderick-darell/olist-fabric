# Fabric notebook source


# MARKDOWN ********************

# # nb_07_rattrapage
# À lancer une seule fois. Comble la période entre la fin d'Olist (début septembre 2026) et aujourd'hui avec des commandes simulées.

# PARAMETERS CELL ********************

commandes_par_jour = 230   # Olist en fait environ 220 par jour sur sa dernière année
debut = "2026-09-04"

# CELL ********************

%run nb_00_config

# MARKDOWN ********************

# ## Le catalogue : 200 produits réels parmi les plus vendus

# CELL ********************

top = (lire(GOLD, "fait_articles").filter("origine = 'olist'").groupBy("produit_cle", "vendeur_cle")
    .agg(F.count("*").alias("ventes"), F.round(F.avg("prix"), 2).cast("double").alias("price"),
         F.round(F.avg("frais_port"), 2).cast("double").alias("freight_value"))
    .orderBy(F.desc("ventes"), "produit_cle").limit(200))
catalogue = [r.asDict() for r in (top.join(lire(GOLD, "dim_produit"), "produit_cle").join(lire(GOLD, "dim_vendeur"), "vendeur_cle")
    .select("product_id", "seller_id", F.col("categorie").alias("category"), "price", "freight_value").collect())]
import json
notebookutils.fs.put(chemin_fichiers(GOLD, "catalogue/catalogue.json"), json.dumps(catalogue), True)

# MARKDOWN ********************

# ## Le générateur : copie de `boutique/simulateur.py`

# CELL ********************

"""Générateur d'événements partagé par le site, la fonction Fabric et le notebook de rattrapage.

Un événement = une ligne de commande, un paiement refusé ou un avis.
Tous les champs sont toujours présents, avec 0 ou "" s'ils sont vides : la table du lakehouse
prend son schéma sur le premier événement reçu, donc jamais de null.
"""
import random
import uuid
from datetime import datetime, timedelta, timezone

CHAMPS = ["event_id", "event_type", "event_time", "order_id", "order_item_id", "customer_unique_id",
          "customer_city", "customer_state", "product_id", "seller_id", "category", "price",
          "freight_value", "payment_type", "review_score", "source"]
VIDES = {"order_item_id": 0, "price": 0.0, "freight_value": 0.0, "review_score": 0}

# Parts proches de celles observées dans Olist
ETATS = [("SP", "Sao Paulo", 42), ("RJ", "Rio De Janeiro", 13), ("MG", "Belo Horizonte", 12), ("RS", "Porto Alegre", 5),
         ("PR", "Curitiba", 5), ("SC", "Florianopolis", 4), ("BA", "Salvador", 3), ("DF", "Brasilia", 2),
         ("ES", "Vitoria", 2), ("GO", "Goiania", 2), ("PE", "Recife", 2), ("CE", "Fortaleza", 1)]
PAIEMENTS = [("credit_card", 74), ("boleto", 19), ("voucher", 5), ("debit_card", 2)]
NOTES = [(5, 58), (4, 19), (3, 8), (2, 3), (1, 12)]
POIDS_HEURES = [2, 1, 1, 1, 1, 1, 2, 3, 5, 7, 8, 9, 8, 8, 9, 9, 9, 8, 8, 8, 8, 8, 7, 5]


def _tirer(rng, table):
    return rng.choices([t[:-1] for t in table], weights=[t[-1] for t in table])[0]


def _evenement(**valeurs):
    e = {c: VIDES.get(c, "") for c in CHAMPS}
    e.update(event_id=str(uuid.uuid4()), **valeurs)
    return e


def creer_commande(produits, instant, rng=random, source="site", taux_refus=0.04, etat=None, paiement=None):
    """Une commande de 1 à n produits. Renvoie la liste de ses événements."""
    uf, ville = etat or _tirer(rng, ETATS)
    commun = dict(event_time=instant.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                  order_id=uuid.uuid4().hex, customer_unique_id=uuid.uuid4().hex,
                  customer_city=ville, customer_state=uf,
                  payment_type=paiement or _tirer(rng, PAIEMENTS)[0], source=source)
    refuse = rng.random() < taux_refus
    evts = []
    for i, p in enumerate(produits, start=1):
        evts.append(_evenement(event_type="paiement_refuse" if refuse else "commande", order_item_id=i,
                               product_id=p["product_id"], seller_id=p["seller_id"], category=p["category"],
                               price=round(float(p["price"]), 2), freight_value=round(float(p["freight_value"]), 2), **commun))
    if not refuse and rng.random() < 0.4:
        evts.append(_evenement(event_type="avis", review_score=_tirer(rng, NOTES)[0], **commun))
    return evts


def generer(n, catalogue, debut, fin, rng=random, source="fonction", taux_refus=0.04):
    """n commandes réparties entre debut et fin, plus nombreuses aux heures de pointe."""
    evts, duree = [], (fin - debut).total_seconds()
    while n > 0:
        instant = debut + timedelta(seconds=rng.random() * duree)
        if rng.random() > POIDS_HEURES[(instant.hour - 3) % 24] / 9:   # heure du Brésil = UTC-3
            if duree > 3600:
                continue
        produits = rng.choices(catalogue, k=rng.choices([1, 2, 3], weights=[90, 8, 2])[0])
        evts += creer_commande(produits, instant, rng, source, taux_refus)
        n -= 1
    return evts


def maintenant():
    return datetime.now(timezone.utc)

# CELL ********************

from datetime import datetime, timedelta, timezone
rng = random.Random(42)
jour, evts = datetime.fromisoformat(debut).replace(tzinfo=timezone.utc), []
while jour < maintenant():
    fin = min(jour + timedelta(days=1), maintenant())
    n = int(rng.gauss(commandes_par_jour, commandes_par_jour * 0.12) * (fin - jour).total_seconds() / 86400)
    evts += generer(n, catalogue, jour, fin, rng, source="rattrapage")
    jour += timedelta(days=1)

schema = StructType([StructField(c, IntegerType() if c in ("order_item_id", "review_score")
                     else DoubleType() if c in ("price", "freight_value") else StringType()) for c in CHAMPS])
ecrire(spark.createDataFrame([tuple(e[c] for c in CHAMPS) for e in evts], schema), BRONZE, "flux_rattrapage")
