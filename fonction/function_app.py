# Fonction Fabric : émet un lot de commandes simulées dans l'Eventstream.
# Bibliothèques à ajouter (Library management) : azure-eventhub, azure-keyvault-secrets
import json
import random
from datetime import timedelta

import fabric.functions as fn
from azure.eventhub import EventData, EventHubProducerClient
from azure.keyvault.secrets import SecretClient

udf = fn.UserDataFunctions()

COFFRE = "https://A-REMPLACER.vault.azure.net/"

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


@udf.generic_connection(argName="coffre", audienceType="KeyVault")
@udf.connection(argName="lakehouse", alias="A_REMPLACER")
@udf.function()
async def emettre_commandes(lakehouse: fn.FabricLakehouseClient, coffre: fn.FabricItem,
                            nbCommandes: int, tauxRefus: float) -> str:
    """Émet nbCommandes commandes réparties sur les 5 dernières minutes."""
    fichiers = lakehouse.connectToFilesAsync()
    contenu = await (await fichiers.get_file_client("catalogue/catalogue.json").download_file()).readall()
    catalogue = json.loads(contenu.decode("utf-8"))

    secret = SecretClient(vault_url=COFFRE, credential=coffre.get_access_token()).get_secret("eventstream-connexion").value
    fin = maintenant()
    evts = generer(nbCommandes, catalogue, fin - timedelta(minutes=5), fin, random, "fonction", tauxRefus)

    with EventHubProducerClient.from_connection_string(secret) as producteur:
        lot = producteur.create_batch()
        for e in evts:
            donnee = EventData(json.dumps(e))
            try:
                lot.add(donnee)
            except ValueError:            # lot plein : on l'envoie et on en ouvre un autre
                producteur.send_batch(lot)
                lot = producteur.create_batch()
                lot.add(donnee)
        producteur.send_batch(lot)
    return f"{len(evts)} evenements envoyes"
