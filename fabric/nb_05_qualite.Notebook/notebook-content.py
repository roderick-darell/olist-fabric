# Fabric notebook source


# MARKDOWN ********************

# # nb_05_qualite
# Des contrôles qui font échouer le pipeline si les données sont fausses. Un tableau de bord vide vaut mieux qu'un tableau de bord faux.

# CELL ********************

%run nb_00_config

# CELL ********************

resultats = []
def controle(nom, nb_anomalies):
    resultats.append((nom, int(nb_anomalies), nb_anomalies == 0))

g = {t: lire(GOLD, t) for t in ["dim_date", "dim_client", "dim_produit", "dim_vendeur",
                                "fait_commandes", "fait_articles", "fait_paiements"]}

# CELL ********************

# 1. Unicité des clés
for t, k in {"dim_date": ["date_cle"], "dim_client": ["client_cle"], "dim_produit": ["produit_cle"], "dim_vendeur": ["vendeur_cle"],
             "fait_commandes": ["order_id"], "fait_articles": ["order_id", "order_item_id"],
             "fait_paiements": ["order_id", "payment_sequential"]}.items():
    controle(f"cle unique {t}", g[t].count() - g[t].select(*k).distinct().count())
# 2. Pas de fait orphelin : chaque clé étrangère existe dans sa dimension
for fait, dim, k in [("fait_commandes", "dim_client", "client_cle"), ("fait_commandes", "dim_date", "date_cle"),
                     ("fait_articles", "dim_produit", "produit_cle"), ("fait_articles", "dim_vendeur", "vendeur_cle"),
                     ("fait_articles", "dim_client", "client_cle"), ("fait_paiements", "dim_date", "date_cle")]:
    controle(f"orphelins {fait}.{k}", g[fait].join(g[dim], k, "left_anti").count())
# 3. Règles métier
controle("prix negatif", g["fait_articles"].filter("prix < 0").count())
controle("note hors 1-5", g["fait_commandes"].filter("note not between 1 and 5").count())
# 4. Réconciliation : le chiffre d'affaires Olist est le même en bronze et en gold, au centime
b = lire(BRONZE, "order_items").agg(F.sum(F.col("price").cast("decimal(12,2)"))).first()[0]
a = g["fait_articles"].filter("origine = 'olist'").agg(F.sum("prix")).first()[0]
controle("ecart CA bronze-gold (centimes)", abs(int((a - b) * 100)))

# CELL ********************

bilan = (spark.createDataFrame(resultats, ["controle", "anomalies", "ok"]).withColumn("execute_le", F.current_timestamp()))
ecrire(bilan, GOLD, "journal_qualite", mode="append")
bilan.show(50, truncate=False)

echecs = [r for r in resultats if not r[2]]
if echecs:
    raise Exception(f"Controles en echec : {echecs}")
