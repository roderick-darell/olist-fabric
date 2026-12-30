# Fabric notebook source


# MARKDOWN ********************

# # nb_06_flux_gold
# Ajoute les commandes simulées aux tables gold. Relançable sans risque : MERGE met à jour ce qui existe, insère le reste.

# PARAMETERS CELL ********************

jours_relus = 3      # fenêtre relue à chaque passage, pour attraper les événements en retard
tout_rejouer = False # True après une reconstruction complète de gold

# CELL ********************

%run nb_00_config

# CELL ********************

from delta.tables import DeltaTable

def fusionner(df, nom, cles):
    # Mise à jour : seulement les colonnes fournies. Insertion : toutes, avec NULL pour les absentes.
    types = lire(GOLD, nom).dtypes
    complet = df.select(*[(F.col(c) if c in df.columns else F.lit(None)).cast(t).alias(c) for c, t in types])
    condition = " AND ".join(f"c.{k} = n.{k}" for k in cles)
    (DeltaTable.forPath(spark, chemin_table(GOLD, nom)).alias("c")
        .merge(complet.alias("n"), condition)
        .whenMatchedUpdate(set={c: f"n.{c}" for c in df.columns})
        .whenNotMatchedInsert(values={c: f"n.{c}" for c, _ in types})
        .execute())

# CELL ********************

# Deux sources au même format : le rattrapage (notebook) et le direct (Eventstream).
TYPES = {"order_item_id": "int", "review_score": "int", "price": "double", "freight_value": "double"}
COLONNES = ["event_id", "event_type", "event_time", "order_id", "order_item_id", "customer_unique_id", "customer_city",
            "customer_state", "product_id", "seller_id", "price", "freight_value", "payment_type", "review_score"]
evts = None
for t in ["flux_rattrapage", "flux_commandes"]:
    if DeltaTable.isDeltaTable(spark, chemin_table(BRONZE, t)):
        d = lire(BRONZE, t).select(*[F.col(c).cast(TYPES.get(c, "string")) for c in COLONNES])
        evts = d if evts is None else evts.unionByName(d)

if evts is None:
    notebookutils.notebook.exit("Aucun flux pour l'instant")

evts = evts.withColumn("event_ts", F.to_timestamp("event_time"))
if not tout_rejouer:
    evts = evts.filter(F.col("event_ts") >= F.expr(f"current_timestamp() - INTERVAL {int(jours_relus)} DAYS"))
# Un même événement peut arriver deux fois. L'heure passe d'UTC à celle du Brésil, comme dans Olist.
evts = (evts.dropDuplicates(["event_id"])
        .withColumn("event_ts", F.from_utc_timestamp("event_ts", "America/Sao_Paulo")).cache())

# CELL ********************

REGIONS = {"Norte": "AC AP AM PA RO RR TO", "Nordeste": "AL BA CE MA PB PE PI RN SE",
           "Centro-Oeste": "DF GO MT MS", "Sudeste": "ES MG RJ SP", "Sul": "PR RS SC"}
regions = spark.createDataFrame([(e, r) for r, es in REGIONS.items() for e in es.split()], ["etat", "region"])

lignes = (evts.filter("event_type = 'commande'")
    .withColumn("date_cle", F.date_format("event_ts", "yyyyMMdd").cast("int"))
    .withColumn("client_cle", cle("customer_unique_id")))
notes = evts.filter("event_type = 'avis'").groupBy("order_id").agg(F.max_by("review_score", "event_ts").cast("int").alias("note"))

nouveaux_clients = (lignes.dropDuplicates(["customer_unique_id"])
    .select("client_cle", "customer_unique_id", F.col("customer_city").alias("ville"), F.col("customer_state").alias("etat"))
    .join(regions, "etat", "left"))

fait_articles = lignes.select("order_id", F.col("order_item_id").cast("int"), "client_cle", "date_cle",
    cle("product_id").alias("produit_cle"), cle("seller_id").alias("vendeur_cle"), F.lit("simulee").alias("statut"),
    F.col("price").cast("decimal(12,2)").alias("prix"), F.col("freight_value").cast("decimal(12,2)").alias("frais_port"),
    F.lit("simule").alias("origine"))

par_commande = (lignes.groupBy("order_id", "client_cle").agg(
        F.min("date_cle").alias("date_cle"), F.min("event_ts").alias("achat_ts"), F.count("*").cast("int").alias("nb_articles"),
        F.sum("price").cast("decimal(12,2)").alias("montant_produits"), F.sum("freight_value").cast("decimal(12,2)").alias("montant_port"),
        F.first("payment_type").alias("type_paiement"))
    .withColumn("montant_paye", (F.col("montant_produits") + F.col("montant_port")).cast("decimal(12,2)")))
fait_commandes = (par_commande.drop("type_paiement").join(notes, "order_id", "left")
    .withColumn("statut", F.lit("simulee")).withColumn("origine", F.lit("simule")))
fait_paiements = par_commande.select("order_id", F.lit(1).alias("payment_sequential"), "client_cle", "date_cle",
    "type_paiement", F.lit(1).alias("nb_mensualites"), F.col("montant_paye").alias("montant"), F.lit("simule").alias("origine"))

# CELL ********************

fusionner(nouveaux_clients, "dim_client", ["client_cle"])
fusionner(fait_articles, "fait_articles", ["order_id", "order_item_id"])
fusionner(fait_commandes, "fait_commandes", ["order_id"])
fusionner(fait_paiements, "fait_paiements", ["order_id", "payment_sequential"])
print(f"{fait_commandes.count():,} commandes fusionnees")
