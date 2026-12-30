# Fabric notebook source


# MARKDOWN ********************

# # nb_04_gold
# Le schéma en étoile : 4 dimensions (qui, quoi, par qui, quand) et 3 tables de faits (les événements mesurés).

# CELL ********************

%run nb_00_config

# CELL ********************

REGIONS = {"Norte": "AC AP AM PA RO RR TO", "Nordeste": "AL BA CE MA PB PE PI RN SE",
           "Centro-Oeste": "DF GO MT MS", "Sudeste": "ES MG RJ SP", "Sul": "PR RS SC"}
regions = spark.createDataFrame([(e, r) for r, es in REGIONS.items() for e in es.split()], ["etat", "region"])
cp = lire(SILVER, "codes_postaux")

def date_cle(colonne):
    return F.date_format(colonne, "yyyyMMdd").cast("int")

# MARKDOWN ********************

# ## dim_date : une ligne par jour, de 2024 à fin 2027

# CELL ********************

MOIS = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]
JOURS = ["lun.", "mar.", "mer.", "jeu.", "ven.", "sam.", "dim."]
def libelle(liste, indice):
    return F.element_at(F.array(*[F.lit(x) for x in liste]), indice)

dim_date = (spark.sql("select explode(sequence(date'2024-01-01', date'2027-12-31', interval 1 day)) as date")
    .withColumn("date_cle", date_cle("date"))
    .withColumn("annee", F.year("date")).withColumn("trimestre", F.concat(F.lit("T"), F.quarter("date")))
    .withColumn("mois_num", F.month("date")).withColumn("mois", libelle(MOIS, F.month("date")))
    .withColumn("annee_mois", F.date_format("date", "yyyy-MM"))
    .withColumn("jour_semaine_num", F.weekday("date") + 1)
    .withColumn("jour_semaine", libelle(JOURS, F.weekday("date") + 1))
    .withColumn("est_weekend", F.weekday("date") >= 5))
ecrire(dim_date, GOLD, "dim_date")

# MARKDOWN ********************

# ## dim_client : une ligne par personne (customer_unique_id), avec sa dernière adresse

# CELL ********************

commandes, clients = lire(SILVER, "commandes"), lire(SILVER, "clients")
derniere = Window.partitionBy("customer_unique_id").orderBy(F.desc("achat_ts"), F.desc("order_id"))
dim_client = (commandes.join(clients, "customer_id")
    .withColumn("rang", F.row_number().over(derniere)).filter("rang = 1")
    .join(regions, "etat", "left").join(cp, "code_postal", "left")
    .select(cle("customer_unique_id").alias("client_cle"), "customer_unique_id", "ville", "etat", "region", "lat", "lng"))
ecrire(dim_client, GOLD, "dim_client")

# CELL ********************

ecrire(lire(SILVER, "produits").select(cle("product_id").alias("produit_cle"), "*"), GOLD, "dim_produit")
ecrire(lire(SILVER, "vendeurs").join(regions, "etat", "left").join(cp, "code_postal", "left")
    .select(cle("seller_id").alias("vendeur_cle"), "seller_id", "ville", "etat", "region", "lat", "lng"), GOLD, "dim_vendeur")

# MARKDOWN ********************

# ## fait_commandes : 1 ligne = 1 commande

# CELL ********************

articles, paiements, avis = (lire(SILVER, t) for t in ("articles", "paiements", "avis"))
entete = (commandes.join(clients.select("customer_id", "customer_unique_id"), "customer_id")
    .select("order_id", cle("customer_unique_id").alias("client_cle"), date_cle("achat_ts").alias("date_cle"),
            "achat_ts", "achat_ts_origine", "livraison_ts", "statut", "delai_livraison_jours", "retard_jours"))

totaux = articles.groupBy("order_id").agg(F.count("*").cast("int").alias("nb_articles"),
    F.sum("prix").cast("decimal(12,2)").alias("montant_produits"), F.sum("frais_port").cast("decimal(12,2)").alias("montant_port"))
payes = paiements.groupBy("order_id").agg(F.sum("montant").cast("decimal(12,2)").alias("montant_paye"))

fait_commandes = (entete.join(totaux, "order_id", "left").join(payes, "order_id", "left")
    .join(avis.select("order_id", "note"), "order_id", "left")
    .withColumn("est_en_retard", F.when(F.col("livraison_ts").isNotNull(), F.col("retard_jours") > 0))
    .withColumn("origine", F.lit("olist")))
ecrire(fait_commandes, GOLD, "fait_commandes")

# MARKDOWN ********************

# ## fait_articles : 1 ligne = 1 article vendu ; fait_paiements : 1 ligne = 1 paiement

# CELL ********************

cles = entete.select("order_id", "client_cle", "date_cle", "statut")
ecrire(articles.join(cles, "order_id").select(
    "order_id", "order_item_id", "client_cle", "date_cle", cle("product_id").alias("produit_cle"),
    cle("seller_id").alias("vendeur_cle"), "statut", "prix", "frais_port", F.lit("olist").alias("origine")), GOLD, "fait_articles")
ecrire(paiements.join(cles, "order_id").select(
    "order_id", "payment_sequential", "client_cle", "date_cle", "type_paiement", "nb_mensualites", "montant",
    F.lit("olist").alias("origine")), GOLD, "fait_paiements")
