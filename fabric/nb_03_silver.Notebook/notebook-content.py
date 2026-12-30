# Fabric notebook source


# MARKDOWN ********************

# # nb_03_silver
# Types corrects, doublons retirés, dates décalées. Une règle par constat fait dans l'exploration.

# CELL ********************

%run nb_00_config

# CELL ********************

def horodatage(colonne):
    return F.to_timestamp(colonne, "yyyy-MM-dd HH:mm:ss")

def decale(colonne):
    return F.expr(f"{colonne} + INTERVAL {DECALAGE_JOURS} DAYS")

def ville_propre(colonne):
    accents, sans = "áàâãäéèêëíìîïóòôõöúùûüç", "aaaaaeeeeiiiiooooouuuuc"
    return F.initcap(F.trim(F.translate(F.lower(colonne), accents, sans)))

# MARKDOWN ********************

# ## Commandes : dates typées, date d'origine conservée, délais calculés

# CELL ********************

o = lire(BRONZE, "orders").dropDuplicates(["order_id"])
dates = {"order_purchase_timestamp": "achat_ts", "order_approved_at": "approbation_ts",
         "order_delivered_carrier_date": "expedition_ts", "order_delivered_customer_date": "livraison_ts",
         "order_estimated_delivery_date": "livraison_estimee_ts"}
o = o.withColumn("achat_ts_origine", horodatage("order_purchase_timestamp"))
for source, cible in dates.items():
    o = o.withColumn(cible, horodatage(source)).withColumn(cible, decale(cible))

commandes = (o.select("order_id", "customer_id", F.col("order_status").alias("statut"),
                      "achat_ts_origine", *dates.values())
    .withColumn("delai_livraison_jours", F.datediff("livraison_ts", "achat_ts"))
    .withColumn("retard_jours", F.datediff("livraison_ts", "livraison_estimee_ts")))
ecrire(commandes, SILVER, "commandes")

# MARKDOWN ********************

# ## Articles, paiements, avis

# CELL ********************

ecrire(lire(BRONZE, "order_items").select(
    "order_id", F.col("order_item_id").cast("int"), "product_id", "seller_id",
    F.col("price").cast("decimal(12,2)").alias("prix"),
    F.col("freight_value").cast("decimal(12,2)").alias("frais_port"))
    .dropDuplicates(["order_id", "order_item_id"]), SILVER, "articles")

ecrire(lire(BRONZE, "payments").select(
    "order_id", F.col("payment_sequential").cast("int"), F.col("payment_type").alias("type_paiement"),
    F.col("payment_installments").cast("int").alias("nb_mensualites"),
    F.col("payment_value").cast("decimal(12,2)").alias("montant"))
    .dropDuplicates(["order_id", "payment_sequential"]), SILVER, "paiements")

# Plusieurs avis pour une commande : on garde le dernier.
dernier = Window.partitionBy("order_id").orderBy(F.desc("avis_ts"), F.desc("review_id"))
ecrire(lire(BRONZE, "reviews").select(
    "review_id", "order_id", F.col("review_score").cast("int").alias("note"),
    F.col("review_comment_message").alias("commentaire"),
    horodatage("review_answer_timestamp").alias("avis_ts"))
    .withColumn("rang", F.row_number().over(dernier)).filter("rang = 1").drop("rang")
    .withColumn("avis_ts", decale("avis_ts")), SILVER, "avis")

# MARKDOWN ********************

# ## Clients, produits, vendeurs, codes postaux

# CELL ********************

ecrire(lire(BRONZE, "customers").select(
    "customer_id", "customer_unique_id", F.col("customer_zip_code_prefix").alias("code_postal"),
    ville_propre("customer_city").alias("ville"), F.col("customer_state").alias("etat"))
    .dropDuplicates(["customer_id"]), SILVER, "clients")

p, t = lire(BRONZE, "products"), lire(BRONZE, "category_translation")
ecrire(p.join(t.select("product_category_name", "product_category_name_english"), "product_category_name", "left")
    .select("product_id",
        # traduction anglaise, sinon nom portugais, sinon "inconnu"
        F.coalesce("product_category_name_english", "product_category_name", F.lit("inconnu")).alias("categorie"),
        F.col("product_weight_g").cast("int").alias("poids_g"),
        F.col("product_photos_qty").cast("int").alias("nb_photos"))
    .dropDuplicates(["product_id"]), SILVER, "produits")

ecrire(lire(BRONZE, "sellers").select(
    "seller_id", F.col("seller_zip_code_prefix").alias("code_postal"),
    ville_propre("seller_city").alias("ville"), F.col("seller_state").alias("etat"))
    .dropDuplicates(["seller_id"]), SILVER, "vendeurs")

# 1 million de points GPS -> 1 point par code postal, en écartant les points hors du Brésil.
ecrire(lire(BRONZE, "geolocation").select(
    F.col("geolocation_zip_code_prefix").alias("code_postal"),
    F.col("geolocation_lat").cast("double").alias("lat"), F.col("geolocation_lng").cast("double").alias("lng"))
    .filter("lat between -34 and 6 and lng between -74 and -34")
    .groupBy("code_postal").agg(F.avg("lat").alias("lat"), F.avg("lng").alias("lng")), SILVER, "codes_postaux")
