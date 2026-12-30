# Fabric notebook source


# MARKDOWN ********************

# # nb_02_exploration
# On regarde avant de transformer. Chaque question ci-dessous justifie une règle de nettoyage en silver.

# CELL ********************

%run nb_00_config

# MARKDOWN ********************

# ## 1. Combien de lignes, et quelle clé ?
# Une clé est valide si le nombre de valeurs distinctes est égal au nombre de lignes.

# CELL ********************

CLES = {
    "orders": ["order_id"], "order_items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"], "reviews": ["review_id"],
    "customers": ["customer_id"], "products": ["product_id"], "sellers": ["seller_id"],
    "geolocation": ["geolocation_zip_code_prefix"],
}
bilan = []
for t, k in CLES.items():
    df = lire(BRONZE, t)
    n, d = df.count(), df.select(*k).distinct().count()
    bilan.append((t, "+".join(k), n, d, n == d))
spark.createDataFrame(bilan, ["table", "cle", "lignes", "cles_distinctes", "cle_valide"]).show(truncate=False)

# MARKDOWN ********************

# ## 2. Où manque-t-il des valeurs ?

# CELL ********************

for t in ["orders", "products", "reviews"]:
    df = lire(BRONZE, t)
    print(t)
    df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns if not c.startswith("_")]).show(vertical=True)

# MARKDOWN ********************

# ## 3. Quelle période ? Les 3 années sont-elles comparables ?

# CELL ********************

(lire(BRONZE, "orders")
   .groupBy(F.substring("order_purchase_timestamp", 1, 7).alias("mois"))
   .count().orderBy("mois").show(30))

# MARKDOWN ********************

# ## 4. customer_id ou customer_unique_id ?

# CELL ********************

c = lire(BRONZE, "customers")
c.agg(F.countDistinct("customer_id").alias("customer_id"),
      F.countDistinct("customer_unique_id").alias("personnes")).show()

# MARKDOWN ********************

# ## 5. Le total des articles correspond-il au total payé ?

# CELL ********************

articles = lire(BRONZE, "order_items").groupBy("order_id").agg(
    F.sum(F.col("price").cast("double") + F.col("freight_value").cast("double")).alias("facture"))
paye = lire(BRONZE, "payments").groupBy("order_id").agg(F.sum(F.col("payment_value").cast("double")).alias("paye"))
(articles.join(paye, "order_id")
   .withColumn("ecart", F.abs(F.col("facture") - F.col("paye")))
   .agg(F.count("*").alias("commandes"), F.sum((F.col("ecart") > 1).cast("int")).alias("ecart_sup_1_real")).show())

# MARKDOWN ********************

# ## 6. Quels statuts, et des catégories sans traduction ?

# CELL ********************

lire(BRONZE, "orders").groupBy("order_status").count().orderBy(F.desc("count")).show()
(lire(BRONZE, "products").filter("product_category_name is not null")
   .join(lire(BRONZE, "category_translation"), "product_category_name", "left_anti")
   .groupBy("product_category_name").count().show(truncate=False))
