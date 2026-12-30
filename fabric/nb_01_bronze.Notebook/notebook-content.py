# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_01_bronze
# Des 9 CSV aux 9 tables Delta, sans rien corriger. Tout reste en texte : bronze est la copie fidèle de la source.

# CELL ********************

%run nb_00_config

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

FICHIERS = {
    "orders":        "olist_orders_dataset.csv",
    "order_items":   "olist_order_items_dataset.csv",
    "payments":      "olist_order_payments_dataset.csv",
    "reviews":       "olist_order_reviews_dataset.csv",
    "customers":     "olist_customers_dataset.csv",
    "products":      "olist_products_dataset.csv",
    "sellers":       "olist_sellers_dataset.csv",
    "geolocation":   "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# multiLine + escape : les avis clients contiennent des retours à la ligne et des guillemets.
# Sans ces deux options, un avis de 3 lignes devient 3 fausses lignes.
def lire_csv(fichier):
    return (spark.read
            .option("header", True).option("multiLine", True).option("escape", '"')
            .csv(chemin_fichiers(BRONZE, f"olist/{fichier}")))

for table, fichier in FICHIERS.items():
    df = (lire_csv(fichier)
          .withColumn("_fichier_source", F.lit(fichier))
          .withColumn("_ingere_le", F.current_timestamp()))
    ecrire(df, BRONZE, table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
