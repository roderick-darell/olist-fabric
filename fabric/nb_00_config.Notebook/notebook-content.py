# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_00_config
# Réglages partagés par tous les notebooks. On l'appelle avec `%run nb_00_config` : un seul endroit à modifier.

# CELL ********************

from pyspark.sql import functions as F, Window
from pyspark.sql.types import *

spark.conf.set("spark.sql.session.timeZone", "UTC")

# 418 semaines exactement : 2016-2018 devient 2024-2026, un lundi reste un lundi
# et le Black Friday du 24/11/2017 tombe sur celui du 28/11/2025.
DECALAGE_JOURS = 418 * 7

BRONZE, SILVER, GOLD = "lh_bronze", "lh_silver", "lh_gold"
FORMAT = "delta"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Le nom de l'espace de travail est lu à l'exécution : le même code marche en dev et en prod.
ESPACE = notebookutils.runtime.context["currentWorkspaceName"]

def racine(lakehouse):
    return f"abfss://{ESPACE}@onelake.dfs.fabric.microsoft.com/{lakehouse}.Lakehouse"

def chemin_table(lakehouse, nom):
    return f"{racine(lakehouse)}/Tables/dbo/{nom}"

def chemin_fichiers(lakehouse, sous_dossier):
    return f"{racine(lakehouse)}/Files/{sous_dossier}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def lire(lakehouse, nom):
    return spark.read.format(FORMAT).load(chemin_table(lakehouse, nom))

def ecrire(df, lakehouse, nom, mode="overwrite"):
    (df.write.format(FORMAT).mode(mode)
       .option("overwriteSchema", "true")
       .save(chemin_table(lakehouse, nom)))
    print(f"{lakehouse}.{nom} : {lire(lakehouse, nom).count():,} lignes")

def cle(*colonnes):
    """Clé de substitution stable : la même clé métier donne toujours le même nombre."""
    return F.xxhash64(*colonnes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
