# Fabric notebook source


# MARKDOWN ********************

# # nb_08_alerte
# Lancé par Activator. Garde une trace de l'alerte et prévient sur ton téléphone via un webhook (Discord, Slack...).

# PARAMETERS CELL ********************

regle = "taux_refus"
detail = ""
url_coffre = ""    # ex. https://mon-coffre.vault.azure.net/ ; vide = pas de notification

# CELL ********************

%run nb_00_config

# CELL ********************

alerte = spark.createDataFrame([(regle, detail)], ["regle", "detail"]).withColumn("declenchee_le", F.current_timestamp())
ecrire(alerte, GOLD, "journal_alertes", mode="append")

# CELL ********************

if url_coffre:
    import requests
    webhook = notebookutils.credentials.getSecret(url_coffre, "webhook-alerte")
    requests.post(webhook, json={"content": f"Alerte {regle} : {detail}"}, timeout=10).raise_for_status()
