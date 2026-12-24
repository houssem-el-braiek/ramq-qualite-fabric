# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "49bb89a8-2631-403d-8c87-19debd668409",
# META       "default_lakehouse_name": "lh_formation",
# META       "default_lakehouse_workspace_id": "04c31637-00aa-4c9b-b4f8-3297456dc33d",
# META       "known_lakehouses": [
# META         {
# META           "id": "49bb89a8-2631-403d-8c87-19debd668409"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# CELL ********************

services = spark.read.option("header", True).csv("Files/ramq/services.csv")
print(services.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(services)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

nam_absent = services.filter(F.col("nam").isNull())
print(nam_absent.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

total = services.count()
erreurs = nam_absent.count()
taux = 100 * (total - erreurs) / total
print(f"{erreurs} erreurs sur {total}, conformité : {taux:.2f} %")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

nam_presents = services.filter(F.col("nam").isNotNull())
print(nam_presents.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

nam_invalide = nam_presents.filter(~F.col("nam").rlike("^[A-Z]{4}[0-9]{8}$"))
print(nam_invalide.count())
display(nam_invalide)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

total = nam_presents.count()
erreurs = nam_invalide.count()
print(f"Validité : {100 * (total - erreurs) / total:.2f} %")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

doublons = services.groupBy("id_service").count().filter("count > 1")
print(doublons.count())
display(doublons)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(services.filter(F.col("id_service") == "S000138"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

medecins = spark.read.option("header", True).csv("Files/ramq/medecins.csv")

medecin_inconnu = services.join(medecins, "no_permis", "left_anti")
print(medecin_inconnu.count())
display(medecin_inconnu.groupBy("no_permis").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dates_incoherentes = services.filter(F.to_date("date_fin") < F.to_date("date_debut"))
print(dates_incoherentes.count())
display(dates_incoherentes.select("id_service", "date_debut", "date_fin"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fraicheur = services.agg(
    F.max(F.to_date("date_debut")).alias("dernier_service"),
    F.datediff(F.current_date(), F.max(F.to_date("date_debut"))).alias("age_jours")
)
display(fraicheur)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
