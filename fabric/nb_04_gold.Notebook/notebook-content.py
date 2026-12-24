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
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

services = spark.table("silver.services")
patients = spark.table("silver.patients").select("nam", "region")
medecins = spark.table("silver.medecins").select("no_permis", "specialite")

detail = (services
    .join(patients, "nam", "left")
    .join(medecins, "no_permis", "left"))

print(detail.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

activite = (detail
    .groupBy(
        F.trunc("date_debut", "month").alias("mois"),
        "region",
        "specialite")
    .agg(
        F.count("*").alias("nb_services"),
        F.sum("montant").alias("montant_total")))

activite.write.mode("overwrite").format("delta").saveAsTable("gold.activite_mensuelle")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

g = spark.table("gold.activite_mensuelle")
print("lignes :", g.count())
g.agg(F.sum("nb_services"), F.sum("montant_total")).show()
display(g.orderBy(F.desc("nb_services")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
