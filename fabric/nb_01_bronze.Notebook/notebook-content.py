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

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

def charger_bronze(nom):
    df = (spark.read.option("header", True).csv(f"Files/ramq/{nom}.csv")
        .withColumn("_charge_le", F.current_timestamp())
        .withColumn("_fichier_source", F.lit(f"{nom}.csv")))
    df.write.mode("overwrite").format("delta").saveAsTable(f"bronze.{nom}")
    print(nom, ":", spark.table(f"bronze.{nom}").count())

for nom in ["patients", "medecins", "services"]:
    charger_bronze(nom)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
