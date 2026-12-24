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

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
services = spark.table("bronze.services")
medecins = spark.table("bronze.medecins")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

propre = (services
    .dropDuplicates(["id_service"])
    .filter(F.col("nam").rlike("^[A-Z]{4}[0-9]{8}$"))
    .filter(F.to_date("date_fin") >= F.to_date("date_debut"))
    .join(medecins, "no_permis", "left_semi"))

print(propre.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver = (propre
    .withColumn("date_debut", F.to_date("date_debut"))
    .withColumn("date_fin", F.to_date("date_fin"))
    .withColumn("montant", F.col("montant").cast("decimal(10,2)")))

silver.write.mode("overwrite").format("delta").saveAsTable("silver.services")
spark.table("silver.services").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sexe = F.upper(F.trim(F.col("sexe")))

patients = (spark.table("bronze.patients")
    .dropDuplicates(["nam"])
    .withColumn("date_naissance", F.to_date("date_naissance"))
    .withColumn("sexe", F.when(sexe.isin("F", "M"), sexe)))

patients.write.mode("overwrite").format("delta").saveAsTable("silver.patients")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(medecins.dropDuplicates(["no_permis"])
    .write.mode("overwrite").format("delta").saveAsTable("silver.medecins"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

p = spark.table("silver.patients")
print("patients :", p.count())
print("sexe inconnu :", p.filter(F.col("sexe").isNull()).count())
print("naissance inconnue :", p.filter(F.col("date_naissance").isNull()).count())
print("medecins :", spark.table("silver.medecins").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
