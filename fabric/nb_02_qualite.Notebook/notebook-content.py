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

spark.sql("CREATE SCHEMA IF NOT EXISTS qualite")
services = spark.table("bronze.services")
medecins = spark.table("bronze.medecins")

def anomalie(df, regle, dimension, colonne):
    return df.select(
        F.lit(regle).alias("regle"),
        F.lit(dimension).alias("dimension"),
        "id_service",
        F.col(colonne).alias("valeur"),
        F.current_timestamp().alias("detectee_le"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

absent = services.filter(F.col("nam").isNull())
invalide = services.filter(~F.col("nam").rlike("^[A-Z]{4}[0-9]{8}$"))
double = services.groupBy("id_service").count().filter("count > 1")
inconnu = services.join(medecins, "no_permis", "left_anti")
incoherent = services.filter(F.to_date("date_fin") < F.to_date("date_debut"))

anomalies = (anomalie(absent, "R01", "Complétude", "nam")
    .unionByName(anomalie(invalide, "R02", "Validité", "nam"))
    .unionByName(anomalie(double, "R03", "Unicité", "id_service"))
    .unionByName(anomalie(inconnu, "R04", "Intégrité référentielle", "no_permis"))
    .unionByName(anomalie(incoherent, "R05", "Cohérence", "date_fin")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

anomalies.write.mode("overwrite").format("delta").saveAsTable("qualite.anomalies")

a = spark.table("qualite.anomalies")
print(a.count())
display(a.groupBy("regle", "dimension").count().orderBy("regle"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

total = services.count()
presents = services.filter(F.col("nam").isNotNull()).count()

regles = [
    ("R01", "Complétude", total, 99.0),
    ("R02", "Validité", presents, 99.0),
    ("R03", "Unicité", total, 100.0),
    ("R04", "Intégrité référentielle", total, 99.5),
    ("R05", "Cohérence", total, 99.5),
]

compte = {l["regle"]: l["count"] for l in a.groupBy("regle").count().collect()}

lignes = []
for regle, dimension, verifiees, seuil in regles:
    erreurs = compte.get(regle, 0)
    taux = round(100 * (verifiees - erreurs) / verifiees, 2)
    statut = "conforme" if taux >= seuil else "non conforme"
    lignes.append((regle, dimension, verifiees, erreurs, taux, seuil, statut))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

colonnes = ["regle", "dimension", "verifiees", "erreurs", "taux", "seuil", "statut"]

(spark.createDataFrame(lignes, colonnes)
    .withColumn("execute_le", F.current_timestamp())
    .write.mode("append").format("delta").saveAsTable("qualite.resultats"))

display(spark.table("qualite.resultats").orderBy("execute_le", "regle"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(spark.table("qualite.resultats").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
