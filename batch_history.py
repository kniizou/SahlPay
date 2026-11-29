from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("SahlPay - Historique et commerçants")
        .master("local[2]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    dossier = Path(__file__).resolve().parent
    evenements = spark.read.json(
        str(dossier / "data" / "transactions_history.jsonl")
    )
    commercants = spark.read.json(str(dossier / "merchants.json"))

    print("Nombre d'événements lus :", evenements.count())
    print("Nombre de commerçants :", commercants.count())

    paiements = (
        evenements
        .filter((F.col("status") == "COMPLETED") & (F.col("type") == "P2M"))
        .dropDuplicates(["tx_id", "status"])
        .withColumn("amount_mad", F.col("amount_mad").cast("decimal(15,2)"))
    )

    referentiel = commercants.select(
        "merchant_id",
        F.col("name").alias("merchant_name"),
        F.col("city").alias("merchant_city"),
        "category",
    )

    enrichis = paiements.join(
        referentiel,
        paiements["payee_id"] == referentiel["merchant_id"],
        "left",
    )

    print("Exemples de paiements enrichis")
    enrichis.select(
        "tx_id", "payee_id", "merchant_name", "merchant_city",
        "category", "amount_mad",
    ).show(10, truncate=False)

    print("Montant encaissé par catégorie")
    (
        enrichis
        .withColumn("category", F.coalesce(F.col("category"), F.lit("inconnue")))
        .groupBy("category")
        .agg(
            F.count("*").alias("nombre_paiements"),
            F.sum("amount_mad").alias("total_mad"),
        )
        .orderBy(F.desc("total_mad"))
        .show()
    )

    sortie_silver = dossier / "data" / "silver" / "paiements_historique"

    # Enregistrer les paiements enrichis, avec un dossier par ville du commerçant.
    (
        enrichis.write
        .mode("overwrite")
        .partitionBy("merchant_city")
        .parquet(str(sortie_silver))
    )

    # Vérifier que le résultat peut être relu.
    relus = spark.read.parquet(str(sortie_silver))

    avant = enrichis.count()
    apres = relus.count()
    print(f"Paiements avant écriture : {avant}")
    print(f"Paiements après relecture : {apres}")

    assert avant == apres, "Le nombre de paiements a changé après l'écriture"

    print("Paiements relus depuis Parquet, par ville du commerçant")
    relus.groupBy("merchant_city").count().orderBy("merchant_city").show()

    spark.stop()


if __name__ == "__main__":
    main()