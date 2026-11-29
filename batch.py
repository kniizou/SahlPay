from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("SahlPay Batch")
        .master("local[2]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    chemin = Path(__file__).resolve().parent / "data" / "transactions.jsonl"
    evenements = spark.read.json(str(chemin))

    print("Tous les événements")
    evenements.show(truncate=False)

    paiements = evenements.filter(F.col("status") == "COMPLETED")

    totaux = paiements.groupBy("city").agg(
        F.sum("amount_mad").alias("total_mad"),
        F.count("*").alias("nombre_paiements"),
    )

    print("Total des paiements aboutis par ville")
    totaux.show()

    evenements.createOrReplaceTempView("transactions")

    totaux_sql = spark.sql("""
        SELECT city,
               SUM(amount_mad) AS total_mad,
               COUNT(*) AS nombre_paiements
        FROM transactions
        WHERE status = 'COMPLETED'
        GROUP BY city
        ORDER BY city
    """)

    print("Résultats avec SQL")
    totaux_sql.show()

    totaux_rdd = (
        evenements.rdd
        .filter(lambda ligne: ligne.status == "COMPLETED")
        .map(lambda ligne: (ligne.city, (ligne.amount_mad, 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    )

    print("Résultats avec RDD")
    for ville, (montant, nombre) in sorted(totaux_rdd.collect()):
        print(f"{ville}: {montant} MAD, {nombre} paiement(s)")

    spark.stop()


if __name__ == "__main__":
    main()