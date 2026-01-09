package to_delete

// WeatherSparkJob.scala - Version FINALE
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object WeatherSparkJob {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("WeatherExtremeEventsProcessor")
      .master("local[*]")
      .config("spark.sql.streaming.checkpointLocation", "/tmp/weather-checkpoint")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    println("=== Spark Streaming: Traitement Données Brutes ===")

    // Définir le schéma JSON
    val jsonSchema = StructType(Seq(
      StructField("id", LongType, nullable = true),
      StructField("timestamp", StringType, nullable = true),
      StructField("temperature", DoubleType, nullable = true),
      StructField("humidity", DoubleType, nullable = true),
      StructField("wind_speed", DoubleType, nullable = true),
      StructField("pressure", DoubleType, nullable = true),
      StructField("source", StringType, nullable = true)
    ))

    // 1. Lire les données BRUTES depuis Kafka
    val rawDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "raw-weather-data")
      .load()
      .selectExpr("CAST(value AS STRING) as json_value")

    // 2. Parser le JSON brut
    val parsedDF = rawDF
      .select(from_json($"json_value", jsonSchema).as("data"))
      .select("data.*")
      .withColumn("timestamp", to_timestamp($"timestamp"))

    // 3. Afficher les données brutes (pour vérification)
    val rawQuery = parsedDF.writeStream
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()

    // 4. LOGIQUE FLOUE SIMPLE dans Spark - CORRECTION ICI
    val fuzzyDF = parsedDF
      .withColumn("fuzzy_cold",
        when($"temperature" < 10,
          lit(1.0) - ($"temperature" / lit(10.0)))  // Utiliser lit() pour les constantes
          .otherwise(lit(0.0)))
      .withColumn("fuzzy_hot",
        when($"temperature" > 20,
          ($"temperature" - lit(20.0)) / lit(20.0))  // Utiliser lit() pour les constantes
          .otherwise(lit(0.0)))
      .withColumn("fuzzy_windy",
        when($"wind_speed" > 20,
          ($"wind_speed" - lit(20.0)) / lit(30.0))  // Utiliser lit() pour les constantes
          .otherwise(lit(0.0)))
      .withColumn("fuzzy_risk",
        ($"fuzzy_hot" * lit(0.7)) + ($"fuzzy_windy" * lit(0.3)))  // Utiliser lit()

    // 5. DÉTECTION ÉVÉNEMENTS EXTRÊMES
    val eventsDF = fuzzyDF
      .withColumn("is_heat", when($"temperature" > 30, lit(1)).otherwise(lit(0)))
      .withColumn("is_cold", when($"temperature" < 0, lit(1)).otherwise(lit(0)))
      .withColumn("is_windy", when($"wind_speed" > 50, lit(1)).otherwise(lit(0)))
      .withColumn("event_type",
        when($"is_heat" === 1, "HEATWAVE")
          .when($"is_cold" === 1, "COLD_WAVE")
          .when($"is_windy" === 1, "STRONG_WIND")
          .otherwise("NORMAL"))

    // 6. Afficher les événements détectés
    val eventsQuery = eventsDF
      .filter($"event_type" =!= "NORMAL")
      .writeStream
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    // 7. STATISTIQUES en temps réel
    val statsDF = fuzzyDF
      .withWatermark("timestamp", "10 minutes")
      .groupBy(window($"timestamp", "5 minutes", "1 minute"))
      .agg(
        avg("temperature").as("avg_temp"),
        max("temperature").as("max_temp"),
        min("temperature").as("min_temp"),
        avg("fuzzy_risk").as("avg_risk"),
        count("*").as("record_count")
      )

    val statsQuery = statsDF.writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .start()

    // 8. Sauvegarder les données traitées dans un nouveau topic Kafka
    val processedDF = eventsDF
      .select(
        $"id",
        $"timestamp",
        $"temperature",
        $"humidity",
        $"wind_speed",
        $"pressure",
        $"fuzzy_risk",
        $"is_heat",
        $"is_cold",
        $"is_windy",
        $"event_type"
      )

    // Convertir en JSON pour Kafka
    val kafkaOutputDF = processedDF
      .select(to_json(struct("*")).as("value"))

    val kafkaQuery = kafkaOutputDF.writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("topic", "processed-weather-data")
      .option("checkpointLocation", "/tmp/kafka-checkpoint")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    println("=== Tous les streams démarrés ===")
    println("✓ Données brutes Kafka → Spark")
    println("✓ Spark: Logique floue + détection événements")
    println("✓ Résultats → Kafka (processed-weather-data)")

    // Attendre
    spark.streams.awaitAnyTermination()
  }
}