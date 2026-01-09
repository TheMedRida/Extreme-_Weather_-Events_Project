// RiskClassifierSpark.scala - Garde toutes les données + ajoute risk
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object RiskClassifierSpark {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("RiskClassifierSpark")
      .master("local[*]")
      .config("spark.sql.streaming.checkpointLocation", "/tmp/complete-risk-checkpoint")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    println("🚀 Complete Risk Classification Spark - Keep All Data")

    // 1. Lire depuis Kafka - garder toutes les données
    val rawDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "weather_predictions3")
      .option("startingOffsets", "latest")
      .load()
      .selectExpr("CAST(value AS STRING) as json_value")

    // 2. Extraire TOUTES les données originales
    val originalDF = rawDF
      .select(
        // Extraire tous les champs un par un
        get_json_object($"json_value", "$.timestamp").as("processing_timestamp"),
        get_json_object($"json_value", "$.source_id").cast("long").as("source_id"),
        get_json_object($"json_value", "$.source_timestamp").as("source_timestamp"),
        get_json_object($"json_value", "$.current_temperature").cast("double").as("current_temperature"),
        get_json_object($"json_value", "$.current_humidity").cast("double").as("current_humidity"),
        get_json_object($"json_value", "$.current_wind_speed").cast("double").as("current_wind_speed"),
        get_json_object($"json_value", "$.current_pressure").cast("double").as("current_pressure"),

        // Extraire model1_predictions comme struct
        struct(
          get_json_object($"json_value", "$.model1_predictions.heat_probability").cast("double").as("heat_probability"),
          get_json_object($"json_value", "$.model1_predictions.cold_probability").cast("double").as("cold_probability"),
          get_json_object($"json_value", "$.model1_predictions.windy_probability").cast("double").as("windy_probability"),
          get_json_object($"json_value", "$.model1_predictions.heat_event").cast("boolean").as("heat_event"),
          get_json_object($"json_value", "$.model1_predictions.cold_event").cast("boolean").as("cold_event"),
          get_json_object($"json_value", "$.model1_predictions.windy_event").cast("boolean").as("windy_event")
        ).as("model1_predictions"),

        // Extraire model2_predictions comme struct
        struct(
          get_json_object($"json_value", "$.model2_predictions.predicted_temperature").cast("double").as("predicted_temperature"),
          get_json_object($"json_value", "$.model2_predictions.model_confidence").cast("double").as("model_confidence"),
          get_json_object($"json_value", "$.model2_predictions.features_used").as("features_used")
        ).as("model2_predictions"),

        // Extraire le flag
        get_json_object($"json_value", "$.needs_risk_assessment").cast("boolean").as("needs_risk_assessment")
      )
      .withColumn("spark_processing_time", current_timestamp())

    // 3. Afficher les données entrantes (debug to delete in future )
    /*
    originalDF
      .select($"source_id", $"current_temperature", $"current_wind_speed")
      .writeStream
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()
     */

    // 4. APPLIQUER LES RÈGLES DE RISQUE (exactement comme Python notebook)
    val riskDF = originalDF
      // 4.1. Détecter les événements (mêmes règles)
      .withColumn("is_heat",
        when($"current_temperature" > 30, true)
          .when(($"current_temperature" > 25) && ($"current_humidity" > 0.7), true)
          .otherwise(false)
      )
      .withColumn("is_cold",
        when($"current_temperature" < 0, true)
          .otherwise(false)
      )
      .withColumn("is_windy",
        when($"current_wind_speed" > 40, true)
          .otherwise(false)
      )
      .withColumn("is_low_pressure",
        when($"current_pressure" < 980, true)
          .otherwise(false)
      )

      // 4.2. Calculer le niveau de risque (même logique)
      .withColumn("risk_level",
        when(
          // Risque élevé: (chaleur ET vent) OU basse pression
          ($"is_heat" === true && $"is_windy" === true) || $"is_low_pressure" === true,
          "high"
        )
          .when(
            // Risque modéré: chaleur OU froid OU vent (mais pas combinaison chaleur+vent)
            ($"is_heat" === true || $"is_cold" === true || $"is_windy" === true) &&
              !($"is_heat" === true && $"is_windy" === true),
            "moderate"
          )
          // Sinon: normal
          .otherwise("normal")
      )

      // 4.3. Ajouter l'encodage numérique
      .withColumn("risk_numeric",
        when($"risk_level" === "high", 2)
          .when($"risk_level" === "moderate", 1)
          .otherwise(0)
      )

      // 4.4. Description simple
      .withColumn("risk_description",
        when($"risk_level" === "high", "Risque élevé - Conditions dangereuses")
          .when($"risk_level" === "moderate", "Risque modéré - Soyez vigilant")
          .otherwise("Normal - Conditions favorables")
      )

      // 4.5. Créer un struct pour les événements détectés
      .withColumn("detected_events",
        struct(
          $"is_heat".as("heat"),
          $"is_cold".as("cold"),
          $"is_windy".as("windy"),
          $"is_low_pressure".as("low_pressure")
        )
      )

    // 5. Créer la structure FINALE avec TOUTES les données + risk
    val finalDF = riskDF
      .select(
        struct(
          // Timestamps
          $"processing_timestamp",
          $"source_timestamp",
          $"spark_processing_time",

          // ID
          $"source_id",

          // Données météo actuelles
          $"current_temperature",
          $"current_humidity",
          $"current_wind_speed",
          $"current_pressure",

          // Prédictions du modèle 1
          $"model1_predictions",

          // Prédictions du modèle 2
          $"model2_predictions",

          // Flag original
          $"needs_risk_assessment",

          // NOUVEAU: Classification de risque (ajoutée par Spark)
          struct(
            $"risk_level",
            $"risk_numeric",
            $"risk_description",
            $"detected_events"
          ).as("risk_classification")

        ).as("complete_data")
      )
      .select(to_json($"complete_data").as("value"))

    // 6. Afficher les résultats avec risque (pour vérification)
    riskDF
      .select($"source_id", $"current_temperature", $"risk_level", $"risk_description")
      .writeStream
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()

    // 7. Envoyer TOUTES les données enrichies vers Kafka
    finalDF.writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("topic", "dashboard-weather-data")
      .option("checkpointLocation", "/tmp/kafka-complete-checkpoint")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    println("✅ Complete Spark Job démarré!")
    println("📡 Écoute: weather_predictions1")
    println("📤 Envoi vers: dashboard-weather-data")
    println("✨ Garde TOUTES les données + ajoute risk_classification")

    spark.streams.awaitAnyTermination()
  }
}