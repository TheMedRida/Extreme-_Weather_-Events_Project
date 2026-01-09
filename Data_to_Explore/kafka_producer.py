# kafka_producer.py
import requests
import json
import time
from kafka import KafkaProducer
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class WeatherDataProducer:
    def __init__(self, api_url="http://localhost:8000", kafka_bootstrap='localhost:9092'):
        self.api_url = api_url
        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_bootstrap],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )
        self.raw_topic = 'weather_data3'
        self.processed_topic = 'weather_predictions3'
        
    def stream_from_api(self):
        """Lire depuis l'API FastAPI et envoyer à Kafka"""
        logger.info(f"Connexion à l'API: {self.api_url}/api/weather/raw-stream")
        
        try:
            response = requests.get(f"{self.api_url}/api/weather/raw-stream", stream=True)
            
            for line in response.iter_lines():
                if line:
                    try:
                        data = json.loads(line)
                        
                        # Ajouter un timestamp de réception
                        data['received_at'] = time.time()
                        
                        # Envoyer à Kafka (topic brut)
                        self.producer.send(self.raw_topic, value=data)
                        self.producer.flush()
                        
                        logger.info(f"✅ Donnée {data['id']} envoyée à Kafka")
                        logger.debug(f"Température: {data['temperature']}°C")
                        
                    except json.JSONDecodeError as e:
                        logger.error(f"Erreur JSON: {e}")
                    except Exception as e:
                        logger.error(f"Erreur traitement: {e}")
                        
        except requests.RequestException as e:
            logger.error(f"Erreur connexion API: {e}")
        except KeyboardInterrupt:
            logger.info("Arrêt demandé par l'utilisateur")
        finally:
            self.close()
    
    def send_to_predictions_topic(self, prediction_data):
        """Envoyer les prédictions au topic dédié"""
        try:
            self.producer.send(self.processed_topic, value=prediction_data)
            self.producer.flush()
            logger.info(f"📊 Prédiction envoyée au topic {self.processed_topic}")
        except Exception as e:
            logger.error(f"Erreur envoi prédiction: {e}")
    
    def close(self):
        """Fermer le producer"""
        self.producer.close()
        logger.info("Producer Kafka fermé")

if __name__ == "__main__":
    producer = WeatherDataProducer()
    
    print("="*60)
    print("🚀 PRODUCER KAFKA - Données Météo")
    print("="*60)
    print(f"API: http://localhost:8000")
    print(f"Kafka: localhost:9092")
    print(f"Topic: raw-weather-data")
    print("="*60)
    
    try:
        producer.stream_from_api()
    except KeyboardInterrupt:
        print("\n👋 Arrêt du producer")
    finally:
        producer.close()