import json
import numpy as np
import torch
import joblib
from kafka import KafkaConsumer, KafkaProducer
from tensorflow.keras.models import load_model
from datetime import datetime
from collections import deque
import time

class CompletePredictor:
    def __init__(self, kafka_bootstrap='localhost:9092'):
        self.kafka_bootstrap = kafka_bootstrap
        self.data_buffer = deque(maxlen=3)  # Buffer pour 3 timesteps
        
        print("📦 Chargement des modèles pour 8 features...")
        self.load_models()
        self.init_kafka()
        
        self.running = True
        print("✅ Prédicteur 8-features initialisé")
    
    def load_models(self):
        """Charger les 2 modèles pré-entraînés"""
        try:
            # 1. Modèle multi-label (heat, cold, windy) - PyTorch (utilise 4 features)
            print("   Chargement modèle multi-label (4 features)...")
            checkpoint = torch.load('Data&Model/extreme_events_model.pth', map_location=torch.device('cpu'))
            
            class MultiLabelLSTM(torch.nn.Module):
                def __init__(self, input_size, hidden_size, num_layers, num_classes):
                    super(MultiLabelLSTM, self).__init__()
                    self.lstm = torch.nn.LSTM(input_size, hidden_size, num_layers, batch_first=True)
                    self.fc1 = torch.nn.Linear(hidden_size, 16)
                    self.relu = torch.nn.ReLU()
                    self.fc2 = torch.nn.Linear(16, num_classes)
                    self.sigmoid = torch.nn.Sigmoid()
                
                def forward(self, x):
                    out, _ = self.lstm(x)
                    out = out[:, -1, :]
                    out = self.fc1(out)
                    out = self.relu(out)
                    out = self.fc2(out)
                    out = self.sigmoid(out)
                    return out
            
            self.multilabel_model = MultiLabelLSTM(4, 28, 2, 3)
            self.multilabel_model.load_state_dict(checkpoint['model_state_dict'])
            self.multilabel_model.eval()
            
            # 2. Modèle de température - Keras (utilise 8 features)
            print("   Chargement modèle température (8 features)...")
            self.temp_model = load_model('Data&Model/temperature_model.h5')
            self.temp_scaler = joblib.load('Data&Model/temperature_scaler.pkl')
            
            print("   ✅ Les deux modèles chargés avec succès")
            
        except Exception as e:
            print(f"❌ Erreur chargement modèles: {e}")
            raise
    
    def init_kafka(self):
        """Initialiser Kafka"""
        self.consumer = KafkaConsumer(
            'weather_data3',
            bootstrap_servers=[self.kafka_bootstrap],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='complete-predictor-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=[self.kafka_bootstrap],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    
    def predict_with_model1(self, sequence_4features):
        """Prédiction avec modèle 1 (multi-label, 4 features)"""
        try:
            with torch.no_grad():
                # Convertir en array numpy puis tensor
                seq_array = np.array(sequence_4features, dtype=np.float32)
                seq_tensor = torch.FloatTensor(seq_array.reshape(1, 3, 4))
                
                output = self.multilabel_model(seq_tensor)
                probabilities = output.numpy()[0]
                predictions = (probabilities > 0.5).astype(int)
                
                return {
                    'heat_probability': float(probabilities[0]),
                    'cold_probability': float(probabilities[1]),
                    'windy_probability': float(probabilities[2]),
                    'heat_event': bool(predictions[0]),
                    'cold_event': bool(predictions[1]),
                    'windy_event': bool(predictions[2])
                }
        except Exception as e:
            print(f"Erreur modèle 1: {e}")
            return None
    
    def predict_with_model2(self, sequence_8features):
        """Prédiction avec modèle 2 (température, 8 features)"""
        try:
            # Vérifier que nous avons bien 8 features
            if len(sequence_8features[0]) != 8:
                print(f"⚠️ Attention: {len(sequence_8features[0])} features au lieu de 8")
                return None
            
            # Convertir en numpy array
            seq_array = np.array(sequence_8features, dtype=np.float32)
            
            # Normaliser avec le scaler (DOIT être 8 features)
            seq_scaled = self.temp_scaler.transform(seq_array)
            
            # Reshape pour LSTM: (batch_size=1, timesteps=3, features=8)
            seq_reshaped = seq_scaled.reshape(1, 3, 8)
            
            # Faire la prédiction
            predicted_scaled = self.temp_model.predict(seq_reshaped, verbose=0)
            
            # Dénormaliser pour obtenir la température réelle
            # Créer un array fictif avec toutes les features
            dummy_array = np.zeros((1, 8))
            dummy_array[:, 2] = predicted_scaled[0][0]  # Température à l'index 2
            
            predicted_array = self.temp_scaler.inverse_transform(dummy_array)
            temp_prediction = float(predicted_array[0, 2])
            
            return {
                'predicted_temperature': temp_prediction,
                'model_confidence': 0.85,
                'features_used': 8
            }
        except Exception as e:
            print(f"Erreur modèle 2: {e}")
            # Fallback simple
            temperatures = [seq[2] for seq in sequence_8features]  # temp à index 2
            return {
                'predicted_temperature': float(np.mean(temperatures)),
                'model_confidence': 0.6,
                'features_used': 'fallback',
                'error': str(e)
            }
    
    def process_data(self, data):
        """Traiter une nouvelle donnée avec 8 features"""
        # Extraire les 4 features pour modèle 1
        features_4 = [
            float(data['temperature']),
            float(data['humidity']),
            float(data['wind_speed']),
            float(data['pressure'])
        ]
        
        # Extraire les 8 features pour modèle 2 (dans l'ordre correct)
        features_8 = [
            float(data.get('summary_encoded', 19)),      # Feature 1: summary_encoded
            float(data.get('precip_type_encoded', 0)),   # Feature 2: precip_type_encoded
            float(data['temperature']),                  # Feature 3: temperature
            float(data['humidity']),                     # Feature 4: humidity
            float(data['wind_speed']),                   # Feature 5: wind_speed
            float(data.get('wind_bearing', 180)),        # Feature 6: wind_bearing
            float(data.get('visibility', 10)),           # Feature 7: visibility
            float(data['pressure'])                      # Feature 8: pressure
        ]
        
        # Ajouter aux buffers
        self.data_buffer_4 = getattr(self, 'data_buffer_4', deque(maxlen=3))
        self.data_buffer_8 = getattr(self, 'data_buffer_8', deque(maxlen=3))
        
        self.data_buffer_4.append(features_4)
        self.data_buffer_8.append(features_8)
        
        print(f"📥 Buffer: {len(self.data_buffer_4)}/3 (4F), {len(self.data_buffer_8)}/3 (8F)")
        
        # Si buffers pleins, faire les prédictions
        if len(self.data_buffer_4) == 3 and len(self.data_buffer_8) == 3:
            print("\n" + "="*60)
            print(f"🎯 PRÉDICTION COMPLÈTE - ID: {data['id']}")
            print("="*60)
            
            # Prédiction avec modèle 1 (4 features)
            model1_result = self.predict_with_model1(list(self.data_buffer_4))
            if model1_result:
                print(f"🔥 Modèle 1 (4 features - Événements):")
                print(f"   Chaleur: {'✅' if model1_result['heat_event'] else '❌'} ({model1_result['heat_probability']:.1%})")
                print(f"   Froid: {'✅' if model1_result['cold_event'] else '❌'} ({model1_result['cold_probability']:.1%})")
                print(f"   Vent: {'✅' if model1_result['windy_event'] else '❌'} ({model1_result['windy_probability']:.1%})")
            
            # Prédiction avec modèle 2 (8 features)
            model2_result = self.predict_with_model2(list(self.data_buffer_8))
            if model2_result:
                print(f"🌡️ Modèle 2 (8 features - Température):")
                print(f"   Actuelle: {data['temperature']}°C")
                print(f"   Prédite: {model2_result['predicted_temperature']:.1f}°C")
                print(f"   Confiance: {model2_result['model_confidence']:.0%}")
                print(f"   Features utilisées: {model2_result['features_used']}")
            
            # Créer le message de résultat
            prediction_data = {
                'timestamp': datetime.now().isoformat(),
                'source_id': data['id'],
                'source_timestamp': data['timestamp'],
                'current_temperature': float(data['temperature']),
                'current_humidity': float(data['humidity']),
                'current_wind_speed': float(data['wind_speed']),
                'current_pressure': float(data['pressure']),
                'model1_predictions': model1_result,
                'model2_predictions': model2_result,
                'needs_risk_assessment': True
            }
            
            # Envoyer à Kafka
            self.producer.send('weather_predictions3', value=prediction_data)
            self.producer.flush()
            
            print(f"📨 Prédictions envoyées à Kafka (topic: weather_predictions1)")
            print("="*60 + "\n")
            
            return prediction_data
        
        return None
    
    def run(self):
        """Exécuter le prédicteur"""
        print("🎯 Démarrage consommation Kafka (8 features)...")
        
        try:
            for message in self.consumer:
                if not self.running:
                    break
                
                data = message.value
                self.process_data(data)
                
        except KeyboardInterrupt:
            print("\n👋 Arrêt demandé")
        except Exception as e:
            print(f"❌ Erreur: {e}")
        finally:
            self.stop()
    
    def stop(self):
        """Arrêter proprement"""
        self.running = False
        self.consumer.close()
        self.producer.close()
        print("✅ Prédicteur arrêté")

# Script de démarrage
if __name__ == "__main__":
    print("="*60)
    print("🤖 PRÉDICTEUR COMPLET - 2 Modèles avec 8 Features")
    print("="*60)
    print("Modèle 1: Multi-label (heat, cold, windy) - 4 features")
    print("Modèle 2: Température - 8 features (complet)")
    print("="*60)
    
    try:
        predictor = CompletePredictor()
        predictor.run()
    except Exception as e:
        print(f"❌ Erreur initialisation: {e}")