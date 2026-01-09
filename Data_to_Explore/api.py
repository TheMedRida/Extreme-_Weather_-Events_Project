from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
import pandas as pd
import time
import json
from datetime import datetime

app = FastAPI()

# Autoriser CORS pour Angular
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Charger les données
df = pd.read_csv("Data&Model/weatherHistory.csv")

# Nettoyage BASIQUE 
def clean_raw_data(df):
    """Nettoyage minimal des données brutes avec 8 colonnes"""
    df_clean = df.copy()
    
    # Garder TOUTES les 8 colonnes nécessaires 
    cols_to_keep = [
        'Formatted Date',
        'Summary',                
        'Precip Type',           
        'Temperature (C)',       
        'Humidity',               
        'Wind Speed (km/h)', 
        'Wind Bearing (degrees)',
        'Visibility (km)',
        'Pressure (millibars)'
    ]
    
    # S'assurer que les colonnes existent
    available_cols = [col for col in cols_to_keep if col in df_clean.columns]
    df_clean = df_clean[available_cols]
    
    # Renommer pour simplifier (garder les noms courts mais identifiables)
    df_clean.columns = [
        'timestamp',
        'summary',           # Encodé comme 19, 17, etc.
        'precip_type',       # 0=rain, 1=snow
        'temperature',       # En °C
        'humidity',          # 0-1
        'wind_speed',        # km/h
        'wind_bearing',      # degrés
        'visibility',        # km
        'pressure'           # millibars
    ]
    
    # Supprimer les lignes avec valeurs manquantes
    df_clean = df_clean.dropna()
    
    # Convertir le timestamp
    df_clean['timestamp'] = pd.to_datetime(df_clean['timestamp'], utc=True, errors='coerce')
    df_clean = df_clean.dropna(subset=['timestamp'])
    
    # Encoder les colonnes catégorielles comme dans notebook
    # Summary: encoder les valeurs textuelles en numériques
    if 'summary' in df_clean.columns:
        from sklearn.preprocessing import LabelEncoder
        le = LabelEncoder()
        df_clean['summary_encoded'] = le.fit_transform(df_clean['summary'].astype(str))
    else:
        df_clean['summary_encoded'] = 19  # Valeur par défaut "Partly Cloudy"
    
    # Precip Type: convertir rain=0, snow=1
    if 'precip_type' in df_clean.columns:
        df_clean['precip_type_encoded'] = df_clean['precip_type'].apply(
            lambda x: 0 if str(x).lower() == 'rain' else (1 if str(x).lower() == 'snow' else 0)
        )
    else:
        df_clean['precip_type_encoded'] = 0  # Par défaut rain
    
    return df_clean

# Nettoyer les données avec les 8 colonnes
df_clean = clean_raw_data(df)
print(f"Données chargées: {len(df_clean)} lignes")
print(f"Colonnes disponibles: {list(df_clean.columns)}")
print(f"\nPremières 3 lignes:")
print(df_clean[['summary_encoded', 'precip_type_encoded', 'temperature', 'humidity', 
                'wind_speed', 'wind_bearing', 'visibility', 'pressure']].head(n=3))

@app.get("/")
def home():
    return {
        "message": "API Streaming Données Météo Complètes (8 features)", 
        "status": "active",
        "endpoints": [
            "/api/weather/raw-stream - Stream données complètes (3min/row)",
            "/api/weather/raw-batch/{n} - Batch de données"
        ],
        "features": "8 features : summary, precip_type, temperature, humidity, wind_speed, wind_bearing, visibility, pressure"
    }

@app.get("/api/weather/raw-stream")
def stream_raw_weather_data():
    """Stream les données complètes (8 features)"""
    def generate():
        for idx, row in df_clean.iterrows():
            # Créer un point de données avec TOUTES les 8 features
            data_point = {
                "id": int(idx),
                "timestamp": row['timestamp'].isoformat(),
                
                # Les 4 features pour modèle 1 (multi-label)
                "temperature": float(row['temperature']),
                "humidity": float(row['humidity']),
                "wind_speed": float(row['wind_speed']),
                "pressure": float(row['pressure']),
                
                # Les 4 features supplémentaires pour modèle 2 (température)
                "summary_encoded": int(row['summary_encoded']),      # Feature 1/8
                "precip_type_encoded": int(row['precip_type_encoded']), # Feature 2/8
                "wind_bearing": float(row['wind_bearing']),          # Feature 6/8
                "visibility": float(row['visibility']),              # Feature 7/8
                
                # Optionnel: données originales pour référence
                #"summary": str(row.get('summary', '')),
                #"precip_type": str(row.get('precip_type', '')),
                
                "source": "complete_weather_api"
            }
            
            yield json.dumps(data_point) + "\n"
            time.sleep(180)  # 3 minutes entre chaque ligne
    
    return StreamingResponse(
        generate(), 
        media_type="text/plain"
    )

@app.get("/api/weather/raw-batch/{batch_size}")
def get_raw_batch(batch_size: int = 10):
    """Retourne un batch de données complètes"""
    batch = df_clean.head(batch_size).to_dict(orient='records')
    
    # Convertir les timestamps en string pour JSON
    for item in batch:
        if isinstance(item['timestamp'], pd.Timestamp):
            item['timestamp'] = item['timestamp'].isoformat()
    
    return {
        "batch_size": batch_size,
        "total_available": len(df_clean),
        "features_count": 8,
        "features_list": [
            "summary_encoded",     # Encodé numérique
            "precip_type_encoded", # 0=rain, 1=snow
            "temperature",         # °C
            "humidity",            # 0-1
            "wind_speed",          # km/h
            "wind_bearing",        # degrés
            "visibility",          # km
            "pressure"             # millibars
        ],
        "data": batch
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)