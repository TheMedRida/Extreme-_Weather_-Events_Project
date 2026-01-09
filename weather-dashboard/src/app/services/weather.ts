import { Injectable } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable } from 'rxjs';

// ============================================
// INTERFACES (matching your Python API)
// ============================================
export interface WeatherData {
  processing_timestamp: string;
  source_timestamp: string;
  spark_processing_time: string;
  source_id: number;
  current_temperature: number;
  current_humidity: number;
  current_wind_speed: number;
  current_pressure: number;
  model1_predictions: {
    heat_probability: number;
    cold_probability: number;
    windy_probability: number;
    heat_event: boolean;
    cold_event: boolean;
    windy_event: boolean;
  };
  model2_predictions: {
    predicted_temperature: number;
    model_confidence: number;
    features_used: string;
  };
  needs_risk_assessment: boolean;
  risk_classification: {
    risk_level: string;
    risk_numeric: number;
    risk_description: string;
    detected_events: {
      heat: boolean;
      cold: boolean;
      windy: boolean;
      low_pressure: boolean;
    };
  };
}

export interface Alert {
  id: number;
  timestamp: string;
  temperature: number;
  risk: string;
  description: string;
}

export interface HistoryResponse {
  count: number;
  data: WeatherData[];
}

export interface AlertsResponse {
  count: number;
  alerts: Alert[];
}

@Injectable({
  providedIn: 'root'
})
export class Weather {
  private apiUrl = 'http://localhost:8001';

  constructor(private http: HttpClient) { }

  // Get current weather data
  getCurrentWeather(): Observable<WeatherData> {
    return this.http.get<WeatherData>(`${this.apiUrl}/current`);
  }

  // Get historical data
  getHistory(limit: number = 10): Observable<HistoryResponse> {
    return this.http.get<HistoryResponse>(`${this.apiUrl}/history?limit=${limit}`);
  }

  // Get alerts
  getAlerts(): Observable<AlertsResponse> {
    return this.http.get<AlertsResponse>(`${this.apiUrl}/alerts`);
  }
}