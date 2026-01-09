import { Component, OnInit, OnDestroy, ChangeDetectorRef } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterLink } from '@angular/router';
import { Weather, WeatherData } from '../../services/weather';
import { interval, Subscription } from 'rxjs';
import { switchMap } from 'rxjs/operators';

@Component({
  selector: 'app-dashboard',
  standalone: true,
  imports: [CommonModule, RouterLink],
  providers: [Weather],
  templateUrl: './dashboard.html',
  styleUrls: ['./dashboard.css']
})
export class Dashboard implements OnInit, OnDestroy {
  currentWeather: WeatherData | null = null;
  loading = true;
  error: string | null = null;
  private subscription?: Subscription;

  constructor(
    private weatherService: Weather,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.loadWeatherData();

    this.subscription = interval(10000)
      .pipe(switchMap(() => this.weatherService.getCurrentWeather()))
      .subscribe({
        next: (data) => {
          this.currentWeather = data;
          this.loading = false;
          this.error = null;
          this.cdr.markForCheck();        // <-- refresh
          console.log('✅ Weather data updated:', data);
        },
        error: (err) => {
          console.error('❌ Error:', err);
          this.error = 'Failed to fetch weather data';
          this.loading = false;
          this.cdr.markForCheck();        // <-- refresh
        }
      });
  }

  ngOnDestroy(): void {
    this.subscription?.unsubscribe();
  }

  loadWeatherData(): void {
    this.weatherService.getCurrentWeather().subscribe({
      next: (data) => {
        this.currentWeather = data;
        this.loading = false;
        this.error = null;
        this.cdr.markForCheck();        // <-- refresh
        console.log('✅ Initial data loaded:', data);
      },
      error: (err) => {
        console.error('❌ Error loading data:', err);
        this.error = 'Cannot connect to API. Make sure FastAPI is running on port 8001';
        this.loading = false;
        this.cdr.markForCheck();        // <-- refresh
      }
    });
  }

  getRiskColor(): string {
    if (!this.currentWeather) return 'bg-gray-500';
    const risk = this.currentWeather.risk_classification.risk_level;
    switch (risk) {
      case 'high': return 'bg-risk-high';
      case 'moderate': return 'bg-risk-moderate';
      default: return 'bg-risk-normal';
    }
  }

  getRiskTextColor(): string {
    if (!this.currentWeather) return 'text-gray-500';
    const risk = this.currentWeather.risk_classification.risk_level;
    switch (risk) {
      case 'high': return 'text-risk-high';
      case 'moderate': return 'text-risk-moderate';
      default: return 'text-risk-normal';
    }
  }

  getRiskIcon(): string {
    if (!this.currentWeather) return '❓';
    const risk = this.currentWeather.risk_classification.risk_level;
    switch (risk) {
      case 'high': return '🚨';
      case 'moderate': return '⚠️';
      default: return '✅';
    }
  }
}