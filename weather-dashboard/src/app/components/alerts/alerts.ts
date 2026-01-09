import { Component, OnInit, ChangeDetectorRef } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterLink } from '@angular/router';
import { Weather, Alert } from '../../services/weather';

@Component({
  selector: 'app-alerts',
  standalone: true,
  imports: [CommonModule, RouterLink],
  templateUrl: './alerts.html',
  styleUrls: ['./alerts.css']
})
export class Alerts implements OnInit {
  alerts: Alert[] = [];
  loading = true;
  count = 0;

  constructor(
    private weatherService: Weather,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.loadAlerts();

    // Auto-refresh every 30 seconds
    setInterval(() => {
      this.loadAlerts();
    }, 30000);
  }

  loadAlerts(): void {
    this.weatherService.getAlerts().subscribe({
      next: (response) => {
        this.alerts = response.alerts;
        this.count = response.count;
        this.loading = false;
        this.cdr.markForCheck();        // <-- refresh
        console.log('✅ Alerts loaded:', response);
      },
      error: (err) => {
        console.error('❌ Error loading alerts:', err);
        this.loading = false;
        this.cdr.markForCheck();        // <-- refresh
      }
    });
  }

  getRiskClass(risk: string): string {
    switch (risk) {
      case 'high': return 'bg-red-500';
      case 'moderate': return 'bg-yellow-500';
      default: return 'bg-gray-500';
    }
  }

  getRiskTextClass(risk: string): string {
    switch (risk) {
      case 'high': return 'text-red-600';
      case 'moderate': return 'text-yellow-600';
      default: return 'text-gray-600';
    }
  }

  getRiskIcon(risk: string): string {
    switch (risk) {
      case 'high': return '🚨';
      case 'moderate': return '⚠️';
      default: return 'ℹ️';
    }
  }
}