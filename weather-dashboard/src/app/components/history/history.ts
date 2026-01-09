import { Component, OnInit, ChangeDetectorRef } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterLink } from '@angular/router';
import { Weather, WeatherData } from '../../services/weather';

@Component({
  selector: 'app-history',
  standalone: true,
  imports: [CommonModule, RouterLink],
  templateUrl: './history.html',
  styleUrls: ['./history.css']
})
export class History implements OnInit {
  historyData: WeatherData[] = [];
  loading = true;
  count = 0;
  limit = 20;

  constructor(
    private weatherService: Weather,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.loadHistory();
  }

  loadHistory(): void {
    this.weatherService.getHistory(this.limit).subscribe({
      next: (response) => {
        this.historyData = response.data;
        this.count = response.count;
        this.loading = false;
        this.cdr.markForCheck();        // <-- refresh
        console.log('✅ History loaded:', response);
      },
      error: (err) => {
        console.error('❌ Error loading history:', err);
        this.loading = false;
        this.cdr.markForCheck();        // <-- refresh
      }
    });
  }

  loadMore(): void {
    this.limit += 10;
    this.loadHistory();
  }

  getRiskClass(riskLevel: string): string {
    switch (riskLevel) {
      case 'high': return 'bg-red-100 border-red-400 text-red-700';
      case 'moderate': return 'bg-yellow-100 border-yellow-400 text-yellow-700';
      default: return 'bg-green-100 border-green-400 text-green-700';
    }
  }

  getAverageTemp(): number {
    if (this.historyData.length === 0) return 0;
    const sum = this.historyData.reduce((acc, data) => acc + data.current_temperature, 0);
    return sum / this.historyData.length;
  }
}