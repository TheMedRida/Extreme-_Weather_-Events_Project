import { Routes } from '@angular/router';
import { Dashboard} from './components/dashboard/dashboard';
import { Alerts } from './components/alerts/alerts';
import { History } from './components/history/history';

export const routes: Routes = [
  { path: '', component: Dashboard },
  { path: 'alerts', component: Alerts },
  { path: 'history', component: History },
  { path: '**', redirectTo: '' }
];