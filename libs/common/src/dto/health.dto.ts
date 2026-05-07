export type HealthStatus = 'up' | 'down' | 'degraded';

export interface HealthCheckItem {
  status: HealthStatus;
  details?: string;
  timestamp?: string;
}

export interface HealthCheckResponse {
  status: HealthStatus;
  service: string;
  timestamp: string;
  checks: {
    kafka?: HealthCheckItem;
    database?: HealthCheckItem;
    http?: HealthCheckItem;
  };
  uptime?: number;
}
