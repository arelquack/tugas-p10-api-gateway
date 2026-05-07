import type { HealthCheckItem } from '@loan-microservices/common';
import type { ResilientKafkaClient } from './kafka-client';

export async function checkKafkaHealth(kafkaClient: ResilientKafkaClient): Promise<HealthCheckItem> {
  try {
    const result = await kafkaClient.healthCheck();
    if (result.status === 'ok') {
      return {
        status: 'up',
        details: result.details || 'Kafka broker connected',
        timestamp: new Date().toISOString(),
      };
    } else {
      return {
        status: 'down',
        details: result.details || 'Kafka health check failed',
        timestamp: new Date().toISOString(),
      };
    }
  } catch (error) {
    return {
      status: 'down',
      details: `Kafka connection failed: ${String(error)}`,
      timestamp: new Date().toISOString(),
    };
  }
}
