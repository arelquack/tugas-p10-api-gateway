import { Kafka, Producer, Consumer, Admin, logLevel } from 'kafkajs';
import { v4 as uuid } from 'uuid';

export interface KafkaClientOptions {
  brokers: string[];
  clientId?: string;
  connectionTimeout?: number;
  requestTimeout?: number;
  retry?: {
    initialRetryTime?: number;
    retries?: number;
    maxRetryTime?: number;
    factor?: number;
  };
}

export interface ReplyContext {
  resolve: (value: any) => void;
  reject: (error: any) => void;
  timer: NodeJS.Timeout;
}

export class ResilientKafkaClient {
  private kafka: Kafka;
  private producer: Producer | null = null;
  private consumers: Map<string, Consumer> = new Map();
  private admin: Admin | null = null;
  private pendingReplies: Map<string, ReplyContext> = new Map();
  private replyConsumer: Consumer | null = null;
  private isShuttingDown = false;

  constructor(private options: KafkaClientOptions) {
    const clientId = options.clientId || `kafka-client-${uuid().slice(0, 8)}`;
    this.kafka = new Kafka({
      clientId,
      brokers: options.brokers,
      retry: {
        initialRetryTime: options.retry?.initialRetryTime ?? 100,
        retries: options.retry?.retries ?? 20,
        maxRetryTime: options.retry?.maxRetryTime ?? 30000,
        factor: options.retry?.factor ?? 2,
      },
      connectionTimeout: options.connectionTimeout ?? 10000,
      requestTimeout: options.requestTimeout ?? 30000,
      logLevel: logLevel.ERROR,
    });
  }

  async getProducer(): Promise<Producer> {
    if (this.isShuttingDown) {
      throw new Error('Kafka client is shutting down');
    }
    if (!this.producer) {
      this.producer = this.kafka.producer();
      await this.producer.connect();
    }
    return this.producer;
  }

  async getConsumer(groupId: string): Promise<Consumer> {
    if (this.isShuttingDown) {
      throw new Error('Kafka client is shutting down');
    }
    if (!this.consumers.has(groupId)) {
      const consumer = this.kafka.consumer({ groupId });
      await consumer.connect();
      this.consumers.set(groupId, consumer);
    }
    return this.consumers.get(groupId)!;
  }

  async getAdmin(): Promise<Admin> {
    if (this.isShuttingDown) {
      throw new Error('Kafka client is shutting down');
    }
    if (!this.admin) {
      this.admin = this.kafka.admin();
      await this.admin.connect();
    }
    return this.admin;
  }

  async healthCheck(): Promise<{ status: 'ok' | 'error'; details?: string }> {
    try {
      const admin = await this.getAdmin();
      await admin.describeCluster();
      return { status: 'ok' };
    } catch (err) {
      return { status: 'error', details: String(err) };
    }
  }

  // Reply pattern support for Saga
  async initReplyConsumer(replyTopic: string = 'loan.replies'): Promise<void> {
    if (this.replyConsumer) return;

    this.replyConsumer = this.kafka.consumer({ groupId: 'loan-saga-replies' });
    await this.replyConsumer.connect();
    await this.replyConsumer.subscribe({ topic: replyTopic, fromBeginning: false });
    
    await this.replyConsumer.run({
      eachMessage: async ({ message }) => {
        const correlationId = message.key?.toString();
        if (!correlationId) return;

        const ctx = this.pendingReplies.get(correlationId);
        if (ctx) {
          clearTimeout(ctx.timer);
          this.pendingReplies.delete(correlationId);
          try {
            const payload = JSON.parse(message.value!.toString());
            ctx.resolve(payload);
          } catch (err) {
            ctx.reject(err);
          }
        }
      },
    });
  }

  async sendWithReply<T = any>(
    topic: string,
    payload: any,
    options?: {
      replyTopic?: string;
      timeoutMs?: number;
      applicationId?: string;
    }
  ): Promise<T> {
    const replyTopic = options?.replyTopic || 'loan.replies';
    const timeoutMs = options?.timeoutMs || 30000;
    const applicationId = options?.applicationId || payload.applicationId || uuid();

    // Ensure reply consumer is initialized
    await this.initReplyConsumer(replyTopic);

    const producer = await this.getProducer();

    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingReplies.delete(applicationId);
        reject(new Error(`Timeout waiting for reply on ${replyTopic} for ${applicationId}`));
      }, timeoutMs);

      this.pendingReplies.set(applicationId, {
        resolve: (value: any) => {
          clearTimeout(timer);
          resolve(value);
        },
        reject: (error: any) => {
          clearTimeout(timer);
          reject(error);
        },
        timer,
      });

      producer
        .send({
          topic,
          messages: [
            {
              key: applicationId,
              value: JSON.stringify({ ...payload, applicationId }),
              headers: { 'reply-to': replyTopic },
            },
          ],
        })
        .catch((err) => {
          clearTimeout(timer);
          this.pendingReplies.delete(applicationId);
          reject(err);
        });
    });
  }

  // Wait for a reply without sending a new message (for saga pattern where services emit events)
  async waitForReply<T = any>(
    applicationId: string,
    options?: {
      replyTopic?: string;
      timeoutMs?: number;
    }
  ): Promise<T> {
    const replyTopic = options?.replyTopic || 'loan.replies';
    const timeoutMs = options?.timeoutMs || 30000;

    // Ensure reply consumer is initialized
    await this.initReplyConsumer(replyTopic);

    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingReplies.delete(applicationId);
        reject(new Error(`Timeout waiting for reply on ${replyTopic} for ${applicationId}`));
      }, timeoutMs);

      this.pendingReplies.set(applicationId, {
        resolve: (value: any) => {
          clearTimeout(timer);
          resolve(value);
        },
        reject: (error: any) => {
          clearTimeout(timer);
          reject(error);
        },
        timer,
      });
    });
  }

  async shutdown(): Promise<void> {
    this.isShuttingDown = true;

    // Reject all pending replies
    for (const [key, ctx] of this.pendingReplies.entries()) {
      clearTimeout(ctx.timer);
      ctx.reject(new Error('Kafka client shutting down'));
      this.pendingReplies.delete(key);
    }

    // Disconnect reply consumer
    if (this.replyConsumer) {
      await this.replyConsumer.disconnect();
      this.replyConsumer = null;
    }

    // Disconnect all consumers
    for (const [groupId, consumer] of this.consumers.entries()) {
      await consumer.disconnect();
      this.consumers.delete(groupId);
    }

    // Disconnect producer
    if (this.producer) {
      await this.producer.disconnect();
      this.producer = null;
    }

    // Disconnect admin
    if (this.admin) {
      await this.admin.disconnect();
      this.admin = null;
    }
  }
}

// Factory function for backward compatibility
export function createKafkaClient(brokers: string[], clientId?: string): Kafka {
  const client = new ResilientKafkaClient({ brokers, clientId });
  // Return the underlying Kafka instance for backward compatibility
  return (client as any).kafka;
}

// New factory function
export function createResilientKafkaClient(options: KafkaClientOptions): ResilientKafkaClient {
  return new ResilientKafkaClient(options);
}
