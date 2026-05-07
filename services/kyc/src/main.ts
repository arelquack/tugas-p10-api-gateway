import { loadServiceConfig } from "@loan-microservices/config";
import {
  KAFKA_HEADERS,
  KAFKA_TOPICS,
  SERVICE_NAMES,
  type ApplyLoanDto,
  type KycResult,
  type HealthCheckResponse,
} from "@loan-microservices/common";
import {
  createResilientKafkaClient,
  checkKafkaHealth,
} from "@loan-microservices/kafka";
import { StructuredLogger } from "@loan-microservices/logger";
import express from "express";

const logger = new StructuredLogger(SERVICE_NAMES.KYC);

const config = loadServiceConfig("kyc");
const kafkaClient = createResilientKafkaClient({
  ...config.kafka,
  clientId: "kyc-service",
});

const startTime = Date.now();

async function bootstrap() {
  const consumer = await kafkaClient.getConsumer("kyc-group");
  const producer = await kafkaClient.getProducer();

  await consumer.subscribe({
    topic: KAFKA_TOPICS.LOAN_REQUESTED,
    fromBeginning: false,
  });
  console.log("KYC service subscribed to", KAFKA_TOPICS.LOAN_REQUESTED);

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const payload = JSON.parse(message.value.toString()) as ApplyLoanDto;
      const replyTo = message.headers?.[KAFKA_HEADERS.REPLY_TO]?.toString();
      logger.info("KYC received", {
        topic: KAFKA_TOPICS.LOAN_REQUESTED,
        applicationId: payload.applicationId,
      });

      try {
        const applicationId = payload.applicationId;
        if (!applicationId) {
          throw new Error("Missing applicationId");
        }

        // fake KYC logic (replace with real KYC)
        const result: KycResult = {
          applicationId,
          userId: payload.userId,
          kycStatus: "PASSED",
          checkedAt: new Date().toISOString(),
        };

        // Send reply if reply-to header is present (saga pattern)
        if (replyTo) {
          await producer.send({
            topic: replyTo,
            messages: [{ key: applicationId, value: JSON.stringify(result) }],
          });
        }

        // Also emit to next topic for downstream services, passing reply-to header
        await producer.send({
          topic: KAFKA_TOPICS.KYC_COMPLETED,
          messages: [
            {
              key: applicationId,
              value: JSON.stringify(result),
              headers: replyTo ? { [KAFKA_HEADERS.REPLY_TO]: replyTo } : {},
            },
          ],
        });

        logger.info("KYC emitted", {
          topic: KAFKA_TOPICS.KYC_COMPLETED,
          applicationId,
        });
      } catch (err) {
        logger.error("KYC processing error", {
          error: err instanceof Error ? err.message : String(err),
          applicationId: payload.applicationId,
        });

        // Send to Dead Letter Queue (DLQ)
        try {
          await producer.send({
            topic: `${KAFKA_TOPICS.KYC_COMPLETED}.dlq`,
            messages: [
              {
                key: payload.applicationId,
                value: JSON.stringify(payload),
                headers: {
                  error: String(err),
                  originalTopic: KAFKA_TOPICS.LOAN_REQUESTED,
                },
              },
            ],
          });
          logger.warn("Message sent to DLQ", {
            topic: `${KAFKA_TOPICS.KYC_COMPLETED}.dlq`,
            applicationId: payload.applicationId,
          });
        } catch (dlqErr) {
          logger.error("Failed to send message to DLQ", {
            error: dlqErr instanceof Error ? dlqErr.message : String(dlqErr),
          });
        }

        // Send error reply if reply-to header is present
        if (replyTo) {
          await producer.send({
            topic: replyTo,
            messages: [
              {
                key: payload.applicationId,
                value: JSON.stringify({
                  error: String(err),
                  applicationId: payload.applicationId,
                }),
              },
            ],
          });
        }
      }
    },
  });

  // Graceful shutdown
  process.on("SIGTERM", async () => {
    logger.info("SIGTERM received, shutting down gracefully");
    await kafkaClient.shutdown();
    logger.info("KYC service shut down complete");
    process.exit(0);
  });

  process.on("SIGINT", async () => {
    logger.info("SIGINT received, shutting down gracefully");
    await kafkaClient.shutdown();
    logger.info("KYC service shut down complete");
    process.exit(0);
  });
}

function startHttpServer() {
  const app = express();
  const port = Number(process.env.PORT || config.port || 3000);

  app.get("/health", async (_req, res) => {
    const kafkaHealth = await checkKafkaHealth(kafkaClient);
    const health: HealthCheckResponse = {
      status: kafkaHealth.status === "up" ? "up" : "down",
      service: SERVICE_NAMES.KYC,
      timestamp: new Date().toISOString(),
      checks: { kafka: kafkaHealth },
      uptime: Date.now() - startTime,
    };
    logger.debug("Health check requested", { status: health.status });
    res.status(kafkaHealth.status === "up" ? 200 : 503).json(health);
  });

  app.listen(port, () => {
    logger.info(`${SERVICE_NAMES.KYC} HTTP server listening on ${port}`);
  });
}

Promise.all([bootstrap(), startHttpServer()]).catch(async (err) => {
  logger.error("KYC service failed", {
    error: err instanceof Error ? err.message : String(err),
  });
  await kafkaClient.shutdown();
  process.exit(1);
});
