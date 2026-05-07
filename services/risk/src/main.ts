import { loadServiceConfig } from "@loan-microservices/config";
import {
  KAFKA_HEADERS,
  KAFKA_TOPICS,
  SERVICE_NAMES,
  type CreditResult,
  type RiskResult,
  type HealthCheckResponse,
} from "@loan-microservices/common";
import {
  createResilientKafkaClient,
  checkKafkaHealth,
} from "@loan-microservices/kafka";
import { StructuredLogger } from "@loan-microservices/logger";
import express from "express";

const logger = new StructuredLogger(SERVICE_NAMES.RISK);

const config = loadServiceConfig("risk");
const kafkaClient = createResilientKafkaClient({
  ...config.kafka,
  clientId: "risk-service",
});

const startTime = Date.now();

async function bootstrap() {
  const consumer = await kafkaClient.getConsumer("risk-group");
  const producer = await kafkaClient.getProducer();

  await consumer.subscribe({
    topic: KAFKA_TOPICS.CREDIT_CHECKED,
    fromBeginning: false,
  });
  console.log("Risk service subscribed to", KAFKA_TOPICS.CREDIT_CHECKED);

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const payload = JSON.parse(message.value.toString()) as CreditResult;
      const replyTo = message.headers?.[KAFKA_HEADERS.REPLY_TO]?.toString();
      logger.info("Risk received", {
        topic: KAFKA_TOPICS.CREDIT_CHECKED,
        applicationId: payload.applicationId,
      });

      try {
        const applicationId = payload.applicationId;
        if (!applicationId) {
          throw new Error("Missing applicationId");
        }

        // simple risk rule based on score
        let risk: "LOW" | "MEDIUM" | "HIGH" = "LOW";
        if (payload.score < 600) risk = "HIGH";
        else if (payload.score < 700) risk = "MEDIUM";

        const result: RiskResult = {
          applicationId,
          userId: payload.userId,
          risk,
          details: { score: payload.score },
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
          topic: KAFKA_TOPICS.RISK_CHECKED,
          messages: [
            {
              key: applicationId,
              value: JSON.stringify(result),
              headers: replyTo ? { [KAFKA_HEADERS.REPLY_TO]: replyTo } : {},
            },
          ],
        });

        logger.info("Risk emitted", {
          topic: KAFKA_TOPICS.RISK_CHECKED,
          applicationId,
          risk,
        });
      } catch (err) {
        logger.error("Risk processing error", {
          error: err instanceof Error ? err.message : String(err),
          applicationId: payload.applicationId,
        });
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
    logger.info("Risk service shut down complete");
    process.exit(0);
  });

  process.on("SIGINT", async () => {
    logger.info("SIGINT received, shutting down gracefully");
    await kafkaClient.shutdown();
    logger.info("Risk service shut down complete");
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
      service: SERVICE_NAMES.RISK,
      timestamp: new Date().toISOString(),
      checks: { kafka: kafkaHealth },
      uptime: Date.now() - startTime,
    };
    logger.debug("Health check requested", { status: health.status });
    res.status(kafkaHealth.status === "up" ? 200 : 503).json(health);
  });

  app.listen(port, () => {
    logger.info(`${SERVICE_NAMES.RISK} HTTP server listening on ${port}`);
  });
}

Promise.all([bootstrap(), startHttpServer()]).catch(async (err) => {
  logger.error("Risk service failed", {
    error: err instanceof Error ? err.message : String(err),
  });
  await kafkaClient.shutdown();
  process.exit(1);
});
