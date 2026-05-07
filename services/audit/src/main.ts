import { loadServiceConfig } from "@loan-microservices/config";
import {
  KAFKA_TOPICS,
  SERVICE_NAMES,
  type AuditEvent,
  type HealthCheckResponse,
} from "@loan-microservices/common";
import {
  createResilientKafkaClient,
  checkKafkaHealth,
} from "@loan-microservices/kafka";
import { StructuredLogger } from "@loan-microservices/logger";
import * as fs from "fs";
import * as path from "path";
import express from "express";

const logger = new StructuredLogger(SERVICE_NAMES.AUDIT);

const AUDIT_DIR = process.env.AUDIT_DIR || "/app/audit_logs";
if (!fs.existsSync(AUDIT_DIR)) fs.mkdirSync(AUDIT_DIR, { recursive: true });

const config = loadServiceConfig("audit");
const kafkaClient = createResilientKafkaClient({
  ...config.kafka,
  clientId: "audit-service",
});

const startTime = Date.now();

async function startKafkaConsumer() {
  const consumer = await kafkaClient.getConsumer("audit-group");
  await consumer.subscribe({
    topic: KAFKA_TOPICS.AUDIT_LOGGED,
    fromBeginning: false,
  });
  console.log("Audit service subscribed to", KAFKA_TOPICS.AUDIT_LOGGED);

  await consumer.run({
    eachMessage: async ({ message }: any) => {
      try {
        if (!message.value) return;
        const payload = JSON.parse(message.value.toString()) as AuditEvent;
        logger.info("Audit event received", {
          applicationId: payload.applicationId,
          event: payload,
        });
        const file = path.join(
          AUDIT_DIR,
          `${payload.applicationId || "general"}.log`,
        );
        fs.appendFileSync(file, JSON.stringify(payload) + "\n");
      } catch (err) {
        logger.error("Audit processing error", {
          error: err instanceof Error ? err.message : String(err),
        });
      }
    },
  });
}

function startHttpServer() {
  const app = express();
  app.get("/audit/:id", (req, res) => {
    const id = req.params.id;
    const file = path.join(AUDIT_DIR, `${id}.log`);
    if (!fs.existsSync(file)) {
      return res.status(404).json({ error: "not found" });
    }
    const lines = fs
      .readFileSync(file, "utf8")
      .trim()
      .split("\n")
      .map((l) => JSON.parse(l));
    res.json(lines);
  });
  app.get("/health", async (_req, res) => {
    const kafkaHealth = await checkKafkaHealth(kafkaClient);
    const health: HealthCheckResponse = {
      status: kafkaHealth.status === "up" ? "up" : "down",
      service: SERVICE_NAMES.AUDIT,
      timestamp: new Date().toISOString(),
      checks: { kafka: kafkaHealth },
      uptime: Date.now() - startTime,
    };
    logger.debug("Health check requested", { status: health.status });
    res.status(kafkaHealth.status === "up" ? 200 : 503).json(health);
  });
  const port = Number(
    process.env.PORT || process.env.AUDIT_HTTP_PORT || config.port || 3010,
  );
  app.listen(port, () => console.log("Audit HTTP server listening on", port));
}

async function bootstrap() {
  logger.info("Audit service starting...");
  startHttpServer();
  await startKafkaConsumer();
  logger.info("Audit service started successfully");

  // Graceful shutdown
  process.on("SIGTERM", async () => {
    logger.info("SIGTERM received, shutting down gracefully");
    await kafkaClient.shutdown();
    logger.info("Audit service shut down complete");
    process.exit(0);
  });

  process.on("SIGINT", async () => {
    logger.info("SIGINT received, shutting down gracefully");
    await kafkaClient.shutdown();
    logger.info("Audit service shut down complete");
    process.exit(0);
  });
}

bootstrap().catch(async (err) => {
  logger.error("Audit service failed to start", {
    error: err instanceof Error ? err.message : String(err),
  });
  await kafkaClient.shutdown();
  process.exit(1);
});
