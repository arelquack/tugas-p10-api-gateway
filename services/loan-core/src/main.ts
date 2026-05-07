import { NestFactory } from "@nestjs/core";
import { loadServiceConfig } from "@loan-microservices/config";
import { StructuredLogger } from "@loan-microservices/logger";
import { AppModule } from "./app.module";

const logger = new StructuredLogger("loan-core");

async function bootstrap() {
  const config = loadServiceConfig("loan-core");
  const app = await NestFactory.create(AppModule);
  app.enableShutdownHooks();
  await app.listen(config.port);
  logger.info(`${config.serviceName} running on ${config.port}`);
}
bootstrap().catch((err) => {
  logger.error("Loan core failed to start", {
    error: err instanceof Error ? err.message : String(err),
  });
  process.exit(1);
});
