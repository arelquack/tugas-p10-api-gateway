import express, { type Request, type Response } from "express";
import bodyParser from "body-parser";
import cors from "cors";
import axios, { type AxiosInstance } from "axios";
import rateLimit from "express-rate-limit";
import { SERVICE_NAMES } from "@loan-microservices/common";
import { StructuredLogger } from "@loan-microservices/logger";
import { loadGatewayConfig } from "@loan-microservices/config";

type ServiceName =
  | "loanCore"
  | "kyc"
  | "credit"
  | "risk"
  | "blacklist"
  | "audit";

type ServiceHealth = {
  service: ServiceName;
  url: string | undefined;
  status: "up" | "down";
  response?: unknown;
  error?: string;
};

const logger = new StructuredLogger(SERVICE_NAMES.API_GATEWAY);

const gatewayConfig = loadGatewayConfig();
const PORT = Number(process.env.PORT || 3000);

const serviceUrls: Record<ServiceName, string[]> = gatewayConfig.services;
const serviceClients = new Map<ServiceName, AxiosInstance>();

for (const [serviceName, urls] of Object.entries(serviceUrls) as Array<
  [ServiceName, string[]]
>) {
  serviceClients.set(
    serviceName,
    axios.create({
      baseURL: urls[0],
      timeout: gatewayConfig.timeouts.default,
      validateStatus: () => true,
    }),
  );
}

const app = express();
app.use(cors());
app.use(bodyParser.json());

const apiLimiter = rateLimit({
  windowMs: 1 * 60 * 1000, // Waktu: 1 menit
  max: 3, // Maksimal 3 request per IP (sedikit, agar mudah diuji)
  message: { error: "Too many requests, please try again later." }
});
app.use("/api/", apiLimiter);

const log = (message: string, meta?: Record<string, unknown>) => {
  logger.info(message, meta);
};

function getServiceClient(serviceName: ServiceName): AxiosInstance {
  const client = serviceClients.get(serviceName);

  if (!client) {
    throw new Error(`Service ${serviceName} not configured`);
  }

  return client;
}

async function forward(
  serviceName: ServiceName,
  path: string,
  method: string,
  data?: unknown,
) {
  const client = getServiceClient(serviceName);
  return client.request({
    method,
    url: path,
    data,
    headers: {
      "X-Forwarded-By": "api-gateway",
    },
  });
}

async function checkServiceHealth(
  serviceName: ServiceName,
): Promise<ServiceHealth> {
  const client = getServiceClient(serviceName);

  try {
    const response = await client.get("/health", {
      timeout: gatewayConfig.timeouts.healthCheck,
    });

    return {
      service: serviceName,
      url: client.defaults.baseURL,
      status: response.status < 500 ? "up" : "down",
      response: response.data,
    };
  } catch (error) {
    return {
      service: serviceName,
      url: client.defaults.baseURL,
      status: "down",
      error: String(error),
    };
  }
}

app.get("/health", async (_req, res) => {
  try {
    const services = await Promise.all(
      (Object.keys(serviceUrls) as ServiceName[]).map((serviceName) =>
        checkServiceHealth(serviceName),
      ),
    );

    const hasDownServices = services.some(
      (service) => service.status === "down",
    );

    res.status(hasDownServices ? 503 : 200).json({
      status: hasDownServices ? "error" : "ok",
      service: SERVICE_NAMES.API_GATEWAY,
      timestamp: new Date().toISOString(),
      checks: { services },
    });
  } catch (error) {
    res.status(500).json({ status: "error", error: String(error) });
  }
});

app.get("/api/services", (_req, res) => {
  res.json({
    services: serviceUrls,
    timeouts: gatewayConfig.timeouts,
  });
});

app.get("/api/services/:serviceName/health", async (req, res) => {
  const serviceName = req.params.serviceName as ServiceName;

  if (!serviceClients.has(serviceName)) {
    return res.status(404).json({ error: "service not configured" });
  }

  try {
    const result = await checkServiceHealth(serviceName);
    res.status(result.status === "up" ? 200 : 503).json(result);
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

app.post("/api/loans/apply", async (req: Request, res: Response) => {
  try {
    log("Forwarding loan request", { target: serviceUrls.loanCore[0] });
    const response = await forward(
      "loanCore",
      "/loans/apply",
      "POST",
      req.body,
    );
    res.status(response.status).json(response.data);
  } catch (error) {
    log("Loan service error", { error: String(error) });
    res.status(500).json({ error: String(error) });
  }
});

app.get("/api/loans/health", async (_req, res) => {
  try {
    const response = await forward("loanCore", "/loans/health", "GET");
    res.status(response.status).json(response.data);
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

app.get("/api/audit/:id", async (req, res) => {
  try {
    const response = await forward(
      "audit",
      `/audit/${encodeURIComponent(req.params.id)}`,
      "GET",
    );

    if (response.status === 404) {
      return res.status(404).json({ error: "not found" });
    }

    res.status(response.status).json(response.data);
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

const server = app.listen(PORT, () => {
  logger.info("API Gateway started", {
    port: PORT,
    services: serviceUrls,
  });
});

server.on("error", (error) => {
  logger.error("Startup error", { error: String(error) });
  process.exit(1);
});

const shutdown = (signal: string) => {
  logger.info("Shutdown signal received", { signal });

  server.close(() => {
    logger.info("Server closed gracefully");
    process.exit(0);
  });

  setTimeout(() => {
    logger.warn("Force shutdown");
    process.exit(1);
  }, 5000);
};

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
