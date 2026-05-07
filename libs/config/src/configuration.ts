export interface KafkaRetryConfig {
  initialRetryTime: number;
  retries: number;
  maxRetryTime: number;
  factor: number;
}

export interface KafkaConfig {
  brokers: string[];
  clientId: string;
  connectionTimeout: number;
  requestTimeout: number;
  retry: KafkaRetryConfig;
}

export interface DatabaseConfig {
  host: string;
  port: number;
  user: string;
  password: string;
  database: string;
}

export interface HealthCheckConfig {
  enabled: boolean;
  path: string;
  timeout: number;
}

export interface ServiceConfig {
  serviceName: string;
  port: number;
  kafka: KafkaConfig;
  database?: DatabaseConfig;
  healthCheck: HealthCheckConfig;
}

export interface GatewayConfig {
  services: {
    loanCore: string[];
    kyc: string[];
    credit: string[];
    risk: string[];
    blacklist: string[];
    audit: string[];
  };
  timeouts: {
    default: number;
    healthCheck: number;
  };
}

const DEFAULT_KAFKA_BROKERS = ["kafka:9092"];

function parseInteger(value: string | undefined, defaultValue: number): number {
  if (value === undefined || value.trim() === "") {
    return defaultValue;
  }

  const parsedValue = Number.parseInt(value, 10);
  return Number.isNaN(parsedValue) ? defaultValue : parsedValue;
}

function parseBoolean(
  value: string | undefined,
  defaultValue: boolean,
): boolean {
  if (value === undefined || value.trim() === "") {
    return defaultValue;
  }

  return ["1", "true", "yes", "on"].includes(value.trim().toLowerCase());
}

function parseList(
  value: string | undefined,
  defaultValues: string[],
): string[] {
  if (value === undefined || value.trim() === "") {
    return defaultValues;
  }

  return value
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
}

function createKafkaConfig(serviceName: string): KafkaConfig {
  const brokers = parseList(
    process.env.KAFKA_BROKERS ?? process.env.KAFKA_BROKER,
    DEFAULT_KAFKA_BROKERS,
  );
  const clientId = process.env.KAFKA_CLIENT_ID?.trim() || serviceName;

  return {
    brokers,
    clientId,
    connectionTimeout: parseInteger(
      process.env.KAFKA_CONNECTION_TIMEOUT,
      10000,
    ),
    requestTimeout: parseInteger(process.env.KAFKA_REQUEST_TIMEOUT, 30000),
    retry: {
      initialRetryTime: parseInteger(process.env.KAFKA_RETRY_INITIAL, 100),
      retries: parseInteger(process.env.KAFKA_RETRY_COUNT, 20),
      maxRetryTime: parseInteger(process.env.KAFKA_RETRY_MAX, 30000),
      factor: parseInteger(process.env.KAFKA_RETRY_FACTOR, 2),
    },
  };
}

function createHealthCheckConfig(): HealthCheckConfig {
  return {
    enabled: parseBoolean(process.env.HEALTH_CHECK_ENABLED, true),
    path: process.env.HEALTH_CHECK_PATH?.trim() || "/health",
    timeout: parseInteger(process.env.HEALTH_CHECK_TIMEOUT, 2000),
  };
}

export function loadServiceConfig(serviceName: string): ServiceConfig {
  return {
    serviceName,
    port: parseInteger(process.env.PORT ?? process.env.SERVICE_PORT, 3000),
    kafka: createKafkaConfig(serviceName),
    healthCheck: createHealthCheckConfig(),
  };
}

export function loadPostgresConfig(
  prefix: string,
  defaults: DatabaseConfig,
): DatabaseConfig {
  return {
    host: process.env[`${prefix}HOST`] || defaults.host,
    port: parseInteger(process.env[`${prefix}PORT`], defaults.port),
    user: process.env[`${prefix}USER`] || defaults.user,
    password: process.env[`${prefix}PASSWORD`] || defaults.password,
    database: process.env[`${prefix}DB`] || defaults.database,
  };
}

function loadGatewayServiceUrls(): GatewayConfig["services"] {
  return {
    loanCore: parseList(process.env.SERVICES_LOAN_CORE, [
      "http://loan-core:3000",
    ]),
    kyc: parseList(process.env.SERVICES_KYC, ["http://kyc:3000"]),
    credit: parseList(process.env.SERVICES_CREDIT, ["http://credit:3000"]),
    risk: parseList(process.env.SERVICES_RISK, ["http://risk:3000"]),
    blacklist: parseList(process.env.SERVICES_BLACKLIST, [
      "http://blacklist:3000",
    ]),
    audit: parseList(process.env.SERVICES_AUDIT, ["http://audit:3010"]),
  };
}

export function loadGatewayConfig(): GatewayConfig {
  return {
    services: loadGatewayServiceUrls(),
    timeouts: {
      default: parseInteger(process.env.GATEWAY_TIMEOUT, 30000),
      healthCheck: parseInteger(process.env.GATEWAY_HEALTHCHECK_TIMEOUT, 2000),
    },
  };
}

/**
 * Check PostgreSQL database connectivity
 */
export async function checkDatabaseHealth(
  config: DatabaseConfig,
): Promise<{ status: "up" | "down"; details: string }> {
  try {
    // Dynamic import to avoid requiring pg in services that don't use it
    const { Client } = await import("pg");
    const client = new Client({
      host: config.host,
      port: config.port,
      user: config.user,
      password: config.password,
      database: config.database,
      connectionTimeoutMillis: 3000,
    });
    await client.connect();
    await client.query("SELECT 1");
    await client.end();
    return {
      status: "up",
      details: `Connected to ${config.host}:${config.port}/${config.database}`,
    };
  } catch (error) {
    return {
      status: "down",
      details: `Database connection failed: ${String(error)}`,
    };
  }
}
