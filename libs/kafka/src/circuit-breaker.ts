import CircuitBreaker from "opossum";

export interface CircuitBreakerOptions {
  timeout?: number;
  errorThresholdPercentage?: number;
  resetTimeout?: number;
}

export function createCircuitBreaker<T extends any[], R>(
  fn: (...args: T) => Promise<R>,
  options: CircuitBreakerOptions = {},
): CircuitBreaker<T, R> {
  const breaker = new CircuitBreaker(fn, {
    timeout: options.timeout ?? 3000,
    errorThresholdPercentage: options.errorThresholdPercentage ?? 50,
    resetTimeout: options.resetTimeout ?? 30000,
  });

  breaker.on("open", () => {
    console.warn("Circuit breaker opened");
  });

  breaker.on("halfOpen", () => {
    console.info("Circuit breaker half-opened");
  });

  breaker.on("close", () => {
    console.info("Circuit breaker closed");
  });

  return breaker;
}
