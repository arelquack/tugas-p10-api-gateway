export const SERVICE_NAMES = {
  API_GATEWAY: 'api-gateway',
  LOAN_CORE: 'loan-core',
  KYC: 'kyc',
  CREDIT: 'credit',
  RISK: 'risk',
  BLACKLIST: 'blacklist',
  AUDIT: 'audit',
} as const;

export type ServiceName = (typeof SERVICE_NAMES)[keyof typeof SERVICE_NAMES];