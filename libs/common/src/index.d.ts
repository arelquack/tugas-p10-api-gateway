export declare const SERVICE_NAMES: {
  readonly API_GATEWAY: 'api-gateway';
  readonly LOAN_CORE: 'loan-core';
  readonly KYC: 'kyc';
  readonly CREDIT: 'credit';
  readonly RISK: 'risk';
  readonly BLACKLIST: 'blacklist';
  readonly AUDIT: 'audit';
};

export type ServiceName = (typeof SERVICE_NAMES)[keyof typeof SERVICE_NAMES];

export declare const KAFKA_TOPICS: {
  readonly LOAN_REQUESTED: 'loan.requested';
  readonly KYC_COMPLETED: 'kyc.completed';
  readonly CREDIT_CHECKED: 'credit.checked';
  readonly RISK_CHECKED: 'risk.checked';
  readonly BLACKLIST_CHECKED: 'blacklist.checked';
  readonly LOAN_APPROVED: 'loan.approved';
  readonly LOAN_REJECTED: 'loan.rejected';
  readonly LOAN_CANCELLED: 'loan.cancelled';
  readonly AUDIT_LOGGED: 'audit.logged';
  readonly SAGA_REPLIES: 'loan.replies';
};

export type KafkaTopic = (typeof KAFKA_TOPICS)[keyof typeof KAFKA_TOPICS];

export declare const KAFKA_HEADERS: {
  readonly REPLY_TO: 'reply-to';
  readonly FORWARDED_BY: 'X-Forwarded-By';
};

export interface ApplyLoanDto {
  applicationId?: string;
  userId: string;
  amount: number;
  term?: number;
  purpose?: string;
  product?: string;
  type?: string;
}

export type LoanApplicationStatus = 'PENDING' | 'APPROVED' | 'REJECTED';

export interface LoanApplication extends ApplyLoanDto {
  applicationId: string;
  status: LoanApplicationStatus;
  createdAt: string;
}

export interface KycResult {
  applicationId: string;
  userId: string;
  kycStatus: 'PASSED' | 'FAILED';
  checkedAt: string;
}

export interface CreditResult {
  applicationId: string;
  userId: string;
  score: number;
  decision: 'PASS' | 'FAIL' | 'REVIEW';
  checkedAt: string;
}

export interface RiskResult {
  applicationId: string;
  userId: string;
  risk: 'LOW' | 'MEDIUM' | 'HIGH';
  details: {
    score: number;
  };
  checkedAt: string;
}

export interface BlacklistResult {
  applicationId: string;
  userId: string;
  blacklisted: boolean;
  reason?: string;
  checkedAt: string;
}

export interface AuditEvent {
  applicationId: string;
  eventName: string;
  payload: unknown;
  recordedAt: string;
}
