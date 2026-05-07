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