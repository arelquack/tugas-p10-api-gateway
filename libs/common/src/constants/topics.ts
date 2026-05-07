export const KAFKA_TOPICS = {
  LOAN_REQUESTED: 'loan.requested',
  KYC_COMPLETED: 'kyc.completed',
  CREDIT_CHECKED: 'credit.checked',
  RISK_CHECKED: 'risk.checked',
  BLACKLIST_CHECKED: 'blacklist.checked',
  LOAN_APPROVED: 'loan.approved',
  LOAN_REJECTED: 'loan.rejected',
  LOAN_CANCELLED: 'loan.cancelled',
  AUDIT_LOGGED: 'audit.logged',
  SAGA_REPLIES: 'loan.replies',
} as const;

export type KafkaTopic = (typeof KAFKA_TOPICS)[keyof typeof KAFKA_TOPICS];

export const KAFKA_HEADERS = {
  REPLY_TO: 'reply-to',
  FORWARDED_BY: 'X-Forwarded-By',
} as const;