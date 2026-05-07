import { Injectable, Logger, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { randomUUID } from 'crypto';
import {
  KAFKA_TOPICS,
  type ApplyLoanDto,
  type BlacklistResult,
  type CreditResult,
  type KycResult,
  type RiskResult,
} from '@loan-microservices/common';
import { loadServiceConfig } from '@loan-microservices/config';
import { createResilientKafkaClient, type ResilientKafkaClient } from '@loan-microservices/kafka';

@Injectable()
export class LoanSaga implements OnModuleInit, OnModuleDestroy {
  private logger = new Logger('LoanSaga');
  private readonly config = loadServiceConfig('loan-core');
  private kafkaClient!: ResilientKafkaClient;
  private readonly timeoutMs = 30000; // 30s timeout for all steps

  async onModuleInit() {
    this.kafkaClient = createResilientKafkaClient({
      ...this.config.kafka,
      clientId: 'loan-core-saga',
    });

    // Initialize the reply consumer for receiving responses
    await this.kafkaClient.initReplyConsumer(KAFKA_TOPICS.SAGA_REPLIES);
    this.logger.log(`LoanSaga initialized with reply consumer on ${KAFKA_TOPICS.SAGA_REPLIES}`);
  }

  async onModuleDestroy() {
    await this.kafkaClient?.shutdown();
  }

  async execute(applyLoanDto: ApplyLoanDto) {
    const applicationId = applyLoanDto.applicationId || randomUUID();
    this.logger.log(`Starting saga for ${applicationId}`);

    try {
      // STEP 1: emit loan.requested and wait for KYC reply
      const kyc = await this.kafkaClient.sendWithReply<KycResult>(
        KAFKA_TOPICS.LOAN_REQUESTED,
        { ...applyLoanDto, applicationId },
        { timeoutMs: this.timeoutMs, applicationId, replyTopic: KAFKA_TOPICS.SAGA_REPLIES }
      );
      this.logger.log(`KYC result for ${applicationId}: ${kyc.kycStatus}`);

      if (kyc.kycStatus !== 'PASSED') {
        await this.emitCompensation(applicationId, 'KYC_FAILED', kyc);
        return { applicationId, status: 'REJECTED', reason: 'KYC_FAILED' };
      }

      // STEP 2: Wait for Credit reply (credit service will reply after processing kyc.completed)
      // The KYC service already emitted to kyc.completed with reply-to header
      const credit = await this.kafkaClient.waitForReply<CreditResult>(
        applicationId,
        { timeoutMs: this.timeoutMs }
      );
      this.logger.log(`Credit result for ${applicationId}: score=${credit.score}`);

      if (credit.decision === 'FAIL') {
        await this.emitCompensation(applicationId, 'CREDIT_REJECT', credit);
        return { applicationId, status: 'REJECTED', reason: 'CREDIT_FAIL' };
      }

      // STEP 3: Wait for Risk reply
      const risk = await this.kafkaClient.waitForReply<RiskResult>(
        applicationId,
        { timeoutMs: this.timeoutMs }
      );
      this.logger.log(`Risk result for ${applicationId}: ${risk.risk}`);

      // STEP 4: Wait for Blacklist reply
      const blacklist = await this.kafkaClient.waitForReply<BlacklistResult>(
        applicationId,
        { timeoutMs: this.timeoutMs }
      );
      this.logger.log(`Blacklist result for ${applicationId}: blacklisted=${blacklist.blacklisted}`);

      if (blacklist.blacklisted) {
        await this.emitCompensation(applicationId, 'BLACKLISTED', blacklist);
        return { applicationId, status: 'REJECTED', reason: 'BLACKLISTED' };
      }

      // If all passed - approve loan
      const producer = await this.kafkaClient.getProducer();
      await producer.send({
        topic: KAFKA_TOPICS.LOAN_APPROVED,
        messages: [{ key: applicationId, value: JSON.stringify({ applicationId, approvedAt: new Date().toISOString() }) }],
      });
      await this.emitAudit(applicationId, 'loan.approved', {});

      this.logger.log(`Loan APPROVED for ${applicationId}`);
      return { applicationId, status: 'APPROVED' };
    } catch (err: any) {
      this.logger.error(`Saga error for ${applicationId}: ${err.message || err}`);
      await this.emitCompensation(applicationId, 'SAGA_ERROR', String(err));
      return { applicationId, status: 'ERROR', message: String(err) };
    }
  }

  private async emitCompensation(applicationId: string, reason: string, payload: any) {
    try {
      const producer = await this.kafkaClient.getProducer();
      await producer.send({
        topic: KAFKA_TOPICS.LOAN_CANCELLED,
        messages: [{ key: applicationId, value: JSON.stringify({ applicationId, reason, cancelledAt: new Date().toISOString() }) }],
      });
      await this.emitAudit(applicationId, 'loan.cancelled', payload);
    } catch (err) {
      this.logger.error(`Failed to emit compensation: ${err}`);
    }
  }

  private async emitAudit(applicationId: string, eventName: string, payload: any) {
    try {
      const producer = await this.kafkaClient.getProducer();
      await producer.send({
        topic: KAFKA_TOPICS.AUDIT_LOGGED,
        messages: [{ key: applicationId, value: JSON.stringify({ applicationId, eventName, payload, recordedAt: new Date().toISOString() }) }],
      });
    } catch (err) {
      this.logger.error(`Failed to emit audit: ${err}`);
    }
  }
}
