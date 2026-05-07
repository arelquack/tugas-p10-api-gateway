import { Body, Controller, Get, Post } from '@nestjs/common';
import { SERVICE_NAMES, type ApplyLoanDto } from '@loan-microservices/common';
import { LoanSaga } from './loan.saga';

@Controller('loans')
export class LoanController {
  constructor(private readonly saga: LoanSaga) {}

  @Post('apply')
  async apply(@Body() dto: ApplyLoanDto) {
    return this.saga.execute(dto);
  }

  @Get('health')
  health() {
    return { status: 'ok', service: SERVICE_NAMES.LOAN_CORE };
  }
}
