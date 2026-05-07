import { Module } from '@nestjs/common';
import { LoanModule } from './loan/loan.module';
import { HealthModule } from './health/health.module';
import { TypeOrmModule } from '@nestjs/typeorm';
import { loadPostgresConfig } from '@loan-microservices/config';

const databaseConfig = loadPostgresConfig('PG_LOAN_', {
  host: 'pg_loan_core',
  port: 5432,
  user: 'loan',
  password: 'loanpass',
  database: 'loan_core',
});

@Module({
  imports: [
    LoanModule,
    HealthModule,
    TypeOrmModule.forRoot({
      type: 'postgres',
      host: databaseConfig.host,
      port: databaseConfig.port,
      username: databaseConfig.user,
      password: databaseConfig.password,
      database: databaseConfig.database,
      entities: [__dirname + '/**/*.entity{.ts,.js}'],
      synchronize: true,
    }),
  ],
})
export class AppModule {}
