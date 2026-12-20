import { Service } from '@asenajs/asena/decorators';
import { Inject } from '@asenajs/asena/decorators/ioc';
import { AppKafka } from '../kafka/AppKafka';

@Service()
export class AuditService {
  @Inject(AppKafka)
  private kafka!: AppKafka;

  public async record(entry: string): Promise<void> {
    await this.kafka.sendMessage(AppKafka.AUDIT_TOPIC, [{ value: entry }]);
  }
}
