import { Controller } from '@asenajs/asena/decorators';
import { Inject } from '@asenajs/asena/decorators/ioc';
import { AppKafka } from '../kafka/AppKafka';

@Controller('/status')
export class StatusController {
  @Inject(AppKafka)
  private kafka!: AppKafka;

  public async ping(): Promise<boolean> {
    return this.kafka.testConnection();
  }
}
