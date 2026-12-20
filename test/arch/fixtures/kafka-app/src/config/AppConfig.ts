import { Config } from '@asenajs/asena/decorators';
import { Inject } from '@asenajs/asena/decorators/ioc';
import { KafkaMicroserviceTransport } from '../../../../../../lib/microservice';
import { AppKafka } from '../kafka/AppKafka';

@Config()
export class AppConfig {
  @Inject(AppKafka)
  private kafka!: AppKafka;

  public transport() {
    return { microservice: new KafkaMicroserviceTransport(this.kafka, { serviceName: 'order-service' }) };
  }
}
