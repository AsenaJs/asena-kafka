import { AsenaKafkaService } from '../../../../../../lib/AsenaKafkaService';
import { Kafka } from '../../../../../../lib/decorators';

@Kafka({ config: { brokers: ['localhost:9092'] }, name: 'AppKafka' })
export class AppKafka extends AsenaKafkaService {
  public static readonly AUDIT_TOPIC = 'audit.log';
}
