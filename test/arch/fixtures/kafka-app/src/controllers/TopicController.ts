import { Controller } from '@asenajs/asena/decorators';
import { AppKafka } from '../kafka/AppKafka';

@Controller('/topics')
export class TopicController {
  public audit(): string {
    return AppKafka.AUDIT_TOPIC;
  }
}
