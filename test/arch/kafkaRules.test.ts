import { describe, expect, test } from 'bun:test';
import { loadArchProject, presets } from '@asenajs/asena/arch';
import type { ArchProject } from '@asenajs/asena/arch';
import {
  Component,
  Config,
  Controller,
  MessageController,
  Middleware,
  Schedule,
  Service,
  WebSocket,
} from '@asenajs/asena/decorators';
import { Implements, Inject, Strategy } from '@asenajs/asena/decorators/ioc';
import { kafkaRules, kafkaServicesInjectedOnlyIntoServices } from '../../lib/arch';
import { AsenaKafkaService } from '../../lib/AsenaKafkaService';
import { Kafka } from '../../lib/decorators';

const CONFIG = { brokers: ['localhost:9092'] };

@Kafka({ config: CONFIG, name: 'AppKafka' })
class AppKafka extends AsenaKafkaService {}

@Kafka({ config: CONFIG, name: 'EventsKafka' })
class EventBus extends AsenaKafkaService {}

@Service('AuditService')
class AuditService {
  @Inject(AppKafka)
  public kafka!: AppKafka;
}

@Service('Reporter')
class Reporter {
  @Inject('EventsKafka')
  public events!: EventBus;

  @Inject(AppKafka)
  public logs!: AppKafka;
}

@Config('AppConfig')
class AppConfig {
  @Inject(AppKafka)
  public kafka!: AppKafka;
}

@Controller({ path: '/orders', name: 'OrderController' })
class OrderController {
  @Inject(AppKafka)
  public kafka!: AppKafka;

  @Inject(AuditService)
  public audit!: AuditService;
}

@Controller({ path: '/audit', name: 'AuditController' })
class AuditController {
  @Inject(AuditService)
  public audit!: AuditService;
}

@MessageController({ name: 'OrderListener' })
class OrderListener {
  @Inject('EventsKafka')
  public events!: EventBus;
}

@WebSocket({ path: '/live', name: 'LiveSocket' })
class LiveSocket {
  @Inject(AppKafka)
  public kafka!: AppKafka;
}

@Schedule({ cron: '* * * * *', name: 'Heartbeat' })
class Heartbeat {
  @Inject(AppKafka)
  public kafka!: AppKafka;
}

@Middleware({ name: 'AuditMiddleware' })
class AuditMiddleware {
  @Inject(AppKafka)
  public kafka!: AppKafka;

  public async handle(_context: unknown, next: () => Promise<void>) {
    await next();
  }
}

@Component('KafkaPublisher')
class KafkaPublisher {
  @Inject(AppKafka)
  public kafka!: AppKafka;
}

@Controller({ path: '/publish', name: 'PublishController' })
class PublishController {
  @Inject(KafkaPublisher)
  public publisher!: KafkaPublisher;
}

@Implements('EventBroker')
@Kafka({ config: CONFIG, name: 'BrokerKafka' })
class BrokerKafka extends AsenaKafkaService {}

@Controller({ path: '/broadcast', name: 'BroadcastController' })
class BroadcastController {
  @Strategy('EventBroker')
  public brokers!: BrokerKafka[];
}

@Service('UserService')
class UserService {}

@Controller({ path: '/users', name: 'UserController' })
class UserController {
  @Inject(UserService)
  public users!: UserService;
}

const load = (components: (new (...args: any[]) => unknown)[]): Promise<ArchProject> => loadArchProject({ components });

describe('kafkaServicesInjectedOnlyIntoServices', () => {
  test('a controller injecting a @Kafka service is reported with its field and the fix, because Kafka calls belong in the service layer', async () => {
    const app = await load([AppKafka, AuditService, OrderController]);

    const violations = kafkaServicesInjectedOnlyIntoServices(app).check();

    expect(violations.map((v) => [v.subject, v.message])).toEqual([
      [
        'OrderController',
        'OrderController injects the Kafka service AppKafka (field kafka); move the Kafka call into a @Service or @Component and inject that instead',
      ],
    ]);
    expect(violations[0].rule).toContain(
      'Kafka services are injected only into @Service, @Component and @Config classes',
    );
    expect(() => app.verify([kafkaServicesInjectedOnlyIntoServices(app)])).toThrow(
      'producing and consuming Kafka messages belongs in the service layer',
    );
  });

  test('every non-service entry point is held to the same layer: message controllers, websockets, schedules and middlewares', async () => {
    const app = await load([AppKafka, EventBus, OrderListener, LiveSocket, Heartbeat, AuditMiddleware]);

    const violations = kafkaServicesInjectedOnlyIntoServices(app).check();

    expect(violations.map((v) => [v.subject, v.message.split(';')[0]])).toEqual([
      ['AuditMiddleware', 'AuditMiddleware injects the Kafka service AppKafka (field kafka)'],
      ['Heartbeat', 'Heartbeat injects the Kafka service AppKafka (field kafka)'],
      ['LiveSocket', 'LiveSocket injects the Kafka service AppKafka (field kafka)'],
      ['OrderListener', 'OrderListener injects the Kafka service EventsKafka (field events)'],
    ]);
  });

  test('a @Component helper wrapping Kafka passes, because the docs make the @Kafka service injectable outside entry points; a controller beside it still fails', async () => {
    const app = await load([AppKafka, KafkaPublisher, PublishController, OrderController, AuditService]);

    const [publisher] = app.components().named('KafkaPublisher').toArray();

    expect(publisher.kind).toBe('component');
    expect(publisher.dependencies.map((d) => d.targets.map((t) => t.name))).toEqual([['AppKafka']]);
    expect(
      kafkaServicesInjectedOnlyIntoServices(app)
        .check()
        .map((v) => v.subject),
    ).toEqual(['OrderController']);
  });

  test('a @Strategy over an interface a @Kafka service implements is the same direct edge and is reported', async () => {
    const app = await load([BrokerKafka, BroadcastController]);

    const [controller] = app.components().named('BroadcastController').toArray();

    expect(controller.dependencies.map((d) => d.kind)).toEqual(['strategy']);
    expect(
      kafkaServicesInjectedOnlyIntoServices(app)
        .check()
        .map((v) => [v.subject, v.message.split(';')[0]]),
    ).toEqual([['BroadcastController', 'BroadcastController injects the Kafka service BrokerKafka (field brokers)']]);
  });

  test('a @Kafka service registered under a custom name is matched by its class, not by its name', async () => {
    const app = await load([EventBus, OrderListener]);

    expect(
      kafkaServicesInjectedOnlyIntoServices(app)
        .check()
        .map((v) => v.message.split(';')[0]),
    ).toEqual(['OrderListener injects the Kafka service EventsKafka (field events)']);
  });

  test('services and @Config pass: the config hands the @Kafka service to KafkaMicroserviceTransport, as the docs show', async () => {
    const app = await load([AppKafka, EventBus, AuditService, Reporter, AppConfig, AuditController]);

    const [config] = app.components().named('AppConfig').toArray();

    expect(config.dependencies.map((d) => d.targets.map((t) => t.name))).toEqual([['AppKafka']]);
    expect(kafkaServicesInjectedOnlyIntoServices(app).check()).toEqual([]);
  });

  test('a controller that reaches Kafka through a service passes: only the direct edge is the leak', async () => {
    const app = await load([AppKafka, AuditService, AuditController]);

    expect(kafkaServicesInjectedOnlyIntoServices(app).check()).toEqual([]);
  });

  test('an application without Kafka passes because the rule allows an empty selection', async () => {
    const app = await load([UserService, UserController]);

    expect(kafkaServicesInjectedOnlyIntoServices(app).check()).toEqual([]);
  });

  test('an application made only of services still passes: no component outside the service layer exists to check', async () => {
    const app = await load([AppKafka, AuditService]);

    expect(kafkaServicesInjectedOnlyIntoServices(app).check()).toEqual([]);
  });
});

describe('kafkaRules.recommended', () => {
  test('contains the injection rule', async () => {
    const app = await load([AppKafka, OrderController, AuditService]);

    expect(
      kafkaRules
        .recommended(app)
        .flatMap((rule) => rule.check())
        .map((v) => v.subject),
    ).toEqual(['OrderController']);
  });

  test('a message controller injecting a repository is left to core presets.recommended, so pairing both packs reports it once', async () => {
    const STEREOTYPES = Symbol.for('asena.stereotypes');

    @Service('OrderRepository')
    class OrderRepository {
      public static readonly [STEREOTYPES] = ['repository'];
    }

    @MessageController({ name: 'OrderProjector' })
    class OrderProjector {
      @Inject(OrderRepository)
      public orders!: OrderRepository;
    }

    const app = await load([OrderRepository, OrderProjector]);
    const violations = [...presets.recommended(app), ...kafkaRules.recommended(app)].flatMap((rule) => rule.check());

    expect(violations.map((v) => [v.subject, v.message])).toEqual([
      ['OrderProjector', 'OrderProjector injects OrderRepository (field orders)'],
    ]);
  });

  test('a well-formed Kafka application passes recommended together with the core presets', async () => {
    const app = await load([AppKafka, EventBus, AuditService, Reporter, AppConfig, AuditController]);

    expect(() => app.verify([...presets.recommended(app), ...kafkaRules.recommended(app)])).not.toThrow();
  });
});
