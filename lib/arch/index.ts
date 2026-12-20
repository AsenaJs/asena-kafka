/**
 * Architecture rules for applications using `@asenajs/asena-kafka`, to be evaluated with
 * `@asenajs/asena/arch`. Requires `@asenajs/asena` >= 0.13.2.
 *
 * @example
 * ```typescript
 * import { loadArchProject, presets } from '@asenajs/asena/arch';
 * import { kafkaRules } from '@asenajs/asena-kafka/arch';
 *
 * const app = await loadArchProject();
 * app.verify([...presets.recommended(app), ...kafkaRules.recommended(app)]);
 * ```
 *
 * @packageDocumentation
 */
import type { ArchComponent, ArchProject, ArchRule } from '@asenajs/asena/arch';
import { AsenaKafkaService } from '../AsenaKafkaService';

const isKafkaService = (component: ArchComponent): boolean => component.Class.prototype instanceof AsenaKafkaService;

/**
 * Checks that a `@Kafka` service (any component extending `AsenaKafkaService`) is injected only into
 * `@Service`, `@Component` and `@Config` components.
 *
 * Producing and consuming belong in the service layer: a controller, WebSocket namespace, message
 * controller, schedule, middleware, post-processor or exception handler that calls Kafka directly
 * spreads topic names and serialization across the edges of the application. A plain `@Component`
 * helper that wraps Kafka is part of that layer. `@Config` is allowed because handing the `@Kafka`
 * service to `KafkaMicroserviceTransport` from `transport()` is the documented way to reuse its
 * connection. Every dependency kind is checked: `@Inject`, `@Strategy` and a value import of the
 * `@Kafka` class.
 *
 * Detection is exact: the `@Kafka` services are the components whose class extends
 * `AsenaKafkaService`, and the edges come from the component graph, so a service registered under a
 * custom `name` is matched too.
 *
 * @example
 * ```typescript
 * import { kafkaServicesInjectedOnlyIntoServices } from '@asenajs/asena-kafka/arch';
 *
 * app.verify([kafkaServicesInjectedOnlyIntoServices(app)]);
 * ```
 *
 * @param app - Loaded architecture project
 * @returns The rule
 */
export const kafkaServicesInjectedOnlyIntoServices = (app: ArchProject): ArchRule =>
  app
    .rule(
      'Kafka services are injected only into @Service, @Component and @Config classes',
      app
        .components()
        .except(app.services().or(app.configs()))
        .that('is not a plain @Component', (component) => component.kind !== 'component'),
      (caller) =>
        caller.dependencies.flatMap((dependency) =>
          dependency.targets.filter(isKafkaService).map((target) => ({
            message:
              `${caller.name} ${dependency.kind === 'import' ? 'imports' : 'injects'} the Kafka service ${target.name}` +
              `${dependency.field ? ` (field ${dependency.field})` : ''}; ` +
              `move the Kafka call into a @Service or @Component and inject that instead`,
            line: dependency.line,
          })),
        ),
    )
    .because('producing and consuming Kafka messages belongs in the service layer')
    .allowEmpty();

/**
 * Rule pack for `@asenajs/asena-kafka`.
 *
 * @example
 * ```typescript
 * import { loadArchProject, presets } from '@asenajs/asena/arch';
 * import { kafkaRules } from '@asenajs/asena-kafka/arch';
 *
 * const app = await loadArchProject();
 * app.verify([...presets.recommended(app), ...kafkaRules.recommended(app)]);
 * ```
 */
export const kafkaRules = {
  /**
   * Recommended Kafka rules:
   * - {@link kafkaServicesInjectedOnlyIntoServices}
   *
   * @param app - Loaded architecture project
   * @returns Array of recommended Kafka architecture rules
   */
  recommended: (app: ArchProject): ArchRule[] => [kafkaServicesInjectedOnlyIntoServices(app)],
};
