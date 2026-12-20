import { beforeAll, describe, expect, test } from 'bun:test';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { loadArchProject, presets } from '@asenajs/asena/arch';
import type { ArchProject } from '@asenajs/asena/arch';
import { kafkaRules, kafkaServicesInjectedOnlyIntoServices } from '../../lib/arch';

const FIXTURE = path.join(import.meta.dir, 'fixtures', 'kafka-app');

const sourceLine = (file: string, line: number | null): string =>
  fs.readFileSync(path.join(FIXTURE, file), 'utf-8').split('\n')[(line ?? 0) - 1] ?? '';

let app: ArchProject;

beforeAll(async () => {
  app = await loadArchProject({ root: FIXTURE, sourceFolder: 'src', rootFile: 'src/index.ts' });
});

describe('kafkaServicesInjectedOnlyIntoServices on a scanned project', () => {
  test('points at the injected field of the controller that reaches Kafka directly, and at the use of the class in one that imports it without injecting it', () => {
    const violations = kafkaServicesInjectedOnlyIntoServices(app).check();

    expect(violations.map((v) => [v.subject, v.file, v.message.split(';')[0]])).toEqual([
      [
        'StatusController',
        'src/controllers/StatusController.ts',
        'StatusController injects the Kafka service AppKafka (field kafka)',
      ],
      ['TopicController', 'src/controllers/TopicController.ts', 'TopicController imports the Kafka service AppKafka'],
    ]);
    expect(sourceLine(violations[0].file!, violations[0].line)).toContain('private kafka!: AppKafka;');
    expect(sourceLine(violations[1].file!, violations[1].line)).toContain('return AppKafka.AUDIT_TOPIC;');
  });

  test('the service and the @Config that hand the @Kafka service to the transport are not reported', () => {
    const subjects = kafkaServicesInjectedOnlyIntoServices(app)
      .check()
      .map((v) => v.subject);

    expect(
      app
        .configs()
        .toArray()
        .map((c) => c.name),
    ).toEqual(['AppConfig']);
    expect(subjects).not.toContain('AppConfig');
    expect(subjects).not.toContain('AuditService');
    expect(subjects).not.toContain('AuditController');
  });

  test('the violators can be frozen one by one with ignoring(), so an app adopts the rule incrementally', () => {
    const rule = kafkaServicesInjectedOnlyIntoServices(app)
      .ignoring('StatusController', 'health probe, moving to KafkaHealth service')
      .ignoring('TopicController', 'reads a topic constant only');

    expect(rule.check()).toEqual([]);
  });

  test('recommended plus the core presets reports only the Kafka leak in this fixture', () => {
    const violations = [...presets.recommended(app), ...kafkaRules.recommended(app)].flatMap((rule) => rule.check());

    expect(violations.map((v) => v.subject)).toEqual(['StatusController', 'TopicController']);
  });
});
