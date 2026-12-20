import { Controller } from '@asenajs/asena/decorators';
import { Inject } from '@asenajs/asena/decorators/ioc';
import { AuditService } from '../services/AuditService';

@Controller('/audit')
export class AuditController {
  @Inject(AuditService)
  private audit!: AuditService;

  public async record(): Promise<void> {
    await this.audit.record('visited');
  }
}
