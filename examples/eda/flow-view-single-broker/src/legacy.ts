import { Controller } from '@nestjs/common';
import { EventPattern } from '@nestjs/microservices';

@Controller()
export class Legacy {
  @EventPattern('orders')
  handle(): void {}
}
