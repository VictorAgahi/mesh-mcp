import { Controller } from '@nestjs/common';
import { EventPattern } from '@nestjs/microservices';
import { publishInvoice } from './invoice';

@Controller()
export class Legacy {
  @EventPattern('orders')
  handle(): void {
    publishInvoice('pending');
  }
}
