import type { BrokerClient } from './broker.js';

const CLOCK_OFFSET_KEY = 'system:clock:simulated_iso';

export class SystemClock {
  private static simulatedIso: string | null = null;
  private static broker: BrokerClient | null = null;

  static attachBroker(broker: BrokerClient) {
    this.broker = broker;
  }

  static async setSimulatedTime(isoTime: string | null): Promise<void> {
    this.simulatedIso = isoTime;
    if (this.broker) {
      if (isoTime) {
        await this.broker.set(CLOCK_OFFSET_KEY, isoTime);
      } else {
        await this.broker.del(CLOCK_OFFSET_KEY);
      }
    }
  }

  static async now(): Promise<Date> {
    if (this.broker) {
      try {
        const val = await this.broker.get(CLOCK_OFFSET_KEY);
        if (val) return new Date(val);
      } catch {
        // Fallback to local memory if broker temporarily unavailable
      }
    }
    return this.simulatedIso ? new Date(this.simulatedIso) : new Date();
  }

  static nowSync(): Date {
    return this.simulatedIso ? new Date(this.simulatedIso) : new Date();
  }
}
