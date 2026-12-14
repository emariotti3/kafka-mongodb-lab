import { Kafka, Producer, Message, CompressionTypes, logLevel } from 'kafkajs';
import { OptimizeEvent } from './acmeEventService';
import { consoleLogCreator } from './utils';
import { KAFKA_BROKER_1_ADDR, KAFKA_CLIENT_ID } from './constants';

export class AcmeProducer {
    private producer: Producer;

    constructor() {
        const kafka = new Kafka({
            clientId: KAFKA_CLIENT_ID,
            brokers: [KAFKA_BROKER_1_ADDR],
            logLevel: logLevel.INFO,
            logCreator: consoleLogCreator,
        });
        this.producer = kafka.producer();
    }

    async connect(): Promise<void> {
        await this.producer.connect();
    }

    async disconnect(): Promise<void> {
        await this.producer.disconnect();
    }

    async sendOptimizeEvent(optimizeEvent: OptimizeEvent, topic: string = 'events'): Promise<void> {
        const message: Message = {
            // Ensures messages for the same user go to the same partition
            key: optimizeEvent.userId,
            value: JSON.stringify(optimizeEvent),
            headers: { source: 'ingestion-api' },
        };

        // console.log('Producer: sendOptimizeEvent message sent', message);

        await this.producer.send({
            topic,
            compression: CompressionTypes.GZIP,
            messages: [message],
        });
    }
}
