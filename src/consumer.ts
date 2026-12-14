import { Kafka, Consumer, EachMessagePayload, logLevel } from 'kafkajs';
import { KAFKA_BROKER_1_ADDR, KAFKA_CLIENT_ID, KAFKA_CONSUMER_GROUP_ID } from './constants';
import { consoleLogCreator } from './utils';

import { AcmeMongoClient } from './db/mongoClient';
import { OptimizeEvent } from './acmeEventService';

export class AcmeEventConsumer {
    private consumer: Consumer;
    private acmeDB: AcmeMongoClient;

    constructor() {
        const kafka = new Kafka({
            clientId: KAFKA_CLIENT_ID,
            brokers: [KAFKA_BROKER_1_ADDR],
            logLevel: logLevel.INFO,
            logCreator: consoleLogCreator,
        });
        this.consumer = kafka.consumer({
            groupId: KAFKA_CONSUMER_GROUP_ID,
            sessionTimeout: 30000, // default: Kafka removes the consumer after 30 s with no heartbeat
            heartbeatInterval: 3000, // default: how often it sends heartbeats
        });
        this.acmeDB = new AcmeMongoClient();
    }

    async connect(): Promise<void> {
        try {
            await this.acmeDB.connect();
            await this.consumer.connect();
        } catch (error) {
            console.error('Error connecting consumer or db', error);
            throw error;
        }
    }

    async shutdown(): Promise<void> {
        try {
            await this.consumer.stop();
        } catch (error) {
            console.error('Error stopping consumer', error);
        }

        try {
            await this.consumer.disconnect();
        } catch (error) {
            console.error('Error disconnecting consumer', error);
        }

        try {
            await this.acmeDB.disconnect();
        } catch (error) {
            console.error('Error disconnecting acme DB', error);
        }
    }

    async subscribe(topic: string): Promise<void> {
        await this.consumer.subscribe({ topic, fromBeginning: true });
    }

    async consumeAndLog(): Promise<void> {
        try {
            console.log(`Consumer running consume and log!`);
            await this.consumer.run({
                eachMessage: async (messagePayload: EachMessagePayload) => {
                    const { topic, partition, message } = messagePayload;
                    // TODO(Task 8): a message that isn't valid JSON throws here and blocks this partition (poison pill).
                    // Validate with Zod and send bad messages to a dead-letter topic.
                    const event: OptimizeEvent = JSON.parse(message.value!.toString());
                    const eventId: string = event.eventId;

                    console.log(
                        `Acme Consumer: consumed message. Partition ${partition}, Key: ${message.key?.toString()}, Topic ${topic}, Event id: ${eventId}`,
                        event,
                    );
                    await this.acmeDB.updateOrInsertOptimizeEvent(event);
                    console.log('Acme wrote event to db');
                },
            });
        } catch (e) {
            console.error('Error consumeAndLog', e);
        }
    }
}
