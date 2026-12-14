import { AcmeProducer } from './producer';
import { AcmeEventConsumer } from './consumer';
import { KAFKA_TOPIC_NAME } from './constants';
import { AcmeMongoClient } from './db/mongoClient';
import { parseTimeToDate } from './utils';

export const EXPOSED_EVENT_TYPE = 'exposure';
export const CONVERTED_EVENT_TYPE = 'conversion';

export type EventType = 'exposure' | 'conversion';
export type Variant = 'A' | 'B';

const TENANT: string = 'acme';
const EXPERIMENT_ID: string = 'exp-1';

export type OptimizeEvent = ExposurePerTenantVariantExperiment & {
    userId: string;
    eventId: string;
    ts: number;
};

export type ExposurePerTenantVariantExperiment = {
    tenantId: string;
    experimentId: string;
    variant: Variant;
    type: EventType;
};

interface EventPercentageSplit {
    duplicateEventPercentage: number;
    lateEventPercentage: number;
}

interface User {
    key: string;
    variant: Variant;
    id: number;
}

// Share of exposed users who will convert, decided once per user at their first exposure.
// B is the better variant on purpose, so the aggregation should show B ahead of A.
const CONVERSION_PROBABILITY: Record<Variant, number> = { A: 0.2, B: 0.4 };

interface UserProgress {
    exposed: boolean;
    willConvert: boolean;
    converted: boolean;
}

export class AcmeEventService {
    private consumer: AcmeEventConsumer;
    private producer: AcmeProducer;
    private eventPercentageSplit: EventPercentageSplit;
    private users: User[];

    constructor() {
        this.producer = new AcmeProducer();
        this.consumer = new AcmeEventConsumer();
        this.eventPercentageSplit = {
            duplicateEventPercentage: 5,
            lateEventPercentage: 5,
        };
        this.users = Array.from({ length: 50 }, (_, id: number) => {
            return { key: `user-${id.toString()}`, id, variant: id % 2 === 0 ? 'A' : 'B' };
        });
    }

    getRandomIntExclusive(min: number, max: number) {
        return Math.floor(Math.random() * (max - min)) + min;
    }

    async sendEvents(eventCount: number): Promise<OptimizeEvent[]> {
        let events: OptimizeEvent[] = [];
        try {
            if (!eventCount || eventCount < 0) return events;

            await this.producer.connect();
            const numberOfDuplicateEvents: number = Math.floor(
                (eventCount * this.eventPercentageSplit.duplicateEventPercentage) / 100,
            );
            const numberOfDelayedEvents: number = Math.floor(
                (eventCount * this.eventPercentageSplit.lateEventPercentage) / 100,
            );
            const numberOfRemainingEvents: number = eventCount - numberOfDelayedEvents;

            if (numberOfRemainingEvents <= 0) {
                console.error(`Received ${numberOfRemainingEvents} of ${numberOfDuplicateEvents}`);
                return events;
            }

            let user: User;
            let msg: OptimizeEvent;
            let uniqueIds: Set<string> = new Set();
            // What each user has done so far, so a user never converts before being exposed.
            const progress: Map<string, UserProgress> = new Map(
                this.users.map((u) => [
                    u.key,
                    { exposed: false, willConvert: false, converted: false },
                ]),
            );
            // Keep a fifth of the users out of the main loop: their first exposure arrives late (below).
            const lateUsers: User[] = this.users.filter((u) => u.id % 5 === 0);
            const onTimeUsers: User[] = this.users.filter((u) => u.id % 5 !== 0);

            for (let i = 0; i < numberOfRemainingEvents; i++) {
                user = onTimeUsers[this.getRandomIntExclusive(0, onTimeUsers.length)];
                const state = progress.get(user.key)!;
                // First event is always an exposure, and decides whether this user will ever convert.
                // A future converter converts on a later event (once); everything else is the user
                // seeing the page again.
                if (!state.exposed) {
                    state.willConvert = Math.random() < CONVERSION_PROBABILITY[user.variant];
                }
                const type: EventType =
                    state.exposed && state.willConvert && !state.converted
                        ? 'conversion'
                        : 'exposure';
                if (type === 'exposure') state.exposed = true;
                else state.converted = true;

                let eventId: string = crypto.randomUUID();
                msg = {
                    userId: user.key,
                    eventId: eventId,
                    tenantId: TENANT,
                    experimentId: EXPERIMENT_ID,
                    variant: user.variant,
                    type,
                    ts: Date.now(),
                };
                console.log('Message sent', msg);
                await this.producer.sendOptimizeEvent(msg);
                events.push(msg);
                uniqueIds.add(eventId);
            }

            for (let i = 0; i < numberOfDuplicateEvents; i++) {
                let randomEventIndex = this.getRandomIntExclusive(0, events.length);
                let dupEvent: OptimizeEvent = events[randomEventIndex];
                await this.producer.sendOptimizeEvent(dupEvent);
                console.log('Duplicate message sent', dupEvent);
            }

            const delay = 60000; // 60 seconds
            const delayedEvents: OptimizeEvent[] = Array.from(
                { length: numberOfDelayedEvents },
                (_, i: number) => {
                    // A late event is an exposure from a user whose app was offline: it arrives now,
                    // but its ts is 10 minutes ago.
                    user = lateUsers[i % lateUsers.length];
                    progress.get(user.key)!.exposed = true;
                    let eventId: string = crypto.randomUUID();
                    uniqueIds.add(eventId);
                    return {
                        userId: user.key,
                        eventId: eventId,
                        tenantId: TENANT,
                        experimentId: EXPERIMENT_ID,
                        variant: user.variant,
                        type: 'exposure',
                        ts: Date.now() - delay * 10,
                    };
                },
            );

            for (let delayedEvent of delayedEvents) {
                await this.producer.sendOptimizeEvent(delayedEvent);
                console.log('Delayed message sent', delayedEvent);
            }

            events = events.concat(delayedEvents);
            // console.log('Events sent', events);
            console.log('Events IDs', Array.from(uniqueIds).join(', '));
            this.printExpectedConversion(progress);
        } catch (err) {
            console.log('error connecting to acme events', err);
        } finally {
            await this.producer.disconnect();
        }

        return events;
    }

    // The answer the aggregation should give for this batch (if its time range covers the late events too).
    // Duplicates don't change it: they repeat events that were already counted.
    private printExpectedConversion(progress: Map<string, UserProgress>): void {
        const expected = (['A', 'B'] as Variant[]).map((variant) => {
            const states = this.users
                .filter((u) => u.variant === variant)
                .map((u) => progress.get(u.key)!);
            const exposedUsers = states.filter((s) => s.exposed).length;
            const convertedUsers = states.filter((s) => s.exposed && s.converted).length;
            return {
                variant,
                convertedUsers,
                exposedUsers,
                conversionRate: exposedUsers ? convertedUsers / exposedUsers : 0,
            };
        });
        console.log('Expected conversion for this batch:');
        console.table(expected);
    }

    async startConsumer(): Promise<void> {
        try {
            await this.consumer.connect();
            await this.consumer.subscribe(KAFKA_TOPIC_NAME);
            console.log('Consumer has started!');

            await this.consumer.consumeAndLog();
        } catch (e) {
            console.error(e);
        }
    }

    async shutdown(): Promise<void> {
        if (this.consumer) {
            await this.consumer.shutdown();
        }

        if (this.producer) {
            await this.producer.disconnect();
        }
    }

    isValidIsoTimestamp(value: string): boolean {
        if (typeof value !== 'string') return false;

        // 1. Enforce exact format: YYYY-MM-DDTHH:mm:ss.sssZ
        const isoRegex = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
        if (!isoRegex.test(value)) return false;

        // 2. Verify it represents a real calendar date/time (e.g., rejects month 13 or Feb 30)
        const date = new Date(value);
        return !Number.isNaN(date.getTime()) && date.toISOString() === value;
    }

    async calculateConversionRate(
        tenantId: string,
        experimentId: string,
        startTime: string,
        endTime: string,
    ): Promise<void> {
        let acmeDBConn = new AcmeMongoClient();

        try {
            if (!this.isValidIsoTimestamp(startTime) || !this.isValidIsoTimestamp(endTime)) {
                console.error(
                    `Provided start and end time do not match expected format. Expected format is ISO 8601 (YYYY-MM-DDTHH:mm:ssZ), but start time is ${startTime} and end time is ${endTime}`,
                );
            }
            console.log(
                'Acme Event Service: calculate conversion rate',
                tenantId,
                experimentId,
                startTime,
                endTime,
            );
            const results = await acmeDBConn.calculateConversionRate(tenantId, experimentId, {
                start: new Date(startTime),
                end: new Date(endTime),
            });
            console.log(results);
        } catch (error) {
            console.error(`ACME EVENT SERVICE: error calculating conversion rate`, error);
        } finally {
            await acmeDBConn.disconnect();
        }
    }
}
