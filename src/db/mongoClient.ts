import {
    MongoClient,
    UpdateOptions,
    UpdateFilter,
    AggregationCursor,
    ClientSession,
} from 'mongodb';

import {
    OptimizeEvent,
    ExposurePerTenantVariantExperiment,
    EXPOSED_EVENT_TYPE,
    CONVERTED_EVENT_TYPE,
    Variant,
} from '../acmeEventService';
import { MONGODB_URL, MONGODB_NAME, MONGODB_SERVER_SELECTION_TIMEOUT_MS } from '../constants';

type RollupEventCountPerMinute = ExposurePerTenantVariantExperiment & {
    minute: Date;
};

type RollupEventCountPerMinuteMatcher = Omit<RollupEventCountPerMinute, 'type'>;
type OptimizeEventItem = Omit<OptimizeEvent, 'eventId'> &
    Partial<Pick<OptimizeEvent, 'eventId'>> & { _id: string };
type TimeRange = {
    start: Date;
    end: Date;
};

type RollupEventCount = Omit<RollupEventCountPerMinute, 'type'> & {
    exposures: number;
    conversions: number;
};

export type ConversionRatePerVariant = {
    variant: Variant;
    exposedUsers: number;
    convertedUsers: number;
    conversionRate: number;
};

export class AcmeMongoClient {
    private readonly client: MongoClient;

    constructor() {
        this.client = new MongoClient(MONGODB_URL, {
            serverSelectionTimeoutMS: MONGODB_SERVER_SELECTION_TIMEOUT_MS,
        });
    }

    async connect(): Promise<MongoClient> {
        await this.client.connect();
        console.log('Connected to MongoDB');
        return this.client;
    }

    async updatePerMinuteCount(
        event: RollupEventCountPerMinute,
        session: ClientSession,
    ): Promise<void> {
        try {
            const db = this.client.db(MONGODB_NAME);
            const eventRollupCollection = db.collection<RollupEventCount>(
                'RollupEventCountPerMinute',
            );

            const roundedTime: Date = new Date(event.minute.getTime());
            roundedTime.setSeconds(0, 0);

            const isConversion = event.type === 'conversion';

            const eventMatcher: RollupEventCountPerMinuteMatcher = {
                tenantId: event.tenantId,
                experimentId: event.experimentId,
                variant: event.variant,
                minute: roundedTime,
            };

            const options: UpdateOptions = { upsert: true };

            await eventRollupCollection.updateOne(
                eventMatcher,
                {
                    // $inc sets the counter to 1 if they don't exist
                    $inc: isConversion ? { conversions: 1 } : { exposures: 1 },
                },
                { ...options, session },
            );
        } catch (error) {
            console.error(
                `Update per minute count: error updating RollupEventCountPerMinute: ${error.message}`,
            );
            throw error;
        }
    }

    async updateOrInsertOptimizeEvent(event: OptimizeEvent): Promise<void> {
        if (!this.client || !event) return;
        console.log(`DB: insert optimized event to db ${event.eventId}`);

        const db = this.client.db(MONGODB_NAME);
        const session: ClientSession = this.client.startSession();
        try {
            const optimizeCollection = db.collection<OptimizeEventItem>('OptimizeEvents');

            // Copy of event item without eventId (will be stored as _id)
            const eventItem: OptimizeEventItem = {
                _id: event.eventId,
                ...event,
            };
            delete eventItem.eventId;

            const update: UpdateFilter<OptimizeEventItem> = {
                $set: {
                    updatedAt: new Date(),
                },
                // Only sets these fields if a new document is inserted
                $setOnInsert: eventItem,
            };

            await session.withTransaction(async () => {
                // Since this is an upsert, it already copies _id from the filter
                // statement { _id: event.eventId }, so no need to specify it in the object itself
                // it will be added, we're adding it anyway for type consistency
                const updateResult = await optimizeCollection.updateOne(
                    { _id: event.eventId },
                    update,
                    { upsert: true, session },
                );

                if (updateResult.upsertedCount > 0) {
                    //If inserted a new record (event Id dedup)
                    await this.updatePerMinuteCount(
                        {
                            tenantId: event.tenantId,
                            experimentId: event.experimentId,
                            variant: event.variant,
                            type: event.type,
                            minute: new Date(event.ts),
                        },
                        session,
                    );
                }
            });
        } catch (error) {
            console.error(
                `Update or Insert Optimize Event: error updating OptimizeEvent: ${error.message}`,
            );
            throw error;
        } finally {
            await session.endSession();
        }
    }

    // Example:
    //   Query: tenant: 'acme', experiment 'exp-1', range 14:00 to 15:00.

    //   Exposed users {u4, u5} = 2. Converted users depend on how you handle u6:
    //      - Literal definition (count every converting user in the range): {u4, u6} = 2, so 2/2 = 100%.
    //      - Only count converters who were also exposed in the range: {u4} = 1, so 1/2 = 50%.

    async calculateConversionRate(
        tenantId: string,
        experimentId: string,
        timeRange: TimeRange,
        explain: boolean = false,
    ): Promise<ConversionRatePerVariant[]> {
        try {
            const db = this.client.db(MONGODB_NAME);
            const optimizeCollection = db.collection<OptimizeEventItem>('OptimizeEvents');

            const conversionRates = optimizeCollection.aggregate<ConversionRatePerVariant>([
                {
                    $match: {
                        tenantId: tenantId,
                        experimentId: experimentId,
                        ts: {
                            $gte: timeRange.start.getTime(),
                            $lt: timeRange.end.getTime(),
                        },
                    },
                },
                {
                    $group: {
                        _id: {
                            tenantId: '$tenantId',
                            experimentId: '$experimentId',
                            variant: '$variant',
                            userId: '$userId',
                        },
                        exposedCount: {
                            $sum: { $cond: [{ $eq: ['$type', EXPOSED_EVENT_TYPE] }, 1, 0] },
                        },
                        convertedCount: {
                            $sum: { $cond: [{ $eq: ['$type', CONVERTED_EVENT_TYPE] }, 1, 0] },
                        },
                    },
                },
                {
                    $group: {
                        _id: {
                            tenantId: '$_id.tenantId',
                            experimentId: '$_id.experimentId',
                            variant: '$_id.variant',
                        },
                        convertedUsers: {
                            $sum: { $cond: [{ $gt: ['$convertedCount', 0] }, 1, 0] },
                        },
                        exposedUsers: { $sum: { $cond: [{ $gt: ['$exposedCount', 0] }, 1, 0] } },
                    },
                },
                {
                    $project: {
                        _id: 0, // $project requires explicitly excluding the _id otherwise it returns it
                        variant: '$_id.variant',
                        convertedUsers: '$convertedUsers',
                        exposedUsers: '$exposedUsers',
                        conversionRate: {
                            $cond: {
                                if: { $eq: ['$exposedUsers', 0] },
                                then: 0,
                                else: {
                                    $divide: ['$convertedUsers', '$exposedUsers'],
                                },
                            },
                        },
                    },
                },
            ]);

            const result = await conversionRates.toArray();

            if (explain) {
                // Task #7: following lines were used for this task only
                console.log('Mongo Client: query results are', JSON.stringify(result));
                const explainResults = await conversionRates.explain('executionStats');
                console.log('Mongo Client: execution stats are', JSON.stringify(explainResults));
            }

            return result;
        } catch (error) {
            console.error(`Error calculating conversion rate: ${error.message}`);
        }
        return [];
    }

    async disconnect(): Promise<void> {
        try {
            await this.client.close();
        } catch (error) {
            console.error('Database connection close failed:', error);
        }
    }
}
