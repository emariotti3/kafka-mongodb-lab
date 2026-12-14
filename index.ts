import { AcmeEventService } from './src/acmeEventService';

let acmeEventService: AcmeEventService;

const handleSigInt = async (signal: NodeJS.Signals): Promise<void> => {
    console.log(`Received ${signal}. Shutting down gracefully...`);
    if (acmeEventService) {
        await acmeEventService.shutdown();
    }

    // Perform synchronous cleanup here
    process.exit(0);
};

// Use .once() so repeated Ctrl+C presses don't trigger cleanup multiple times
process.once('SIGINT', handleSigInt);

function main(args: string[]): void {
    try {
        acmeEventService = new AcmeEventService();

        let runMode = {
            p: {
                action: () => {
                    let eventCount = 100;
                    // CLI arguments are always strings, so parse before checking.
                    const requested = Number.parseInt(args[1], 10);
                    if (Number.isInteger(requested) && requested > 0) {
                        eventCount = requested;
                    }
                    return acmeEventService.sendEvents(eventCount);
                },
                type: 'Producer Mode',
            },
            c: {
                action: () => {
                    return acmeEventService.startConsumer();
                },
                args: null,
                type: 'Consumer Mode',
            },
            a: {
                action: async () => {
                    let tenantId = args[1];
                    let experimentId = args[2];
                    let startTime = args[3];
                    let endTime = args[4];
                    if (!args[1] || !args[2] || !args[3] || !args[4]) {
                        throw new Error(
                            `Wrong number of parameters provided for aggregate mode ${args}`,
                        );
                    }

                    return acmeEventService.calculateConversionRate(
                        tenantId,
                        experimentId,
                        startTime,
                        endTime,
                    );
                },
                type: 'Aggregate Mode',
            },
        };

        let actionToRun = null;

        if (args.length > 0) {
            console.log('Arguments:', args);
            actionToRun = runMode[args[0]];
            actionToRun.action(actionToRun.args);
        }

        console.log(`App is running in ${actionToRun?.type}`);

        /*if (producerMode) {
            acmeEventService.sendEvents(100).then(() => console.log('All done!'));
        } else {
            acmeEventService.startConsumer().then(() => console.log('All done!'));
        }*/
    } catch (error) {
        console.error(error);
    }
}

const terminalArgs: string[] = process.argv.slice(2);
main(terminalArgs);
