import { logLevel, LogEntry } from 'kafkajs';

export const consoleLogCreator = (level: logLevel) => {
    return ({ namespace, label, log }: LogEntry) => {
        const { message, timestamp, ...extra } = log;
        const prefix = `[${timestamp}] ${label} [${namespace}]`;

        switch (level) {
            case logLevel.ERROR:
                console.error(prefix, message, extra);
                break;
            case logLevel.WARN:
                console.warn(prefix, message, extra);
                break;
            case logLevel.DEBUG:
                console.debug(prefix, message, extra);
                break;
            default:
                console.log(prefix, message, extra);
        }
    };
};

export function parseTimeToDate(timeStr: string, baseDate: Date = new Date()): Date {
    const [hours, minutes] = timeStr.split(':').map(Number);

    if (Number.isNaN(hours) || Number.isNaN(minutes)) {
        throw new Error(`Invalid time format: ${timeStr}`);
    }

    const result = new Date(baseDate);
    result.setHours(hours, minutes, 0, 0); // sets hours, minutes, seconds, ms
    return result;
}
