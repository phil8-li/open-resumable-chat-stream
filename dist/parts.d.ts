/** Internal zero-allocation view of a ReplayBuffer's sequence bounds, shared with FairSender. */
export type ReplayMeta = {
    latest: number;
    evicted: number;
};
export declare function registerReplayMeta(buffer: object, meta: ReplayMeta): void;
export declare function getReplayMeta(buffer: object): ReplayMeta | undefined;
export type PartLineBuilder = (part: number, parts: number, text: string) => Uint8Array;
/**
 * Cut a JSON payload string into 2 or more encoded part lines, each at most `maxLineBytes` UTF-8 bytes
 * including envelope, JSON escapes, and trailing LF. Never cuts a UTF-16 surrogate pair.
 */
export declare function splitValue(json: string, maxLineBytes: number, lineFor: PartLineBuilder): Uint8Array[];
