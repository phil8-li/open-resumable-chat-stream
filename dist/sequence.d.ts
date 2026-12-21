export type SequenceState = {
    lastSequence: number;
    lastCursor?: number;
    sawSequencedEvent: boolean;
    sawUnsequencedEvent: boolean;
};
export declare class IncompleteChatStreamError extends Error {
    constructor(message?: string);
}
/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export declare function applySequence(event: {
    sequence?: number;
    cursor?: number;
}, state: SequenceState): boolean;
