import { ChatProtocolError } from "./decoder.js";
export type SequenceState = {
    lastSequence: number;
    lastCursor?: number;
    sawSequencedEvent: boolean;
    sawUnsequencedEvent: boolean;
};
export declare class IncompleteChatStreamError extends ChatProtocolError {
    constructor(message?: string);
}
export declare function createSequenceState(initial?: Partial<SequenceState>): SequenceState;
/**
 * Zero-allocation atomic transition check for sequenced streams whose prior
 * `(lastSequence, lastCursor)` has already been validated.
 * Returns `-1` when `sequence` is a replay (`<= lastSequence`), or the next
 * effective cursor (`>= 1`) when accepted. Throws on gaps or invalid positions.
 */
export declare function checkNextSequence(sequence: number, cursor: number | undefined, lastSequence: number, lastCursor: number | undefined): number;
/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export declare function applySequence(event: {
    sequence?: number;
    cursor?: number;
}, state: SequenceState): boolean;
