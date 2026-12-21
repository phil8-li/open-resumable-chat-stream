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
/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export declare function applySequence(event: {
    sequence?: number;
    cursor?: number;
}, state: SequenceState): boolean;
