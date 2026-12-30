import type { HttpErrorDetails } from "./decoder.js";
export type HttpErrorBody = {
    details: HttpErrorDetails;
    /** A hint in the body. Only for a status that a retry can fix, and only without a valid `Retry-After`. */
    retryAfterMs: number | undefined;
    /** The decoded body, for the notice of a 409 or 410. Never leaves the adapter. */
    text: string | undefined;
};
/** Adds the details to an error. Without them the error stays as it always was. */
export declare function withHttp<E extends Error>(error: E, details: HttpErrorDetails | undefined): E;
/** Refuse even a partial or entity-escaped opening bracket. Before a space it opens no tag: "must be < 500". */
export declare function looksLikeMarkup(text: string): boolean;
/**
 * Keeps at most 16 KiB of a refused response and takes out what a person can use. The status decides what happens
 * next; the body never does. Markup never becomes a message. `notice` reads the body whatever its type is.
 */
export declare function readHttpError(response: Response, signal: AbortSignal | undefined, notice?: boolean): Promise<HttpErrorBody>;
