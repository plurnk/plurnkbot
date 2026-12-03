// {§plurnkbot-runner}
// Structured HTTP boundary error backed by canonical @plurnk/plurnk-contracts RFC 9457 Problem Details.
import { Problems, type ProblemDetails } from "@plurnk/plurnk-contracts";

export const PROBLEM_TYPE_PREFIX = "https://problems.plurnk.xyz/plurnkbot";

export type { ProblemDetails };

export interface HttpErrorOptions extends ErrorOptions {
    readonly retryable?: boolean;
    readonly headers?: Readonly<Record<string, string>>;
}

export default class HttpError extends Error {
    readonly status: number;
    readonly problemSlug: string;
    readonly title: string;
    readonly retryable: boolean | undefined;
    readonly headers: Readonly<Record<string, string>>;

    constructor(
        status: number,
        problemSlug: string,
        title: string,
        detail: string,
        options: HttpErrorOptions = {},
    ) {
        const { retryable, headers = {}, ...errorOptions } = options;
        super(detail, errorOptions);
        this.name = "HttpError";
        this.status = status;
        this.problemSlug = problemSlug;
        this.title = title;
        this.retryable = retryable;
        this.headers = headers;
    }

    toProblem(owner: string = "plurnkbot"): ProblemDetails {
        return Problems.create(
            owner,
            this.problemSlug,
            this.status,
            this.message,
            this.retryable === undefined ? {} : { retryable: this.retryable },
            { title: this.title },
        );
    }
}
