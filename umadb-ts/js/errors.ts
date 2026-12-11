export class UmaDbError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'UmaDbError';
    }
}

export class IntegrityError extends UmaDbError {
    constructor(message: string) {
        super(message);
        this.name = 'IntegrityError';
    }
}

export class TransportError extends UmaDbError {
    constructor(message: string) {
        super(message);
        this.name = 'TransportError';
    }
}

export class AuthenticationError extends UmaDbError {
    constructor(message: string) {
        super(message);
        this.name = 'AuthenticationError';
    }
}

export class CancelledByUserError extends UmaDbError {
    constructor(message: string) {
        super(message);
        this.name = 'CancelledByUserError';
    }
}

const PREFIX_RE = /^\[([A-Z_]+)\]\s*(.*)$/s;

export function rethrowTypedError(err: unknown): never {
    if (err instanceof Error) {
        const match = PREFIX_RE.exec(err.message);
        if (match) {
            const [, code, cleanMsg] = match;
            switch (code) {
                case 'INTEGRITY_ERROR':
                    throw new IntegrityError(cleanMsg);
                case 'TRANSPORT_ERROR':
                    throw new TransportError(cleanMsg);
                case 'AUTHENTICATION_ERROR':
                    throw new AuthenticationError(cleanMsg);
                case 'CANCELLED_BY_USER':
                    throw new CancelledByUserError(cleanMsg);
                case 'INVALID_ARGUMENT':
                    throw new TypeError(cleanMsg);
                default:
                    throw new UmaDbError(cleanMsg);
            }
        }
    }
    throw err;
}