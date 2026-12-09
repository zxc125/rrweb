import type { ErrorHandler } from '../types';

type Callback = (...args: unknown[]) => unknown;

let errorHandler: ErrorHandler | undefined;

export function registerErrorHandler(handler: ErrorHandler | undefined) {
  errorHandler = handler;
}

export function unregisterErrorHandler() {
  errorHandler = undefined;
}

/**
 * Wrap callbacks in a wrapper that allows to pass errors to a configured `errorHandler` method.
 */
export const callbackWrapper = <T extends Callback>(cb: T): T => {
  if (!errorHandler) {
    return cb;
  }

  const rrwebWrapped = ((...rest: unknown[]) => {
    try {
      return cb(...rest);
    } catch (error) {
      if (errorHandler && errorHandler(error) === true) {
        return;
      }

      throw error;
    }
  }) as unknown as T;

  return rrwebWrapped;
};

/**
 * [p27-c2] Dispatch an error to the registered errorHandler without
 * throwing. Async slice ticks run outside `callbackWrapper`'s try/catch,
 * so the pipeline calls this explicitly. Returns true when a handler
 * claimed the error (returned true).
 */
export function dispatchErrorToHandler(error: unknown): boolean {
  if (!errorHandler) return false;
  return errorHandler(error) === true;
}
