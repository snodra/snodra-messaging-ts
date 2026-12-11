/** Stops waiting on abort even if the operation ignores its signal. Its eventual rejection is observed. */
export async function untilAborted<Result>(
  signal: AbortSignal,
  run: () => Result | PromiseLike<Result>,
): Promise<Result> {
  signal.throwIfAborted();
  const cancelled = Promise.withResolvers<never>();
  const abort = () => cancelled.reject(signal.reason);
  signal.addEventListener('abort', abort, { once: true });
  try {
    return await Promise.race([
      cancelled.promise,
      Promise.resolve().then(() => {
        signal.throwIfAborted();
        return run();
      }),
    ]);
  } finally {
    signal.removeEventListener('abort', abort);
  }
}
