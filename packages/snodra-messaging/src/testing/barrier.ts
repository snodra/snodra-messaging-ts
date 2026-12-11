import { bounded } from './store.js';

/** A one-shot rendezvous after the schedulers' first claims. */
export function firstClaimsBarrier(): (signal: AbortSignal) => Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  let arrived = 0;
  return async (signal) => {
    if (signal.aborted) return;
    arrived += 1;
    if (arrived === 2) resolve();
    const release = () => resolve();
    signal.addEventListener('abort', release, { once: true });
    try {
      await bounded("the other scheduler's first claim", promise, 30_000);
    } finally {
      signal.removeEventListener('abort', release);
    }
  };
}
