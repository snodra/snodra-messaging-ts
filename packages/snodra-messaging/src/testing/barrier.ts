import { bounded } from './store.js';

/** A one-shot rendezvous after the schedulers' first claims. */
export function firstClaimsBarrier(): () => Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  let arrived = 0;
  return () => {
    arrived += 1;
    if (arrived === 2) resolve();
    return bounded("the other scheduler's first claim", promise, 30_000);
  };
}
