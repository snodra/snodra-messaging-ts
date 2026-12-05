import { Duplex } from 'node:stream';

// One side of the in-memory pair. A write crosses to the peer's `received` list; a half-close
// ends the peer's readable side, so the peer observes it without a timer.
class MemorySide extends Duplex {
  constructor() {
    super({ objectMode: true, allowHalfOpen: true });
    this.peer = undefined;
    this.received = [];
    this.halfClosed = new Promise((resolve) => {
      this.resolveHalfClosed = resolve;
    });
    this.peerHalfClosed = false;
    this.cancelCalls = 0;
    this.destroyCalls = 0;
    this.endCalls = 0;
    this.onReceive = undefined;
  }

  _read() {}

  end(...args) {
    this.endCalls += 1;
    return super.end(...args);
  }

  destroy(...args) {
    this.destroyCalls += 1;
    return super.destroy(...args);
  }

  _write(message, _encoding, callback) {
    this.peer.received.push(message);
    this.peer.onReceive?.(message);
    callback();
  }

  _final(callback) {
    this.peer.observeHalfClose();
    callback();
  }

  observeHalfClose() {
    this.peerHalfClosed = true;
    this.resolveHalfClosed();
    this.push(null);
  }

  cancel() {
    this.cancelCalls += 1;
    this.destroy();
  }
}

/**
 * A deterministic in-memory duplex pair: `client` is the stream the wrapper opens through its
 * dial seam, and the returned functions are the scripted hub side. `sent` holds every
 * ClientMessage the wrapper wrote; `send` pushes one ServerMessage to the wrapper; `end` ends the
 * hub's side; `drop` fails the stream as a transport error; `abort` destroys it without an error.
 * `onReceive(listener)` hears every ClientMessage the wrapper writes, in order. Each side counts
 * its `end`, `cancel` and `destroy` calls for idempotency tests. No timers and no hub behaviour.
 */
export function memoryDuplexPair() {
  const client = new MemorySide();
  const hub = new MemorySide();
  client.peer = hub;
  hub.peer = client;
  return {
    client,
    sent: hub.received,
    halfClosed: hub.halfClosed,
    onReceive(listener) {
      hub.onReceive = listener;
    },
    send(message) {
      if (!client.destroyed) {
        client.push(message);
      }
    },
    end() {
      if (!client.destroyed) {
        client.push(null);
      }
    },
    drop(error) {
      client.destroy(error);
    },
    abort() {
      client.destroy();
    },
  };
}
