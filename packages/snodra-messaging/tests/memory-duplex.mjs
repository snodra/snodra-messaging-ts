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
  }

  _read() {}

  _write(message, _encoding, callback) {
    this.peer.received.push(message);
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
    this.destroy();
  }
}

/**
 * A deterministic in-memory duplex pair: `client` is the stream the wrapper opens through its
 * dial seam, and the returned functions are the scripted hub side. `sent` holds every
 * ClientMessage the wrapper wrote; `send` pushes one ServerMessage to the wrapper; `end` ends the
 * hub's side; `drop` fails the stream as a transport error. No timers and no hub behaviour.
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
    send(message) {
      client.push(message);
    },
    end() {
      client.push(null);
    },
    drop(error) {
      client.destroy(error);
    },
  };
}
