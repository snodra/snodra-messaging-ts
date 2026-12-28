import { freePort, hasDocker, startContainer } from '../../../tests/support/containers.mjs';

// The one place the Kafka tests name and start their broker. SNODRA_KAFKA_TEST_FLAVOUR names it
// (`apache`, the default, or `redpanda`) and SNODRA_KAFKA_TEST_IMAGE replaces the flavour's pinned
// image. Both are single nodes with replication factor 1, a zero initial rebalance delay and a client
// listener advertised on a host port chosen before the start.

export const FLAVOUR_VARIABLE = 'SNODRA_KAFKA_TEST_FLAVOUR';
export const IMAGE_VARIABLE = 'SNODRA_KAFKA_TEST_IMAGE';

export const FLAVOUR_IMAGES = Object.freeze({
  apache: 'apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b',
  redpanda: 'redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd',
});

const APACHE_CLUSTER_ID = '4L6g3nShT-eMCtK--X86sw';

/**
 * The flavour and image the variables name; `explicit` when the flavour variable is set, so a
 * broker that cannot start (or a missing Docker) fails the test instead of skipping it. An unknown
 * flavour throws, naming the variable and the value.
 */
export function brokerFlavour(env = process.env) {
  const named = (env[FLAVOUR_VARIABLE] ?? '').trim();
  const flavour = named === '' ? 'apache' : named;
  if (!Object.hasOwn(FLAVOUR_IMAGES, flavour)) {
    throw new Error(
      `${FLAVOUR_VARIABLE}=${JSON.stringify(named)} is not a Kafka test broker: use one of ` +
        Object.keys(FLAVOUR_IMAGES).join(', '),
    );
  }
  const custom = (env[IMAGE_VARIABLE] ?? '').trim();
  return { flavour, image: custom === '' ? FLAVOUR_IMAGES[flavour] : custom, explicit: named !== '' };
}

/**
 * Whether a test that needs the broker goes on: true with Docker. Without Docker it skips locally,
 * and throws in CI or when the flavour is named explicitly, so a compatibility run never passes on
 * skipped tests. `if (!skipOrFailBroker(t)) return;`.
 */
export function skipOrFailBroker(t, dockerAvailable = hasDocker(), env = process.env) {
  const { explicit } = brokerFlavour(env);
  if (dockerAvailable) return true;
  if (env.CI || explicit) {
    throw new Error(`Docker is required ${env.CI ? 'in CI' : `with ${FLAVOUR_VARIABLE} set`} and is not available`);
  }
  t.skip('Docker is not available');
  return false;
}

/**
 * Starts the broker the variables name. `autoCreateTopics` sets topic auto-creation (left to the
 * broker's default when absent); `sasl: { username, password }` makes the client listener take
 * SASL/PLAIN only, with that one user. A broker that does not start throws: never a skip.
 */
export async function startKafka({ autoCreateTopics, sasl } = {}) {
  const { flavour, image } = brokerFlavour();
  // The test files run in parallel: another one may take the free port before this broker binds
  // it. That one failure is retried on a new port, three attempts at most.
  for (let attempt = 1; ; attempt += 1) {
    const hostPort = await freePort();
    // The advertised listener has to name the port the client dials before the broker starts, so
    // the container's 9092 is bound to this exact host port.
    const ports = { kafka: { container: 9092, host: hostPort } };
    const settings =
      flavour === 'redpanda' ? redpanda(hostPort, autoCreateTopics, sasl) : apache(hostPort, autoCreateTopics, sasl);
    try {
      const container = await startContainer({ image, ports, ...settings });
      return { container, flavour, image, bootstrap: `127.0.0.1:${container.port('kafka')}` };
    } catch (error) {
      if (attempt >= 3 || !/port is already allocated|address already in use/i.test(String(error?.message))) {
        throw error;
      }
    }
  }
}

function apache(hostPort, autoCreateTopics, sasl) {
  const env = {
    KAFKA_NODE_ID: '1',
    KAFKA_PROCESS_ROLES: 'broker,controller',
    KAFKA_LISTENERS: 'PLAINTEXT://:9092,CONTROLLER://:9093',
    KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://127.0.0.1:${hostPort}`,
    KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
    KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093',
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
    KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
  };
  if (sasl) {
    // The broker talks to itself in plain text on 19092; a client reaches it only through the
    // SASL/PLAIN listener on 9092.
    Object.assign(env, {
      KAFKA_LISTENERS: 'BROKER://:19092,CLIENT://:9092,CONTROLLER://:9093',
      KAFKA_ADVERTISED_LISTENERS: `BROKER://localhost:19092,CLIENT://127.0.0.1:${hostPort}`,
      KAFKA_INTER_BROKER_LISTENER_NAME: 'BROKER',
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT,CLIENT:SASL_PLAINTEXT',
      KAFKA_LISTENER_NAME_CLIENT_SASL_ENABLED_MECHANISMS: 'PLAIN',
      KAFKA_LISTENER_NAME_CLIENT_PLAIN_SASL_JAAS_CONFIG:
        'org.apache.kafka.common.security.plain.PlainLoginModule required ' +
        `user_${sasl.username}="${sasl.password}";`,
    });
  }
  if (autoCreateTopics !== undefined) env.KAFKA_AUTO_CREATE_TOPICS_ENABLE = String(autoCreateTopics);
  env.CLUSTER_ID = APACHE_CLUSTER_ID;
  return { env, waitFor: { log: /Kafka Server started/, times: 1 } };
}

function redpanda(hostPort, autoCreateTopics, sasl) {
  const command = [
    'redpanda',
    'start',
    '--mode',
    'dev-container',
    '--smp',
    '1',
    '--memory',
    '1G',
    '--overprovisioned',
    '--kafka-addr',
    'PLAINTEXT://0.0.0.0:9092',
    '--advertise-kafka-addr',
    `PLAINTEXT://127.0.0.1:${hostPort}`,
    '--set',
    'redpanda.group_initial_rebalance_delay=0',
  ];
  if (autoCreateTopics !== undefined) {
    command.push('--set', `redpanda.auto_create_topics_enabled=${autoCreateTopics}`);
  }
  const env = {};
  if (sasl) {
    // SASL on every Kafka listener, with the one user created at the first start (as a superuser,
    // so it needs no ACLs); Redpanda's PLAIN checks the user's SCRAM credentials.
    command.push(
      '--set',
      'redpanda.enable_sasl=true',
      '--set',
      'redpanda.sasl_mechanisms=["PLAIN","SCRAM"]',
      '--set',
      `redpanda.superusers=["${sasl.username}"]`,
    );
    env.RP_BOOTSTRAP_USER = `${sasl.username}:${sasl.password}`;
  }
  return { command, env, waitFor: { log: /Successfully started Redpanda!/, times: 1 }, startupTimeoutMs: 120_000 };
}
