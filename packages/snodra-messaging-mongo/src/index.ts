/**
 * The MongoDB message store's package surface: the config reader, the factory, the store, and the
 * ten collections of the published layout with the two this level creates.
 */

export {
  COLLECTIONS,
  LEVEL2_COLLECTIONS,
  type MongoConfig,
  MongoStore,
  mongo,
  mongoConfigFromEnv,
} from './mongo.js';
