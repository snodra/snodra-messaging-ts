/**
 * Defines an own enumerable data property, even for a key such as `__proto__` or `constructor`.
 *
 * Payload map keys and any-JSON keys are caller data, and a plain `record[key] = value`
 * assignment for `__proto__` would change the record's prototype instead of adding a property.
 */
export function setOwn<T>(record: Record<string, T>, key: string, value: T): void {
  Object.defineProperty(record, key, { value, enumerable: true, writable: true, configurable: true });
}
