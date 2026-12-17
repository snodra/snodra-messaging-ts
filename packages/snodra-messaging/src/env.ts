/**
 * Reading the shared `SNODRA_*` variables the way every Snodra library reads them
 * (`library-authors/configuration.md`): the core and every add-on use these, so a value means
 * the same in each.
 *
 * - A variable whose value is empty or only white space is unset.
 * - A boolean is `true`/`false`, `on`/`off`, `yes`/`no` or `1`/`0`, in any case.
 * - A duration is `<NAME>_MS` (a whole number of milliseconds) or its unit form `<NAME>` (an
 *   integer and `ms`, `s`, `m`, `h` or `d`; a bare integer is milliseconds). Both set is refused
 *   naming both, even when they agree.
 * - A map is `key=value,key=value`; keys keep their case.
 * - An old name is refused naming its replacement, whatever the new name holds.
 *
 * Every refusal is a `ConfigurationError` naming the variable and the value it got (never a
 * secret's value).
 */

import { ConfigurationError } from './errors.js';
import { setOwn } from './internal/record.js';

/** The value of `name`, trimmed, or undefined when it is unset or blank. */
export function envValue(env: NodeJS.ProcessEnv, name: string): string | undefined {
  const value = env[name]?.trim();
  return value === undefined || value === '' ? undefined : value;
}

/** A boolean value of `name`, or undefined when unset. */
export function envFlag(env: NodeJS.ProcessEnv, name: string): boolean | undefined {
  const value = envValue(env, name);
  if (value === undefined) return undefined;
  return parseFlag(name, value);
}

/** `value` as a boolean of `name`; anything else is refused naming the variable and value. */
export function parseFlag(name: string, value: string): boolean {
  switch (value.trim().toLowerCase()) {
    case 'true':
    case 'on':
    case 'yes':
    case '1':
      return true;
    case 'false':
    case 'off':
    case 'no':
    case '0':
      return false;
    default:
      throw new ConfigurationError(
        `${name} must be true or false (true/false, on/off, yes/no, 1/0), got ${JSON.stringify(value)}`,
      );
  }
}

/** A base-10 integer of `name` within `[min, max]`, or undefined when unset. */
export function envInteger(env: NodeJS.ProcessEnv, name: string, min: number, max: number): number | undefined {
  const value = envValue(env, name);
  if (value === undefined) return undefined;
  return parseInteger(name, value, min, max);
}

/** `value` as a base-10 integer of `name` within `[min, max]`. */
export function parseInteger(name: string, value: string, min: number, max: number): number {
  const text = value.trim();
  if (!/^-?[0-9]+$/.test(text)) {
    throw new ConfigurationError(`${name} must be an integer from ${min} to ${max}, got ${JSON.stringify(value)}`);
  }
  const parsed = BigInt(text);
  if (parsed < BigInt(min) || parsed > BigInt(max)) {
    throw new ConfigurationError(`${name} must be an integer from ${min} to ${max}, got ${JSON.stringify(value)}`);
  }
  return Number(parsed);
}

/** A finite decimal number of `name` at least `min`, or undefined when unset. */
export function envNumber(env: NodeJS.ProcessEnv, name: string, min: number): number | undefined {
  const value = envValue(env, name);
  if (value === undefined) return undefined;
  return parseNumber(name, value, min);
}

/** `value` as a finite decimal number of `name` at least `min`. */
export function parseNumber(name: string, value: string, min: number): number {
  const text = value.trim();
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(text)) {
    throw new ConfigurationError(`${name} must be a finite number of at least ${min}, got ${JSON.stringify(value)}`);
  }
  const number = Number(text);
  if (!Number.isFinite(number) || number < min) {
    throw new ConfigurationError(`${name} must be a finite number of at least ${min}, got ${JSON.stringify(value)}`);
  }
  return number;
}

/** The unit form of a duration's canonical `_MS` name: the name without `_MS`. */
export function unitFormOf(msName: string): string {
  return msName.endsWith('_MS') ? msName.slice(0, -3) : msName;
}

/** Bounds a duration must satisfy, and the name of what it is called. */
export interface DurationBounds {
  readonly min?: number;
  readonly max?: number;
  readonly what?: string;
}

/**
 * The duration of the row whose canonical name is `msName` (ending `_MS`), read from it or from
 * its unit form; undefined when neither is set. The result is in milliseconds.
 */
export function envDuration(env: NodeJS.ProcessEnv, msName: string, bounds: DurationBounds = {}): number | undefined {
  const unitName = unitFormOf(msName);
  const canonical = envValue(env, msName);
  const unit = envValue(env, unitName);
  if (canonical !== undefined && unit !== undefined) {
    throw new ConfigurationError(`${msName} and ${unitName} are both set: a duration is set once, in one of its forms`);
  }
  if (canonical !== undefined) {
    if (!/^[0-9]+$/.test(canonical)) {
      throw new ConfigurationError(
        `${msName} must be a whole number of milliseconds (the unit form is ${unitName}), got ${JSON.stringify(canonical)}`,
      );
    }
    const value = BigInt(canonical);
    const max = bounds.max ?? Number.MAX_SAFE_INTEGER;
    if (value > BigInt(max)) {
      throw new ConfigurationError(durationOutOfBounds(msName, canonical, max, bounds));
    }
    return checkDurationName(msName, canonical, Number(value), bounds);
  }
  if (unit !== undefined) {
    const match = /^([0-9]+)(ms|s|m|h|d)?$/.exec(unit);
    if (match === null) {
      throw new ConfigurationError(
        `${unitName} must be a duration: an integer with ms, s, m, h or d (a bare integer is milliseconds), got ${JSON.stringify(unit)}`,
      );
    }
    const amount = BigInt(match[1] as string);
    const unitName2 = match[2] ?? 'ms';
    const factor = unitFactor(unitName2);
    const value = amount * BigInt(factor);
    const max = bounds.max ?? Number.MAX_SAFE_INTEGER;
    if (value > BigInt(max)) {
      throw new ConfigurationError(durationOutOfBounds(unitName, unit, max, bounds));
    }
    return checkDurationName(unitName, unit, Number(value), bounds);
  }
  return undefined;
}

function unitFactor(unit: string): number {
  switch (unit) {
    case 'ms':
      return 1;
    case 's':
      return 1000;
    case 'm':
      return 60_000;
    case 'h':
      return 3_600_000;
    case 'd':
      return 86_400_000;
    default:
      throw new TypeError(`unknown duration unit ${unit}`);
  }
}

function durationOutOfBounds(name: string, raw: string, max: number, bounds: DurationBounds): string {
  if (bounds.what !== undefined) {
    return `${name} is ${JSON.stringify(raw)}: ${bounds.what}`;
  }
  return `${name} must be at most ${max} milliseconds, got ${JSON.stringify(raw)}`;
}

function checkDurationName(name: string, raw: string, value: number, bounds: DurationBounds): number {
  const min = bounds.min ?? 0;
  const max = bounds.max ?? Number.MAX_SAFE_INTEGER;
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    if (bounds.what !== undefined) {
      throw new ConfigurationError(`${name} is ${JSON.stringify(raw)}: ${bounds.what}`);
    }
    throw new ConfigurationError(
      `${name} must be a whole number of milliseconds from ${min} to ${max}, got ${JSON.stringify(raw)}`,
    );
  }
  return value;
}

/**
 * A map of `name`: `key=value` entries separated by commas, keys and values trimmed, keys keeping
 * their case, empty entries skipped. Undefined when the variable is unset or blank.
 */
export function envMap(env: NodeJS.ProcessEnv, name: string): Readonly<Record<string, string>> | undefined {
  const value = envValue(env, name);
  if (value === undefined) return undefined;
  const entries: Record<string, string> = {};
  for (const part of value.split(',')) {
    const entry = part.trim();
    if (entry === '') continue;
    const separator = entry.indexOf('=');
    if (separator === -1) {
      throw new ConfigurationError(
        `${name} has a bad entry ${JSON.stringify(entry)}: an entry is key=value, got ${JSON.stringify(value)}`,
      );
    }
    const key = entry.slice(0, separator).trim();
    if (key === '') {
      throw new ConfigurationError(
        `${name} has an entry without a key ${JSON.stringify(entry)}: an entry is key=value, got ${JSON.stringify(value)}`,
      );
    }
    const entryValue = entry.slice(separator + 1).trim();
    setOwn(entries, key, entryValue);
  }
  return entries;
}

/** A map of `name` whose values are base-10 integers within `[min, max]`; keys keep their case. */
export function envIntegerMap(
  env: NodeJS.ProcessEnv,
  name: string,
  min: number,
  max: number,
): Readonly<Record<string, number>> | undefined {
  const raw = envMap(env, name);
  if (raw === undefined) return undefined;
  const entries: Record<string, number> = {};
  for (const [key, value] of Object.entries(raw)) {
    const text = value.trim();
    if (!/^-?[0-9]+$/.test(text)) {
      throw new ConfigurationError(
        `${name} entry ${JSON.stringify(`${key}=${value}`)} must have an integer value from ${min} to ${max}, got ${JSON.stringify(`${key}=${value}`)}`,
      );
    }
    const parsed = BigInt(text);
    if (parsed < BigInt(min) || parsed > BigInt(max)) {
      throw new ConfigurationError(
        `${name} entry ${JSON.stringify(`${key}=${value}`)} must have an integer value from ${min} to ${max}, got ${JSON.stringify(`${key}=${value}`)}`,
      );
    }
    setOwn(entries, key, Number(parsed));
  }
  return entries;
}

/**
 * Refuses every `(old, replacement)` whose old name is set (not blank), naming each and its
 * replacement in one text.
 */
export function refuseOldNames(env: NodeJS.ProcessEnv, oldNames: readonly (readonly [string, string])[]): void {
  const set: string[] = [];
  for (const [old, replacement] of oldNames) {
    if (envValue(env, old) !== undefined) {
      set.push(`${old} is no longer read, use ${replacement}`);
    }
  }
  if (set.length > 0) {
    throw new ConfigurationError(set.join('; '));
  }
}
