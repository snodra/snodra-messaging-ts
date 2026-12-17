import { setOwn } from './internal/record.js';

/**
 * The hand-written message shape builder.
 *
 * It offers exactly the field table of the public library-author specification
 * (`contracts.md`, "The generated schema"): a string, an integer, a number, a boolean, a
 * timestamp, a UUID, bytes, an array, a set, a string-keyed map, a string enum, a nested
 * object, any JSON value, nullable and optional. Nothing else can be expressed, so a shape
 * outside the generated subset is refused by construction.
 *
 * A shape is a value: `t.object({...})` carries the field table, `t.Infer<typeof M>` gives the
 * TypeScript type of the message it describes, and the JSON Schema is generated from the same
 * value by `message()`. Shapes are frozen and copied when built, so a later mutation of the
 * caller's object cannot change a schema that was already generated.
 */
export class t {
  private constructor() {}

  /** A string. */
  static string(): t.StringShape {
    return STRING;
  }

  /** An integer, held as a JavaScript `number` in the safe range (never rounded). */
  static integer(): t.IntegerShape {
    return INTEGER;
  }

  /**
   * A 64-bit signed integer, held as a `bigint` with every digit exact and written as the same
   * JSON integer token every other library writes (the wire bytes do not change). Opt-in: a plain
   * `t.integer()` stays a JavaScript number and refuses values beyond ±(2^53−1).
   */
  static int64(): t.Int64Shape {
    return INT64;
  }

  /** Any finite number. */
  static number(): t.NumberShape {
    return NUMBER;
  }

  /** A boolean. */
  static boolean(): t.BooleanShape {
    return BOOLEAN;
  }

  /** A timestamp, held as a `Date` and written as an ISO 8601 string in UTC. */
  static timestamp(): t.TimestampShape {
    return TIMESTAMP;
  }

  /** A UUID, held as a string. */
  static uuid(): t.UuidShape {
    return UUID;
  }

  /** Bytes, held as a `Uint8Array` and written as base64 text. */
  static bytes(): t.BytesShape {
    return BYTES;
  }

  /** A list of `item`. */
  static array<Item extends t.Shape>(item: Item): t.ArrayShape<Item> {
    assertShape(item, 't.array');
    return Object.freeze({ kind: 'array', item });
  }

  /** A set of `item`, written as an array with `uniqueItems`. */
  static set<Item extends t.Shape>(item: Item): t.SetShape<Item> {
    assertShape(item, 't.set');
    return Object.freeze({ kind: 'set', item });
  }

  /** A map from a string key to `value`. */
  static map<Value extends t.Shape>(value: Value): t.MapShape<Value> {
    assertShape(value, 't.map');
    return Object.freeze({ kind: 'map', value });
  }

  /** A string enum whose values are written in declaration order. */
  static enum<const Values extends readonly string[]>(values: Values): t.EnumShape<Values> {
    if (!Array.isArray(values) || values.length === 0) {
      throw new TypeError('t.enum needs at least one value');
    }
    const seen = new Set<string>();
    for (const value of values) {
      if (typeof value !== 'string') throw new TypeError('t.enum values must be strings');
      if (seen.has(value)) throw new TypeError(`t.enum value ${JSON.stringify(value)} is repeated`);
      seen.add(value);
    }
    return Object.freeze({ kind: 'enum', values: Object.freeze([...values]) }) as t.EnumShape<Values>;
  }

  /** A nested object with the declared fields. */
  static object<Fields extends Record<string, t.Shape>>(fields: Fields): t.ObjectShape<Fields> {
    if (fields === null || typeof fields !== 'object' || Array.isArray(fields)) {
      throw new TypeError('t.object needs a field record');
    }
    const copy: Record<string, t.Shape> = {};
    for (const [name, field] of Object.entries(fields)) {
      assertShape(field, `t.object field ${JSON.stringify(name)}`);
      setOwn(copy, name, field);
    }
    return Object.freeze({ kind: 'object', fields: Object.freeze(copy) }) as t.ObjectShape<Fields>;
  }

  /** Any JSON value, written as it is. */
  static anyJson(): t.AnyJsonShape {
    return ANY_JSON;
  }

  /** `inner`, or `null`. A nullable field is also optional in the generated schema. */
  static nullable<Inner extends t.Shape>(inner: Inner): t.NullableShape<Inner> {
    assertShape(inner, 't.nullable');
    return Object.freeze({ kind: 'nullable', inner });
  }

  /** `inner`, or absent (a field with a default). */
  static optional<Inner extends t.Shape>(inner: Inner): t.OptionalShape<Inner> {
    assertShape(inner, 't.optional');
    return Object.freeze({ kind: 'optional', inner });
  }
}

export namespace t {
  /** A JSON value, as `t.anyJson()` holds it. */
  export type JsonValue = null | boolean | number | string | JsonValue[] | { readonly [key: string]: JsonValue };

  export interface StringShape {
    readonly kind: 'string';
  }

  export interface IntegerShape {
    readonly kind: 'integer';
  }

  export interface Int64Shape {
    readonly kind: 'int64';
  }

  export interface NumberShape {
    readonly kind: 'number';
  }

  export interface BooleanShape {
    readonly kind: 'boolean';
  }

  export interface TimestampShape {
    readonly kind: 'timestamp';
  }

  export interface UuidShape {
    readonly kind: 'uuid';
  }

  export interface BytesShape {
    readonly kind: 'bytes';
  }

  export interface ArrayShape<Item extends Shape = Shape> {
    readonly kind: 'array';
    readonly item: Item;
  }

  export interface SetShape<Item extends Shape = Shape> {
    readonly kind: 'set';
    readonly item: Item;
  }

  export interface MapShape<Value extends Shape = Shape> {
    readonly kind: 'map';
    readonly value: Value;
  }

  export interface EnumShape<Values extends readonly string[] = readonly string[]> {
    readonly kind: 'enum';
    readonly values: Values;
  }

  export interface ObjectShape<Fields extends Record<string, Shape> = Record<string, Shape>> {
    readonly kind: 'object';
    readonly fields: Fields;
  }

  export interface AnyJsonShape {
    readonly kind: 'anyJson';
  }

  export interface NullableShape<Inner extends Shape = Shape> {
    readonly kind: 'nullable';
    readonly inner: Inner;
  }

  export interface OptionalShape<Inner extends Shape = Shape> {
    readonly kind: 'optional';
    readonly inner: Inner;
  }

  /** Every shape the builder can produce. */
  export type Shape =
    | StringShape
    | IntegerShape
    | Int64Shape
    | NumberShape
    | BooleanShape
    | TimestampShape
    | UuidShape
    | BytesShape
    | ArrayShape
    | SetShape
    | MapShape
    | EnumShape
    | ObjectShape
    | AnyJsonShape
    | NullableShape
    | OptionalShape;

  /** A field whose value may be absent: an `optional` wrapper or a `nullable` one. */
  export type OptionalField<Field extends Shape> = true extends (
    Field extends OptionalShape | NullableShape
      ? true
      : false
  )
    ? true
    : false;

  type FieldValue<Field extends Shape> =
    Field extends OptionalShape<infer Inner> ? InferShape<Inner> : InferShape<Field>;

  /** The object a field record describes, with nullable and optional fields marked optional. */
  export type ObjectValue<Fields extends Record<string, Shape>> = {
    [Name in keyof Fields as OptionalField<Fields[Name]> extends true ? never : Name]: InferShape<Fields[Name]>;
  } & {
    [Name in keyof Fields as OptionalField<Fields[Name]> extends true ? Name : never]?: FieldValue<Fields[Name]>;
  };

  /** The TypeScript type of a shape. */
  export type InferShape<ShapeType> = ShapeType extends StringShape
    ? string
    : ShapeType extends IntegerShape
      ? number
      : ShapeType extends Int64Shape
        ? bigint
        : ShapeType extends NumberShape
          ? number
          : ShapeType extends BooleanShape
            ? boolean
            : ShapeType extends TimestampShape
              ? Date
              : ShapeType extends UuidShape
                ? string
                : ShapeType extends BytesShape
                  ? Uint8Array
                  : ShapeType extends ArrayShape<infer Item>
                    ? InferShape<Item>[]
                    : ShapeType extends SetShape<infer Item>
                      ? Set<InferShape<Item>>
                      : ShapeType extends MapShape<infer Value>
                        ? Record<string, InferShape<Value>>
                        : ShapeType extends EnumShape<infer Values>
                          ? Values[number]
                          : ShapeType extends ObjectShape<infer Fields>
                            ? ObjectValue<Fields>
                            : ShapeType extends AnyJsonShape
                              ? JsonValue
                              : ShapeType extends NullableShape<infer Inner>
                                ? InferShape<Inner> | null
                                : ShapeType extends OptionalShape<infer Inner>
                                  ? InferShape<Inner> | undefined
                                  : never;

  /**
   * The TypeScript type of a message definition (`t.Infer<typeof PlaceOrder>`) or of a shape
   * (`t.Infer<typeof PlaceOrder.shape>`).
   */
  export type Infer<Definition> = Definition extends { readonly shape: infer ShapeType extends Shape }
    ? InferShape<ShapeType>
    : Definition extends Shape
      ? InferShape<Definition>
      : never;
}

const STRING: t.StringShape = Object.freeze({ kind: 'string' });
const INTEGER: t.IntegerShape = Object.freeze({ kind: 'integer' });
const INT64: t.Int64Shape = Object.freeze({ kind: 'int64' });
const NUMBER: t.NumberShape = Object.freeze({ kind: 'number' });
const BOOLEAN: t.BooleanShape = Object.freeze({ kind: 'boolean' });
const TIMESTAMP: t.TimestampShape = Object.freeze({ kind: 'timestamp' });
const UUID: t.UuidShape = Object.freeze({ kind: 'uuid' });
const BYTES: t.BytesShape = Object.freeze({ kind: 'bytes' });
const ANY_JSON: t.AnyJsonShape = Object.freeze({ kind: 'anyJson' });

function assertShape(value: unknown, where: string): asserts value is t.Shape {
  if (value === null || typeof value !== 'object' || typeof (value as { kind?: unknown }).kind !== 'string') {
    throw new TypeError(`${where} needs a shape`);
  }
}
