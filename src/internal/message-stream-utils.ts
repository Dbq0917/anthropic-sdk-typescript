import { partialParse } from '../_vendor/partial-json-parser/parser';

export const JSON_BUF_PROPERTY = '__json_buf';

/**
 * A deeply read-only view of a streamed message snapshot. The message stream
 * publishes broken-turn residuals through this type so callers can share the
 * fragment without being able to mutate the accumulator's state.
 */
export type DeepReadonly<T> =
  T extends (...args: never[]) => unknown ? T
  : T extends object ? { readonly [Key in keyof T]: DeepReadonly<T[Key]> }
  : T;

/**
 * Detaches an accumulated stream snapshot from the live accumulator and freezes
 * every nested object and array.
 *
 * The accumulator folds each delta into the current snapshot incrementally, so
 * capturing a fragment only copies that one current copy — it never replays
 * the event stream or rescans already finalized messages.
 */
export function freezeMessageSnapshot<T>(snapshot: T): DeepReadonly<T> {
  return detachAndFreeze(snapshot) as DeepReadonly<T>;
}

function detachAndFreeze<T>(value: T): T {
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (Array.isArray(value)) {
    const copy = value.map((item) => detachAndFreeze(item));
    return Object.freeze(copy) as T;
  }
  const copy: Record<string, unknown> = {};
  for (const key of Object.keys(value as Record<string, unknown>)) {
    copy[key] = detachAndFreeze((value as Record<string, unknown>)[key]);
  }
  return Object.freeze(copy) as T;
}

/**
 * Copies a tool-use block with an updated `__json_buf`, installing `.input` as
 * a memoized getter so the partial-JSON parse happens on first read instead of
 * on every delta.
 */
export function withLazyInput<T extends { input: unknown }>(prev: T, jsonBuf: string): T {
  const next = {} as T;
  for (const key of Object.keys(prev) as (keyof T)[]) {
    if (key !== 'input') next[key] = prev[key];
  }
  Object.defineProperty(next, JSON_BUF_PROPERTY, { value: jsonBuf, enumerable: false, writable: true });
  let input: unknown;
  let parsed = false;
  Object.defineProperty(next, 'input', {
    enumerable: true,
    configurable: true,
    get() {
      if (!parsed) {
        input = jsonBuf ? partialParse(jsonBuf) : {};
        parsed = true;
      }
      return input;
    },
  });
  return next;
}
