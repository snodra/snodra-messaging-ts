/**
 * A duration as every official library writes it in an error or log text
 * (`library-authors/protocol.md`, Durations in texts): an integer and a unit with no space, in
 * the largest unit among `ms`, `s`, `m`, `h` and `d` that holds it exactly (`300ms`, `5s`, `2m`,
 * `90s`, `1d`). Zero, and anything below 1 ms (truncated to whole milliseconds), is `0ms`.
 */
export function durationText(millis: number): string {
  const whole = Math.trunc(millis);
  if (whole === 0) {
    return '0ms';
  }
  const sign = whole < 0 ? '-' : '';
  const value = Math.abs(whole);
  for (const [unit, size] of [
    ['d', 86_400_000],
    ['h', 3_600_000],
    ['m', 60_000],
    ['s', 1_000],
  ] as const) {
    if (value % size === 0) {
      return `${sign}${value / size}${unit}`;
    }
  }
  return `${sign}${value}ms`;
}
