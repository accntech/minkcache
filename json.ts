// Charge each JSON token against the budget before visiting the next field.
// Serialize only data properties, without calling getters or toJSON methods.
export function encode(value: unknown, limit: number): string {
  let remaining = limit;
  let text = '';
  function append(token: string) {
    remaining -= Buffer.byteLength(token);
    if (remaining < 0) throw Error('Cache value too large');
    text += token;
  }
  function string(s: string) {
    if (s.length + 2 > remaining) throw Error('Cache string too large');
    append(JSON.stringify(s));
  }
  function field(obj: object, key: string | number, depth: number) {
    const desc = Object.getOwnPropertyDescriptor(obj, key);
    if (!desc || !('value' in desc)) throw Error('Expected data property');
    visit(desc.value, depth + 1);
  }
  function visit(x: unknown, depth: number) {
    if (depth > 64) throw Error('Cache value too deep');
    if (typeof x === 'string') return string(x);
    if (x === null || typeof x === 'boolean' ||
        (typeof x === 'number' && Number.isFinite(x) && !Object.is(x, -0))) {
      return append(String(x));
    }
    if (Array.isArray(x)) {
      if (x.length > remaining / 2) throw Error('Cache array too large');
      append('[');
      for (let i = 0; i < x.length; i++) {
        if (i) append(',');
        field(x, i, depth);
      }
      return append(']');
    }
    if (typeof x !== 'object' || Object.getPrototypeOf(x) !== Object.prototype) {
      throw Error('Expected plain JSON');
    }
    append('{');
    let first = true;
    for (const key in x) {
      if (!Object.hasOwn(x, key)) continue;
      if (!first) append(',');
      first = false;
      string(key);
      append(':');
      field(x, key, depth);
    }
    append('}');
  }
  try {
    visit(value, 0);
    return text;
  } catch { return ''; }
}
