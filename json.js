// Charge each JSON token against the budget before visiting the next field.
// Serialize only data properties, without calling getters or toJSON methods.
/**
 * @param {unknown} value Loader result to encode.
 * @param {number} limit Maximum UTF-8 bytes in the encoded value.
 * @returns {string} JSON text, or an empty string when the value cannot be cached.
 */
export function encode(value, limit) {
  let remaining = limit;
  let text = '';
  /** @param {string} token */
  function append(token) {
    remaining -= Buffer.byteLength(token);
    if (remaining < 0) throw Error('Cache value too large');
    text += token;
  }
  /** @param {string} s */
  function string(s) {
    if (s.length + 2 > remaining) throw Error('Cache string too large');
    append(JSON.stringify(s));
  }
  /**
   * @param {object} obj
   * @param {string | number} key
   * @param {number} depth
   */
  function field(obj, key, depth) {
    const desc = Object.getOwnPropertyDescriptor(obj, key);
    if (!desc || !('value' in desc)) throw Error('Expected data property');
    visit(desc.value, depth + 1);
  }
  /**
   * @param {unknown} x
   * @param {number} depth
   * @returns {void}
   */
  function visit(x, depth) {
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
