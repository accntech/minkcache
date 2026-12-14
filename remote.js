import { isIP } from 'node:net';
import { Redis, ReplyError } from 'ioredis';

// Check the size in the same script as GET. Even a very small reader must
// recognize a reservation (a '!' and UUID), but never receive oversized JSON.
const acquire = `
local n = redis.call('STRLEN', KEYS[1])
if n > tonumber(ARGV[2]) and n ~= #ARGV[1] then return -1 end
local v = redis.call('GET', KEYS[1])
if v then
  if n > tonumber(ARGV[2]) and string.sub(v,1,1) ~= '!' then return -1 end
  return v
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', 15000)
return ARGV[1]`;

const finish = `
if redis.call('STRLEN', KEYS[1]) ~= #ARGV[1] then return 0 end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] == '' then return redis.call('DEL', KEYS[1]) end
return redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])`;

/**
 * @param {string | undefined} raw
 * @returns {import('ioredis').RedisOptions}
 */
function endpoint(raw) {
  if (!raw) throw Error('Provide redisUrl for Redis or Valkey');
  try {
    const url = new URL(raw);
    const secure = url.protocol === 'rediss:';
    if ((!secure && url.protocol !== 'redis:') || !url.hostname || /[?#\s]/.test(raw) ||
        !/^\/?[0-9]*$/.test(url.pathname) || url.port === '0') throw Error();
    let host = url.hostname.replace(/^\[|\]$/g, '');
    if (!secure && host.toLowerCase() === 'localhost') host = '127.0.0.1';
    if (!secure && host !== '::1' && !(isIP(host) === 4 && host.startsWith('127.'))) throw Error();
    const db = Number(url.pathname.slice(1));
    if (!Number.isSafeInteger(db)) throw Error();
    return {
      host, port: Number(url.port || 6379), db,
      username: decodeURIComponent(url.username) || undefined,
      password: decodeURIComponent(url.password) || undefined,
      tls: secure ? { rejectUnauthorized: true, servername: isIP(host) ? undefined : host } : undefined
    };
  } catch {
    // Parsing errors can include credentials. Never propagate the input.
    throw Error('Invalid redisUrl. Use rediss:// outside loopback and omit query options and fragments');
  }
}

/**
 * Create a lazy connection shared by remote reads, fills and invalidations.
 * @param {string | undefined} url
 * @param {() => void} reportConnection
 */
export function createRemote(url, reportConnection) {
  const options = endpoint(url);
  /** @type {Redis | undefined} */
  let client;
  /** @type {Promise<Redis> | undefined} */
  let opening;
  let closed = false;
  let retryAt = 0;
  const circuitOpen = () => Date.now() < retryAt;

  /** @param {Redis} c */
  function retire(c) {
    if (client !== c) return;
    client = undefined;
    opening = undefined;
    retryAt = Date.now() + 1000;
    c.disconnect();
  }

  /** @returns {Promise<Redis>} */
  async function connect() {
    if (closed || circuitOpen()) throw Error('Remote cache unavailable');
    if (opening) return opening;
    if (client?.status === 'ready') return client;
    const c = client = new Redis({
      ...options, lazyConnect: true, connectTimeout: 500, commandTimeout: 250, socketTimeout: 500,
      enableOfflineQueue: false, autoResendUnfulfilledCommands: false,
      maxRetriesPerRequest: 0, retryStrategy: null
    });
    c.on('error', () => { if (client === c) reportConnection(); });
    // connectTimeout ends at socket establishment. Also bound the readiness check.
    /** @type {ReturnType<typeof setTimeout>} */
    let timer;
    /** @type {Promise<never>} */
    const deadline = new Promise((_, reject) => {
      timer = setTimeout(() => reject(Error('Cache readiness timed out')), 750);
    });
    opening = Promise.race([c.connect(), deadline])
      .then(() => c)
      .catch(error => { retire(c); throw error; })
      .finally(() => {
        clearTimeout(timer);
        if (client === c) opening = undefined;
      });
    return opening;
  }

  /**
   * @template T
   * @param {(c: Redis) => Promise<T>} send
   * @returns {Promise<T>}
   */
  async function command(send) {
    const c = await connect();
    if (closed || c !== client || c.status !== 'ready') throw Error('Remote cache unavailable');
    try { return await send(c); }
    catch (error) {
      // A timed-out command remains queued until a reply arrives or the socket closes.
      if (!(error instanceof ReplyError)) retire(c);
      throw error;
    }
  }

  return {
    circuitOpen,
    /**
     * @param {string} key
     * @param {string} token
     * @param {number} limit
     */
    read: (key, token, limit) =>
      command(c => c.eval(acquire, 1, key, token, String(limit))),
    /**
     * @param {string} key
     * @param {string} token
     * @param {string} data
     * @param {number} ttl
     */
    finish: (key, token, data, ttl) =>
      command(c => c.eval(finish, 1, key, token, data, String(ttl))),
    /** @param {string} key */
    invalidate: (key) => command(c => c.del(key)),
    close() {
      closed = true;
      if (client) retire(client);
    }
  };
}
