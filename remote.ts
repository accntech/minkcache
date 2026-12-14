import { isIP } from 'node:net';
import { Redis, ReplyError, type RedisOptions } from 'ioredis';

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

function endpoint(raw: string | undefined): RedisOptions {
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

export function createRemote(url: string | undefined, reportConnection: () => void) {
  const options = endpoint(url);
  let client: Redis | undefined;
  let opening: Promise<Redis> | undefined;
  let closed = false;
  let retryAt = 0;
  const circuitOpen = () => Date.now() < retryAt;

  function retire(c: Redis) {
    if (client !== c) return;
    client = undefined;
    opening = undefined;
    retryAt = Date.now() + 1000;
    c.disconnect();
  }

  async function connect(): Promise<Redis> {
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
    let timer: ReturnType<typeof setTimeout>;
    const deadline = new Promise<never>((_, reject) => {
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

  async function command<T>(send: (c: Redis) => Promise<T>) {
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
    read: (key: string, token: string, limit: number) =>
      command(c => c.eval(acquire, 1, key, token, String(limit))),
    finish: (key: string, token: string, data: string, ttl: number) =>
      command(c => c.eval(finish, 1, key, token, data, String(ttl))),
    invalidate: (key: string) => command(c => c.del(key)),
    close() {
      closed = true;
      if (client) retire(client);
    }
  };
}
