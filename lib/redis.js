import net from "net";

export const DEFAULT_REDIS_URL =
  process.env.REDIS_URL ||
  "redis://default:unqf4NexQ1MSl2EnpTJ7bPqG8eXutzaD@bronze-mom-milk-41660.db.redis.io:15708";

const CRLF = Buffer.from("\r\n");
const clientPool = new Map();

function parseRedisUrl(urlStr) {
  if (!urlStr) return null;
  try {
    const parsed = new URL(urlStr);
    return {
      host: parsed.hostname || "127.0.0.1",
      port: parseInt(parsed.port || "6379", 10),
      username: parsed.username || "default",
      password: parsed.password || null,
    };
  } catch {
    return null;
  }
}

function encodeResp(args) {
  let res = `*${args.length}\r\n`;
  for (const a of args) {
    const s = a === null || a === undefined ? "" : String(a);
    res += `$${Buffer.byteLength(s)}\r\n${s}\r\n`;
  }
  return res;
}

function parseOneResp(buf) {
  if (!buf || buf.length < 3) return null;
  const type = String.fromCharCode(buf[0]);
  const idx = buf.indexOf(CRLF);
  if (idx === -1) return null;

  const line = buf.subarray(1, idx).toString("utf-8");

  if (type === "+") return { value: line, consumed: idx + 2 };
  if (type === "-") return { error: line, consumed: idx + 2 };
  if (type === ":") return { value: parseInt(line, 10), consumed: idx + 2 };
  if (type === "$") {
    const len = parseInt(line, 10);
    if (len === -1) return { value: null, consumed: idx + 2 };
    const start = idx + 2;
    const end = start + len;
    if (buf.length < end + 2) return null;
    const val = buf.subarray(start, end).toString("utf-8");
    return { value: val, consumed: end + 2 };
  }
  if (type === "*") {
    const count = parseInt(line, 10);
    if (count === -1) return { value: null, consumed: idx + 2 };
    let offset = idx + 2;
    const arr = [];
    for (let i = 0; i < count; i++) {
      const sub = parseOneResp(buf.subarray(offset));
      if (sub === null) return null;
      arr.push(sub.value);
      offset += sub.consumed;
    }
    return { value: arr, consumed: offset };
  }

  return { value: line, consumed: idx + 2 };
}

function createRedisClient(urlStr) {
  const config = parseRedisUrl(urlStr);
  let socket = null;
  let isConnected = false;
  let isConnecting = false;
  const pendingQueue = [];
  let reconnectTimer = null;

  function flushQueue() {
    for (const item of pendingQueue) {
      if (!item.sent && isConnected && socket) {
        socket.write(item.payload);
        item.sent = true;
      }
    }
  }

  function cleanup(errMsg = "Redis connection closed") {
    isConnected = false;
    isConnecting = false;
    if (socket) {
      try {
        socket.destroy();
      } catch {}
      socket = null;
    }
    while (pendingQueue.length > 0) {
      const pending = pendingQueue.shift();
      if (pending.sent) {
        pending.reject(new Error(errMsg));
      } else {
        pendingQueue.unshift(pending);
        break;
      }
    }
  }

  function scheduleReconnect() {
    if (!config || reconnectTimer) return;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connect();
    }, 5000);
    reconnectTimer.unref?.();
  }

  function connect() {
    if (!config || isConnected || isConnecting) return;
    isConnecting = true;

    try {
      let isAuthed = !config.password;
      socket = net.createConnection({ host: config.host, port: config.port }, () => {
        socket.setKeepAlive(true, 5000);
        if (config.password) {
          const authCmd = config.username
            ? ["AUTH", config.username, config.password]
            : ["AUTH", config.password];
          socket.write(encodeResp(authCmd));
        } else {
          isAuthed = true;
          isConnected = true;
          isConnecting = false;
          flushQueue();
        }
      });

      let buffer = Buffer.alloc(0);
      socket.on("data", (chunk) => {
        buffer = Buffer.concat([buffer, chunk]);
        if (!isAuthed) {
          const authRes = parseOneResp(buffer);
          if (authRes !== null) {
            buffer = buffer.subarray(authRes.consumed);
            isAuthed = true;
            isConnected = true;
            isConnecting = false;
            flushQueue();
          }
        }
        while (buffer.length > 0 && pendingQueue.length > 0) {
          const item = pendingQueue[0];
          const res = parseOneResp(buffer);
          if (res === null) break;
          buffer = buffer.subarray(res.consumed);
          pendingQueue.shift();
          if (res.error) item.reject(new Error(res.error));
          else item.resolve(res.value);
        }
      });

      socket.on("error", () => cleanup());
      socket.on("close", () => {
        cleanup();
        scheduleReconnect();
      });
      socket.on("end", () => {
        cleanup();
        scheduleReconnect();
      });
    } catch {
      cleanup();
      scheduleReconnect();
    }
  }

  function command(args, timeoutMs = 6000) {
    return new Promise((resolve, reject) => {
      if (!config) return reject(new Error("Redis not configured"));
      if (!isConnected && !isConnecting) connect();

      const payload = encodeResp(args);
      const item = { args, payload, sent: false, resolve, reject };

      const origResolve = resolve;
      const origReject = reject;

      const timer = setTimeout(() => {
        const idx = pendingQueue.indexOf(item);
        if (idx !== -1) pendingQueue.splice(idx, 1);
        if (item.sent) {
          cleanup("Redis command timed out");
          scheduleReconnect();
        }
        origReject(new Error("Redis command timed out"));
      }, timeoutMs);
      timer.unref?.();

      item.resolve = (val) => {
        clearTimeout(timer);
        origResolve(val);
      };
      item.reject = (err) => {
        clearTimeout(timer);
        origReject(err);
      };

      pendingQueue.push(item);
      if (isConnected && socket) {
        socket.write(payload);
        item.sent = true;
      }
    });
  }

  return {
    command,
    async setNxExpire(key, ttlSeconds = 86400) {
      try {
        const res = await command(["SET", key, "1", "NX", "EX", String(ttlSeconds)]);
        return res === "OK";
      } catch {
        return null;
      }
    },
    async del(key) {
      try {
        return await command(["DEL", key]);
      } catch {
        return false;
      }
    },
    async rPush(key, value) {
      try {
        const str = typeof value === "object" ? JSON.stringify(value) : String(value);
        return await command(["RPUSH", key, str]);
      } catch {
        return null;
      }
    },
    async lPush(key, value) {
      try {
        const str = typeof value === "object" ? JSON.stringify(value) : String(value);
        return await command(["LPUSH", key, str]);
      } catch {
        return null;
      }
    },
    async lPop(key) {
      try {
        const val = await command(["LPOP", key]);
        if (!val) return null;
        try {
          return JSON.parse(val);
        } catch {
          return val;
        }
      } catch {
        return null;
      }
    },
    async lLen(key) {
      try {
        const n = await command(["LLEN", key]);
        return typeof n === "number" ? n : 0;
      } catch {
        return 0;
      }
    },
    async lTrim(key, start, stop) {
      try {
        return await command(["LTRIM", key, String(start), String(stop)]);
      } catch {
        return false;
      }
    },
    async lRange(key, start = 0, stop = 99) {
      try {
        const arr = await command(["LRANGE", key, String(start), String(stop)]);
        if (!Array.isArray(arr)) return null;
        return arr.map((v) => {
          try {
            return JSON.parse(v);
          } catch {
            return v;
          }
        });
      } catch {
        return null;
      }
    },
  };
}

export function getRedisClient(urlStr = DEFAULT_REDIS_URL) {
  const effectiveUrl = urlStr || DEFAULT_REDIS_URL;
  let client = clientPool.get(effectiveUrl);
  if (!client) {
    client = createRedisClient(effectiveUrl);
    clientPool.set(effectiveUrl, client);
  }
  return client;
}
