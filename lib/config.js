import fs from "fs";
import path from "path";

let cachedConfig = null;

const DEFAULT_PARENT_REDIS_URL =
  process.env.PARENT_REDIS_URL ||
  process.env.REDIS_URL ||
  "redis://default:unqf4NexQ1MSl2EnpTJ7bPqG8eXutzaD@bronze-mom-milk-41660.db.redis.io:15708";

const DEFAULT_BOTS = [
  {
    id: "bot1",
    enabled: true,
    botToken: "9004731471:AAG6s7Krx73iUBNjCp1RxWpnZ0TIX7KNMGw",
    targetGroupId: "-1005702022680",
    channelUrl: "https://t.me/EARNINGTRICKS658",
    redisUrl:
      "redis://default:unqf4NexQ1MSl2EnpTJ7bPqG8eXutzaD@bronze-mom-milk-41660.db.redis.io:15708",
    sources: [
      {
        name: "Json1",
        apiUrl: "http://15.135.75.173:5001/api/sms",
      },
    ],
  },
];

export function getConfig() {
  if (cachedConfig) return cachedConfig;

  const configPath = path.join(process.cwd(), "config.json");
  const fileConfig = fs.existsSync(configPath)
    ? JSON.parse(fs.readFileSync(configPath, "utf-8"))
    : {};

  const bots =
    Array.isArray(fileConfig.bots) && fileConfig.bots.length > 0
      ? fileConfig.bots
      : DEFAULT_BOTS;

  const parentRedisUrl =
    process.env.PARENT_REDIS_URL ||
    fileConfig.parentRedisUrl ||
    DEFAULT_PARENT_REDIS_URL;

  cachedConfig = { parentRedisUrl, bots };
  return cachedConfig;
}

export function getActiveBots() {
  const { bots } = getConfig();
  return bots.filter(
    (b) =>
      b &&
      b.enabled !== false &&
      b.botToken &&
      b.targetGroupId &&
      Array.isArray(b.sources) &&
      b.sources.length > 0
  );
}
