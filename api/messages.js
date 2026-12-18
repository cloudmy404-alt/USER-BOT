import { getActiveBots, getConfig } from "../lib/config.js";
import { fetchSources } from "../lib/panels.js";
import { getRedisClient } from "../lib/redis.js";

const PARENT_FEED_KEY = "otp:parent:live:feed";

export default async function handler(req, res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Cache-Control", "public, s-maxage=1, stale-while-revalidate=2");

  const limit = Math.min(Math.max(parseInt(req.query?.limit || "100", 10) || 100, 1), 300);
  const { parentRedisUrl } = getConfig();
  const activeBots = getActiveBots();
  const botParam = req.query?.bot;

  // Optional single-bot filter: /api/sms?bot=bot1
  if (botParam && botParam !== "all") {
    const bot = activeBots.find((b) => b.id === botParam);
    if (!bot) return res.status(200).json([]);

    const items = await getRedisClient(bot.redisUrl)
      .lRange(`otp:${bot.id}:live:feed`, 0, limit - 1)
      .catch(() => null);

    if (Array.isArray(items) && items.length > 0) {
      const clean = items
        .filter((x) => x && x.otp)
        .map(({ number, service, otp, sms }) => ({ number, service, otp, sms }));
      return res.status(200).json(clean);
    }

    const { items: live } = await fetchSources(bot.sources, { useCooldown: false });
    return res.status(200).json(live.slice(0, limit).map((e) => e.clean));
  }

  // Primary Parent Pipeline: Single ultra-fast read from Parent Redis (all bots 1..N mixed)
  const parentItems = await getRedisClient(parentRedisUrl)
    .lRange(PARENT_FEED_KEY, 0, limit - 1)
    .catch(() => null);

  if (Array.isArray(parentItems) && parentItems.length > 0) {
    const clean = parentItems
      .filter((x) => x && x.otp)
      .map(({ number, service, otp, sms }) => ({ number, service, otp, sms }));
    return res.status(200).json(clean);
  }

  // Fallback: Live parallel fetch across all active bots
  const allSources = activeBots.flatMap((b) => b.sources || []);
  const { items } = await fetchSources(allSources, { useCooldown: false });

  const unified = items
    .sort((a, b) => (b._ts || 0) - (a._ts || 0))
    .slice(0, limit)
    .map((entry) => entry.clean);

  return res.status(200).json(unified);
}
