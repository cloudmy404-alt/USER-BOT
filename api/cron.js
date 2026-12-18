import { getActiveBots, getConfig } from "../lib/config.js";
import { getCountryInfo } from "../lib/countries.js";
import { fetchSources } from "../lib/panels.js";
import { getRedisClient } from "../lib/redis.js";

const LOCK_KEY = "otp:lock:poll";
const PARENT_FEED_KEY = "otp:parent:live:feed";
const PARENT_FEED_CAP = 300;
const LIVE_FEED_CAP = 200;

const memSeenByBot = new Map();
const memQueueByBot = new Map();
const tgCooldownUntilByBot = new Map();
const lastAutoDeleteAtByBot = new Map();
const lastQueueCheckAtByBot = new Map();
const botHasQueued = new Map();

const MAX_SEND_PER_RUN = 30;
const DISPATCH_CONCURRENCY = 10;
const MEM_SEEN_CAP = 25000;
const MAX_MESSAGE_AGE_MS = 3 * 60 * 1000;
const AUTO_DELETE_DELAY_MS = 24 * 60 * 60 * 1000; // Auto-delete forwarded Telegram messages after 1 day
const AUTO_DELETE_CHECK_INTERVAL_MS = 15 * 1000; // Check due auto-deletes every 15s (zero idle Redis spam)
const QUEUE_SAFETY_CHECK_INTERVAL_MS = 10 * 1000; // Safety-net Redis queue check when idle
const POLL_INTERVAL_MS = 400;
const FIRST_HALF_MS = 24000;
const SECOND_HALF_MS = 35000;

function getBotKeys(botId) {
  return {
    QUEUE: `otp:${botId}:queue:pending`,
    LIVE_FEED: `otp:${botId}:live:feed`,
    SEEN_PREFIX: `otp:${botId}:seen:`,
    AUTO_DELETE: `otp:${botId}:autodelete`,
  };
}

function getMemSeen(botId) {
  let set = memSeenByBot.get(botId);
  if (!set) {
    set = new Set();
    memSeenByBot.set(botId, set);
  }
  return set;
}

function getMemQueue(botId) {
  let q = memQueueByBot.get(botId);
  if (!q) {
    q = [];
    memQueueByBot.set(botId, q);
  }
  return q;
}

function rememberSeen(memSeen, uid) {
  memSeen.add(uid);
  if (memSeen.size > MEM_SEEN_CAP) {
    const oldest = memSeen.values().next().value;
    memSeen.delete(oldest);
  }
}

function maskPhoneNumber(num) {
  if (!num) return "";
  const digits = String(num).replace(/\D/g, "");
  if (digits.length <= 6) return `+${digits}`;
  return `+${digits.slice(0, 4)}••••${digits.slice(-4)}`;
}

function escapeHtml(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function buildTelegramPayload(bot, cleanItem) {
  const { number, service, otp, sms } = cleanItem;
  const maskedNumber = maskPhoneNumber(number);
  const country = getCountryInfo(number);

  const messageText = `<b>${country.flag} ${country.name.toUpperCase()} | ${maskedNumber} | ${escapeHtml(service)}</b>\n\n<blockquote>${escapeHtml(sms)}</blockquote>`;

  const buttons = [];
  if (bot.channelUrl) {
    buttons.push([{ text: "CHANNEL", url: bot.channelUrl, style: "primary" }]);
  }
  if (otp) {
    buttons.push([{ text: otp, copy_text: { text: otp.replace(/\s+/g, "") }, style: "success" }]);
  }

  return {
    meta: { botId: bot.id, number: maskedNumber, otp, service },
    payload: {
      chat_id: bot.targetGroupId,
      text: messageText,
      parse_mode: "HTML",
      disable_web_page_preview: true,
      reply_markup: buttons.length > 0 ? { inline_keyboard: buttons } : undefined,
    },
  };
}

async function scheduleAutoDelete(bot, messageId) {
  if (!messageId || !bot.targetGroupId) return;
  const redis = getRedisClient(bot.redisUrl);
  const keys = getBotKeys(bot.id);
  const member = `${bot.targetGroupId}:${messageId}`;
  const deleteAt = Date.now() + AUTO_DELETE_DELAY_MS;
  try {
    await redis.command(["ZADD", keys.AUTO_DELETE, String(deleteAt), member]);
  } catch {
    // Fallback to in-memory timer if Redis is briefly unreachable
    const t = setTimeout(() => {
      fetch(`https://api.telegram.org/bot${bot.botToken}/deleteMessage`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ chat_id: bot.targetGroupId, message_id: messageId }),
        signal: AbortSignal.timeout(5000),
      }).catch(() => {});
    }, AUTO_DELETE_DELAY_MS);
    t.unref?.();
  }
}

async function processAutoDeletes(bot) {
  const now = Date.now();
  const lastCheck = lastAutoDeleteAtByBot.get(bot.id) || 0;
  if (now - lastCheck < AUTO_DELETE_CHECK_INTERVAL_MS) return 0;
  lastAutoDeleteAtByBot.set(bot.id, now);

  const redis = getRedisClient(bot.redisUrl);
  const keys = getBotKeys(bot.id);
  let due = [];
  try {
    const res = await redis.command([
      "ZRANGEBYSCORE",
      keys.AUTO_DELETE,
      "-inf",
      String(now),
      "LIMIT",
      "0",
      "30",
    ]);
    if (Array.isArray(res)) due = res;
  } catch {
    return 0;
  }

  if (due.length === 0) return 0;

  let deletedCount = 0;
  for (let i = 0; i < due.length; i += DISPATCH_CONCURRENCY) {
    const chunk = due.slice(i, i + DISPATCH_CONCURRENCY);
    const results = await Promise.all(
      chunk.map(async (member) => {
        const sep = String(member).lastIndexOf(":");
        if (sep === -1) return { member, remove: true, deleted: false };
        const chatId = member.slice(0, sep);
        const msgId = parseInt(member.slice(sep + 1), 10);
        if (!msgId) return { member, remove: true, deleted: false };

        try {
          const tgRes = await fetch(`https://api.telegram.org/bot${bot.botToken}/deleteMessage`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ chat_id: chatId, message_id: msgId }),
            signal: AbortSignal.timeout(5000),
          });
          const tgData = await tgRes.json();
          if (tgData.ok) return { member, remove: true, deleted: true };
          if (tgData.parameters?.retry_after) return { member, remove: false, deleted: false };
          return { member, remove: true, deleted: false };
        } catch {
          return { member, remove: false, deleted: false };
        }
      })
    );

    const toRemove = results.filter((r) => r.remove).map((r) => r.member);
    deletedCount += results.filter((r) => r.deleted).length;
    if (toRemove.length > 0) {
      await redis.command(["ZREM", keys.AUTO_DELETE, ...toRemove]).catch(() => {});
    }
  }

  return deletedCount;
}

async function sendOneToTelegram(bot, item) {
  const { meta, payload } = buildTelegramPayload(bot, item);
  try {
    const tgRes = await fetch(`https://api.telegram.org/bot${bot.botToken}/sendMessage`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(4500),
    });
    const tgData = await tgRes.json();

    if (tgData.ok) {
      if (tgData.result?.message_id) {
        scheduleAutoDelete(bot, tgData.result.message_id).catch(() => {});
      }
      return { ok: true, forwarded: { ...meta, messageId: tgData.result?.message_id } };
    }
    if (tgData.parameters?.retry_after) {
      return {
        ok: false,
        rateLimited: true,
        retryAfterSec: Number(tgData.parameters.retry_after) || 1,
        item,
      };
    }
    return { ok: false, drop: true, error: tgData.description };
  } catch {
    return { ok: false, retry: true, item };
  }
}

async function requeueFailedItems(bot, items, toFront = false) {
  if (!items || items.length === 0) return;
  const redis = getRedisClient(bot.redisUrl);
  const keys = getBotKeys(bot.id);
  const memQueue = getMemQueue(bot.id);
  botHasQueued.set(bot.id, true);

  await Promise.all(
    items.map(async (item) => {
      const pushed = toFront
        ? await redis.lPush(keys.QUEUE, item).catch(() => null)
        : await redis.rPush(keys.QUEUE, item).catch(() => null);
      if (pushed === null) {
        if (toFront) memQueue.unshift(item);
        else memQueue.push(item);
      }
    })
  );
}

async function dispatchBatchToTelegram(bot, batch) {
  const forwarded = [];
  const errors = [];
  let rateLimited = false;
  let retryAfterSec = 0;

  if (batch.length === 0) {
    return { forwarded, errors, rateLimited };
  }

  const now = Date.now();
  const cooldownUntil = tgCooldownUntilByBot.get(bot.id) || 0;
  if (cooldownUntil > now) {
    await requeueFailedItems(bot, batch, false);
    return { forwarded, errors, rateLimited: true };
  }

  for (let i = 0; i < batch.length; i += DISPATCH_CONCURRENCY) {
    const chunk = batch.slice(i, i + DISPATCH_CONCURRENCY);
    const results = await Promise.all(chunk.map((item) => sendOneToTelegram(bot, item)));
    const failed = [];

    for (const r of results) {
      if (r.ok) {
        forwarded.push(r.forwarded);
      } else if (r.rateLimited || r.retry) {
        failed.push(r.item);
        if (r.rateLimited) {
          rateLimited = true;
          if (r.retryAfterSec > retryAfterSec) retryAfterSec = r.retryAfterSec;
        }
      } else if (r.error) {
        errors.push(r.error);
      }
    }

    if (failed.length > 0) {
      await requeueFailedItems(bot, failed, true);
    }

    if (rateLimited) {
      tgCooldownUntilByBot.set(bot.id, Date.now() + Math.max(retryAfterSec, 1) * 1000);
      const remaining = batch.slice(i + DISPATCH_CONCURRENCY);
      if (remaining.length > 0) {
        await requeueFailedItems(bot, remaining, false);
      }
      break;
    }
  }

  return { forwarded, errors, rateLimited };
}

async function detectAndPublishNewItems(bot, items) {
  const redis = getRedisClient(bot.redisUrl);
  const parentRedis = getRedisClient(getConfig().parentRedisUrl);
  const keys = getBotKeys(bot.id);
  const memSeen = getMemSeen(bot.id);
  const chronological = [...items].reverse();
  const now = Date.now();

  const candidates = [];
  for (const entry of chronological) {
    const { _uid, _ts } = entry;
    if (memSeen.has(_uid)) continue;

    if (_ts !== null && now - _ts > MAX_MESSAGE_AGE_MS) {
      rememberSeen(memSeen, _uid);
      continue;
    }
    candidates.push(entry);
  }

  if (candidates.length === 0) return [];

  const checks = await Promise.all(
    candidates.map(async ({ clean, _uid }) => {
      let isNew = null;
      try {
        isNew = await redis.setNxExpire(`${keys.SEEN_PREFIX}${_uid}`, 86400);
      } catch {
        isNew = null;
      }
      if (isNew === false) {
        rememberSeen(memSeen, _uid);
        return null;
      }
      rememberSeen(memSeen, _uid);
      return { uid: _uid, clean, markedInRedis: isNew === true };
    })
  );

  const newEntries = checks.filter(Boolean);
  if (newEntries.length === 0) return [];

  // Publish immediately to Parent Link URL & Bot Live Feed (non-blocking trim in background)
  const publishPromise = Promise.all(
    newEntries.map(({ clean }) =>
      Promise.all([
        parentRedis.lPush(PARENT_FEED_KEY, clean).catch(() => null),
        redis.lPush(keys.LIVE_FEED, clean).catch(() => null),
      ])
    )
  ).then(() => {
    parentRedis.lTrim(PARENT_FEED_KEY, 0, PARENT_FEED_CAP - 1).catch(() => {});
    redis.lTrim(keys.LIVE_FEED, 0, LIVE_FEED_CAP - 1).catch(() => {});
  });

  return { newEntries, publishPromise };
}

async function drainLeftoverQueue(bot) {
  const now = Date.now();
  const cooldownUntil = tgCooldownUntilByBot.get(bot.id) || 0;
  if (cooldownUntil > now) {
    return { forwarded: [], pendingInQueue: 1, rateLimited: true };
  }

  const memQueue = getMemQueue(bot.id);
  const hasKnownQueued = botHasQueued.has(bot.id) ? botHasQueued.get(bot.id) : true; // true on boot
  const lastCheck = lastQueueCheckAtByBot.get(bot.id) || 0;

  if (!hasKnownQueued && memQueue.length === 0 && now - lastCheck < QUEUE_SAFETY_CHECK_INTERVAL_MS) {
    return { forwarded: [], pendingInQueue: 0, rateLimited: false };
  }
  lastQueueCheckAtByBot.set(bot.id, now);

  const redis = getRedisClient(bot.redisUrl);
  const keys = getBotKeys(bot.id);
  const batch = [];

  // Pull up to MAX_SEND_PER_RUN items from memQueue + Redis queue
  while (batch.length < MAX_SEND_PER_RUN && memQueue.length > 0) {
    batch.push(memQueue.shift());
  }

  const remainingSlots = MAX_SEND_PER_RUN - batch.length;
  if (remainingSlots > 0) {
    // Check queue length in 1 round-trip instead of blind lPop loops
    let qLen = 0;
    try {
      qLen = await redis.lLen(keys.QUEUE);
    } catch {
      qLen = 0;
    }

    if (qLen > 0) {
      const toPop = Math.min(qLen, remainingSlots);
      const popped = await Promise.all(
        Array.from({ length: toPop }, () => redis.lPop(keys.QUEUE).catch(() => null))
      );
      for (const item of popped) {
        if (item) batch.push(item);
      }
      botHasQueued.set(bot.id, qLen > toPop);
    } else {
      botHasQueued.set(bot.id, memQueue.length > 0);
    }
  }

  if (batch.length === 0) {
    return { forwarded: [], pendingInQueue: memQueue.length, rateLimited: false };
  }

  const { forwarded, rateLimited } = await dispatchBatchToTelegram(bot, batch);
  const pendingInQueue = memQueue.length + (botHasQueued.get(bot.id) ? 1 : 0);
  return { forwarded, pendingInQueue, rateLimited };
}

async function runBotTick(bot) {
  const { items, panelCounts } = await fetchSources(bot.sources, { useCooldown: true });

  let newEnqueued = 0;
  let directForwarded = [];
  let directErrors = [];
  let directRateLimited = false;

  if (items.length > 0) {
    const detected = await detectAndPublishNewItems(bot, items);
    if (detected && detected.newEntries?.length > 0) {
      newEnqueued = detected.newEntries.length;
      const cleanBatch = detected.newEntries.map((e) => e.clean);
      // Parent Feed Redis push + Telegram direct send run SIMULTANEOUSLY (<1s latency!)
      const [, tgRes] = await Promise.all([
        detected.publishPromise,
        dispatchBatchToTelegram(bot, cleanBatch),
      ]);
      directForwarded = tgRes.forwarded;
      directErrors = tgRes.errors || [];
      directRateLimited = tgRes.rateLimited;
    }
  }

  const [leftover, deletedCount] = await Promise.all([
    drainLeftoverQueue(bot),
    processAutoDeletes(bot),
  ]);

  const forwarded =
    leftover.forwarded.length > 0
      ? [...directForwarded, ...leftover.forwarded]
      : directForwarded;

  return {
    botId: bot.id,
    recordsFetched: items.length,
    panelCounts,
    newEnqueued,
    forwarded,
    errors: directErrors,
    deletedCount,
    pendingInQueue: leftover.pendingInQueue,
    rateLimited: directRateLimited || leftover.rateLimited,
  };
}

export async function runFastPollTick() {
  const activeBots = getActiveBots();
  if (activeBots.length === 0) {
    return {
      recordsFetched: 0,
      newEnqueued: 0,
      forwardedCount: 0,
      deletedCount: 0,
      pendingInQueue: 0,
      rateLimited: false,
      forwarded: [],
      perBot: {},
    };
  }

  const botResults = await Promise.all(activeBots.map((bot) => runBotTick(bot)));
  const perBot = {};
  const forwarded = [];
  let recordsFetched = 0;
  let newEnqueued = 0;
  let deletedCount = 0;
  let pendingInQueue = 0;
  let rateLimited = false;

  for (const r of botResults) {
    perBot[r.botId] = {
      recordsFetched: r.recordsFetched,
      panelCounts: r.panelCounts,
      newEnqueued: r.newEnqueued,
      forwardedCount: r.forwarded.length,
      errors: r.errors?.slice(0, 5) || [],
      deletedCount: r.deletedCount,
      pendingInQueue: r.pendingInQueue,
    };
    recordsFetched += r.recordsFetched;
    newEnqueued += r.newEnqueued;
    deletedCount += r.deletedCount;
    pendingInQueue += r.pendingInQueue;
    if (r.rateLimited) rateLimited = true;
    if (r.forwarded.length > 0) forwarded.push(...r.forwarded);
  }

  return {
    recordsFetched,
    newEnqueued,
    forwardedCount: forwarded.length,
    forwarded,
    deletedCount,
    pendingInQueue,
    rateLimited,
    perBot,
  };
}

function triggerSecondHalf(req) {
  const host = req.headers?.["x-forwarded-host"] || req.headers?.host;
  if (!host) return Promise.resolve();
  const proto = req.headers?.["x-forwarded-proto"] || "https";
  const url = `${proto}://${host}/poll?chain=1`;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 900);
  timer.unref?.();
  return fetch(url, {
    method: "GET",
    headers: { "x-internal-chain": "1" },
    signal: ctrl.signal,
  })
    .catch(() => {})
    .finally(() => clearTimeout(timer));
}

export default async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  const activeBots = getActiveBots();

  if (activeBots.length === 0) {
    return res.status(200).json({ ok: true, activeBots: 0, message: "No active bots configured" });
  }

  const lockRedis = getRedisClient(getConfig().parentRedisUrl);
  const isChain = req.query?.chain === "1";
  const isOnce = req.query?.once === "1";
  const loopDurationMs = isOnce ? 0 : isChain ? SECOND_HALF_MS : FIRST_HALF_MS;

  let lockAcquired = true;
  try {
    lockAcquired = await lockRedis.setNxExpire(LOCK_KEY, 40);
  } catch {
    lockAcquired = true;
  }
  if (lockAcquired === false) {
    return res.status(200).json({ ok: true, skipped: true, reason: "Active instant poll loop already running" });
  }

  const startedAt = Date.now();
  let ticks = 0;
  let totalEnqueued = 0;
  let totalDeleted = 0;
  let lastResult = null;
  const allForwarded = [];

  try {
    do {
      ticks++;
      lastResult = await runFastPollTick();
      totalEnqueued += lastResult.newEnqueued;
      totalDeleted += lastResult.deletedCount || 0;
      if (lastResult.forwarded.length > 0) {
        allForwarded.push(...lastResult.forwarded);
      }
      if (lastResult.rateLimited || isOnce) break;

      const elapsed = Date.now() - startedAt;
      if (elapsed + POLL_INTERVAL_MS >= loopDurationMs) break;
      await new Promise((r) => setTimeout(r, POLL_INTERVAL_MS));
    } while (Date.now() - startedAt < loopDurationMs);
  } catch (err) {
    try {
      await lockRedis.del(LOCK_KEY);
    } catch {}
    return res.status(500).json({ ok: false, error: err.message, ticks });
  }

  try {
    await lockRedis.del(LOCK_KEY);
  } catch {}

  if (!isChain && !isOnce) {
    await triggerSecondHalf(req);
  }

  return res.status(200).json({
    ok: true,
    mode: isOnce ? "single_poll" : isChain ? "instant_loop_half2" : "instant_loop_half1",
    timestamp: new Date().toISOString(),
    durationMs: Date.now() - startedAt,
    ticks,
    activeBots: activeBots.map((b) => b.id),
    recordsFetched: lastResult?.recordsFetched ?? 0,
    perBot: lastResult?.perBot ?? {},
    newEnqueued: totalEnqueued,
    forwardedCount: allForwarded.length,
    deletedCount: totalDeleted,
    pendingInQueue: lastResult?.pendingInQueue ?? 0,
    rateLimited: lastResult?.rateLimited ?? false,
    forwardedMessages: allForwarded,
  });
}
