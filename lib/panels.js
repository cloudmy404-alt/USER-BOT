const PANEL_TIMEOUT_MS = 3000;
const PANEL_ERROR_COOLDOWN_MS = 5000;
const panelCooldownUntil = new Map();

export function extractOtpCode(text) {
  if (!text) return null;
  const clean = String(text)
    .replace(/[\u200E\u200F\u202A-\u202E\u2066-\u2069]/g, "")
    .replace(/\u001b\/n/g, " ")
    .replace(/\\n/g, " ")
    .trim();
  if (/^\d{4,8}$/.test(clean)) return clean;
  const gMatch = clean.match(/G-(\d{4,8})\b/i);
  if (gMatch) return gMatch[1];
  const waMatch =
    clean.match(/(?:WhatsApp|code|is|کوڈ)?\s*[:\-]?\s*(\d{3}[-\s]\d{3})\b/i) ||
    clean.match(/(\d{3}-\d{3})/);
  if (waMatch) return waMatch[1].trim().replace(" ", "-");
  const codeAfter = clean.match(
    /(?:code|otp|pin|passcode|password|verification|access code|security code|confirmation code|codigo|código|کوڈ|رمز)\s*(?:is|:|-|#)?\s*(\d{4,8})\b/i
  );
  if (codeAfter) return codeAfter[1];
  const useCode = clean.match(/(?:use|enter|input)\s*(?:the\s*)?(?:code\s*)?(\d{4,8})\b/i);
  if (useCode) return useCode[1];
  const codeBefore = clean.match(/\b(\d{4,8})\s*(?:is\s+your|is\s+the|for\s+your|ہے)/i);
  if (codeBefore) return codeBefore[1];
  const waFallback = clean.match(/\b\d{3}-\d{3}\b/);
  if (waFallback) return waFallback[0];
  const hashMatch = clean.match(/#\s*(\d{4,8})\b/);
  if (hashMatch) return hashMatch[1];
  const genericOtp = clean.match(/(?:^|[\s:\-\[(])(\d{4,8})(?:$|[\s.\]),!])/);
  if (genericOtp) return genericOtp[1];
  return null;
}

export function detectServiceName(cli, sms) {
  const cleanCli = String(cli || "").trim();
  const text = String(sms || "").toLowerCase();
  if (cleanCli && !/^\d+$/.test(cleanCli) && cleanCli.toUpperCase() !== "SMS") return cleanCli;
  if (text.includes("whatsapp")) return "WhatsApp";
  if (text.includes("telegram")) return "Telegram";
  if (text.includes("google") || /G-\d{4,8}/i.test(sms)) return "Google";
  if (text.includes("instagram")) return "Instagram";
  if (text.includes("facebook") || text.includes("meta")) return "Facebook";
  if (text.includes("tiktok")) return "TikTok";
  if (text.includes("snapchat")) return "Snapchat";
  if (text.includes("imo")) return "IMO";
  if (text.includes("uber")) return "Uber";
  if (text.includes("amazon")) return "Amazon";
  if (text.includes("netflix")) return "Netflix";
  if (text.includes("apple") || text.includes("icloud")) return "Apple";
  return cleanCli || "SMS";
}

export function cleanSmsText(sms) {
  return String(sms || "")
    .replace(/\u001b\/n/g, "\n")
    .replace(/\\n/g, "\n")
    .replace(/nnDont/gi, "\nDon't")
    .replace(/nDont/gi, "\nDon't")
    .replace(/n(4sg|rJb)/g, "\n$1")
    .trim();
}

export function parseUtcTimestamp(raw) {
  if (!raw) return null;
  const s = String(raw).trim();
  if (/^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}/.test(s) && !/[zZ]|[+-]\d{2}:?\d{2}$/.test(s)) {
    const ms = Date.parse(s.replace(" ", "T") + "Z");
    return Number.isNaN(ms) ? null : ms;
  }
  const ms = Date.parse(s);
  return Number.isNaN(ms) ? null : ms;
}

export function normalizeToCleanItem(rec, panelName = "") {
  const rawSms = rec.sms ?? rec.message ?? rec.text ?? rec.body ?? rec.content ?? rec.msg ?? "";
  const sms = cleanSmsText(rawSms);
  const rawOtp = rec.otp ?? rec.code ?? null;
  const otp = rawOtp ? String(rawOtp).trim() : extractOtpCode(sms);
  if (!otp) return null;

  const rawNum =
    rec.number ??
    rec.num ??
    rec.numberSnapshot ??
    rec.phone ??
    rec.phone_number ??
    rec.phoneNumber ??
    rec.to ??
    rec.did ??
    rec.msisdn ??
    "";
  const number = String(rawNum).replace(/[^\d]/g, "");
  if (!number) return null;

  const rawCli = rec.cli ?? rec.sender ?? rec.from ?? rec.service ?? rec.app ?? rec.originator ?? "";
  const service = detectServiceName(rawCli, sms);

  const rawDate =
    rec.date ??
    rec.dt ??
    rec.datetime ??
    rec.created_at ??
    rec.createdAt ??
    rec.received_at ??
    rec.receivedAt ??
    rec.timestamp ??
    rec.time ??
    "";
  const ts = parseUtcTimestamp(rawDate);

  const rawId = rec.id ?? rec.uuid ?? rec.message_id ?? rec.messageId ?? null;
  const uid = rawId
    ? `${panelName}_id_${rawId}`
    : `${panelName}_${rawDate || ""}_${number}_${otp}`;

  return {
    clean: { number, service, otp, sms },
    _uid: uid,
    _ts: ts,
  };
}

async function fetchFromPanel(panel, useCooldown = true) {
  const now = Date.now();
  if (useCooldown && (panelCooldownUntil.get(panel.name) || 0) > now) {
    return { name: panel.name, items: [], skipped: true };
  }

  try {
    const headers = { Accept: "application/json" };
    if (panel.apiKey) {
      headers.Authorization = `Bearer ${panel.apiKey}`;
    }

    const res = await fetch(panel.apiUrl, {
      method: "GET",
      headers,
      cache: "no-store",
      signal: AbortSignal.timeout(PANEL_TIMEOUT_MS),
    });

    if (res.status === 429) {
      const errData = await res.json().catch(() => ({}));
      const retrySec = Number(errData.retryAfterSeconds) || 2;
      if (useCooldown) {
        panelCooldownUntil.set(panel.name, Date.now() + (retrySec + 1) * 1000);
      }
      return { name: panel.name, items: [], apiRateLimited: true };
    }

    if (!res.ok) {
      if (useCooldown && res.status >= 500) {
        panelCooldownUntil.set(panel.name, Date.now() + PANEL_ERROR_COOLDOWN_MS);
      }
      return { name: panel.name, items: [] };
    }

    const data = await res.json();
    const rawList = Array.isArray(data)
      ? data
      : Array.isArray(data.records)
        ? data.records
        : Array.isArray(data.rows)
          ? data.rows
          : Array.isArray(data.messages)
            ? data.messages
            : Array.isArray(data.data)
              ? data.data
              : [];

    const items = [];
    for (const rec of rawList) {
      const normalized = normalizeToCleanItem(rec, panel.name);
      if (normalized) items.push(normalized);
    }

    return { name: panel.name, items };
  } catch {
    if (useCooldown) {
      panelCooldownUntil.set(panel.name, Date.now() + PANEL_ERROR_COOLDOWN_MS);
    }
    return { name: panel.name, items: [] };
  }
}

export async function fetchSources(sources, { useCooldown = true } = {}) {
  const list = Array.isArray(sources) ? sources : [];
  const results = await Promise.all(list.map((p) => fetchFromPanel(p, useCooldown)));
  const items = [];
  const panelCounts = {};

  for (const r of results) {
    panelCounts[r.name] = r.items.length;
    if (r.items.length > 0) items.push(...r.items);
  }

  return { items, panelCounts };
}
