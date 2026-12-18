import http from "node:http";
import cronHandler, { runFastPollTick } from "./api/cron.js";
import messagesHandler from "./api/messages.js";

const PORT = parseInt(process.env.PORT || "5001", 10);
const IDLE_LOOP_MS = 350;       // Sub-second polling when idle (zero idle Redis load)
const ACTIVE_LOOP_MS = 100;     // Ultra-fast burst polling when OTPs are arriving
const RATE_LIMIT_LOOP_MS = 1000;

function wrapRes(res) {
  res.status = (code) => {
    res.statusCode = code;
    return res;
  };
  res.json = (data) => {
    if (!res.headersSent) {
      res.setHeader("Content-Type", "application/json; charset=utf-8");
    }
    res.end(JSON.stringify(data));
    return res;
  };
  return res;
}

const server = http.createServer(async (req, res) => {
  wrapRes(res);
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  req.query = Object.fromEntries(url.searchParams.entries());

  try {
    if (url.pathname === "/api/sms" || url.pathname === "/api/messages") {
      return await messagesHandler(req, res);
    }
    if (url.pathname === "/poll" || url.pathname === "/api/cron") {
      return await cronHandler(req, res);
    }
    res.status(404).json({ error: "Not Found" });
  } catch (err) {
    res.status(500).json({ ok: false, error: err?.message || "Internal error" });
  }
});

server.listen(PORT, () => {
  console.log(`🚀 OTP Forwarder & Parent SMS API running on port ${PORT}`);
  console.log(`📡 Parent Link: http://localhost:${PORT}/api/sms`);
});

// 24/7 sub-second adaptive polling & zero-bounce Telegram forwarding loop
async function runForever() {
  while (true) {
    let delayMs = IDLE_LOOP_MS;
    try {
      const result = await runFastPollTick();
      if (result.forwardedCount > 0 || result.newEnqueued > 0 || result.deletedCount > 0) {
        console.log(
          `[${new Date().toISOString()}] ⚡ Enqueued: ${result.newEnqueued} | Forwarded: ${result.forwardedCount} | Auto-Deleted: ${result.deletedCount || 0} | Pending: ${result.pendingInQueue}`
        );
      }
      if (result.rateLimited) {
        delayMs = RATE_LIMIT_LOOP_MS;
      } else if (result.newEnqueued > 0 || result.pendingInQueue > 0) {
        delayMs = ACTIVE_LOOP_MS;
      }
    } catch (err) {
      console.error("[Poll Loop Error]:", err?.message || err);
      delayMs = RATE_LIMIT_LOOP_MS;
    }
    await new Promise((r) => setTimeout(r, delayMs));
  }
}

if (!process.env.VERCEL) {
  runForever();
}
