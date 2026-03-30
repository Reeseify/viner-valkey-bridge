import express from "express";
import Redis from "ioredis";

const app = express();
app.use(express.json());

const AUTH_TOKEN = process.env.AUTH_TOKEN;
const REDIS_URL = process.env.REDIS_URL;

if (!AUTH_TOKEN) throw new Error("Missing AUTH_TOKEN");
if (!REDIS_URL) throw new Error("Missing REDIS_URL");

const redis = new Redis(REDIS_URL, {
  lazyConnect: false,
  maxRetriesPerRequest: 2,
  enableReadyCheck: true,
});

app.use((req, res, next) => {
  const auth = req.headers.authorization || "";
  if (auth !== `Bearer ${AUTH_TOKEN}`) {
    return res.status(401).json({ error: "unauthorized" });
  }
  next();
});

app.get("/health", async (req, res) => {
  try {
    const pong = await redis.ping();
    res.json({ ok: true, redis: pong });
  } catch (err) {
    res.status(500).json({ ok: false, error: String(err) });
  }
});

app.get("/zrange", async (req, res) => {
  try {
    const key = String(req.query.key || "");
    const order = String(req.query.order || "desc");
    const limit = Math.max(1, Math.min(200, Number(req.query.limit || 20)));
    const afterScoreRaw = req.query.afterScore;
    const afterId = req.query.afterId ? String(req.query.afterId) : null;

    if (!key) return res.status(400).json({ error: "missing key" });

    let raw;

    if (order !== "desc") {
      return res.status(400).json({ error: "only desc is supported right now" });
    }

    if (afterScoreRaw != null && afterId) {
      const afterScore = Number(afterScoreRaw);
      raw = await redis.zrevrangebyscore(
        key,
        `(${afterScore}`,
        "-inf",
        "WITHSCORES",
        "LIMIT",
        0,
        limit
      );
    } else {
      raw = await redis.zrevrange(key, 0, limit - 1, "WITHSCORES");
    }

    const items = [];
    for (let i = 0; i < raw.length; i += 2) {
      items.push({
        member: raw[i],
        score: Number(raw[i + 1]),
      });
    }

    res.json({ items });
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

app.post("/zadd", async (req, res) => {
  try {
    const { key, items } = req.body || {};
    if (!key || !Array.isArray(items)) {
      return res.status(400).json({ error: "missing key or items" });
    }

    const args = [];
    for (const item of items) {
      if (!item) continue;
      args.push(Number(item.score || 0), String(item.member));
    }

    const added = args.length ? await redis.zadd(key, ...args) : 0;
    res.json({ ok: true, added });
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

app.get("/get", async (req, res) => {
  try {
    const key = String(req.query.key || "");
    if (!key) return res.status(400).json({ error: "missing key" });

    const value = await redis.get(key);
    res.json({ value: value ? JSON.parse(value) : null });
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

app.post("/mget", async (req, res) => {
  try {
    const keys = Array.isArray(req.body?.keys) ? req.body.keys.map(String) : [];
    if (!keys.length) return res.json({ values: {} });

    const values = await redis.mget(...keys);
    const out = {};

    for (let i = 0; i < keys.length; i++) {
      out[keys[i]] = values[i] ? JSON.parse(values[i]) : null;
    }

    res.json({ values: out });
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

app.post("/pipeline", async (req, res) => {
  try {
    const commands = Array.isArray(req.body?.commands) ? req.body.commands : [];
    const pipe = redis.pipeline();

    for (const cmd of commands) {
      if (cmd?.op === "set") {
        const ttlSec = Math.max(1, Number(cmd.ttlSec || 3600));
        pipe.set(String(cmd.key), JSON.stringify(cmd.value), "EX", ttlSec);
      }
    }

    const results = await pipe.exec();
    res.json({ results });
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

const port = Number(process.env.PORT || 3000);
app.listen(port, () => {
  console.log(`valkey bridge listening on ${port}`);
});
