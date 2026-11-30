const ROUTE = "/v1/roads";
const MAX_BYTES = (8 * 1024 + 64) * 1024;
const DAY_MS = 24 * 60 * 60 * 1000;
const LIFETIME_MS = 3 * 60 * 1000;
const DAILY_BYTES = 128 * 1024 * 1024;
const DAILY_UPLOADS = 1000;
const MIN_BYTES = 28;
const BLOCK_BYTES = 512 * 1024;
const PRIVATE = { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" };

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (request.method === "GET" && path === "/") return reply("SurveyRoads en línea", 200);
    if (request.method === "POST" && path === ROUTE) return upload(request, env);
    const match = /^\/v1\/roads\/([0-9a-f]{32})$/.exec(path);
    if (request.method === "GET" && match) return shareFile(env, match[1]).fetch(request);
    return reply("", 404);
  },
};

async function upload(request, env) {
  const length = Number(request.headers.get("Content-Length"));
  if (!Number.isSafeInteger(length) || length <= MIN_BYTES || !request.body) return reply("", 400);
  if (length > MAX_BYTES) return reply("", 413);
  if (request.headers.get("Content-Type") !== "application/octet-stream") return reply("", 415);

  const key = request.headers.get("CF-Connecting-IP") || "local";
  const limit = await env.UPLOAD_LIMIT.limit({ key });
  if (!limit.success) return reply("", 429, { "Retry-After": "60" });

  const budget = env.UPLOAD_BUDGET.get(env.UPLOAD_BUDGET.idFromName("surveyroads"));
  const reservation = await budget.fetch("https://budget.internal/reserve?bytes=" + length, { method: "POST" });
  if (reservation.status !== 204) return reservation;

  const id = crypto.randomUUID().replaceAll("-", "");
  const stored = await shareFile(env, id).fetch(request);
  return stored.status === 204 ? reply(id, 201) : stored;
}

export class UploadBudget {
  constructor(context) {
    this.storage = context.storage;
    this.sql = this.storage.sql;
    this.sql.exec(`CREATE TABLE IF NOT EXISTS upload_budget (
      id INTEGER PRIMARY KEY, day INTEGER NOT NULL, files INTEGER NOT NULL, bytes INTEGER NOT NULL
    )`);
  }

  fetch(request) {
    const length = Number(new URL(request.url).searchParams.get("bytes"));
    if (request.method !== "POST" || !Number.isSafeInteger(length) || length <= MIN_BYTES || length > MAX_BYTES) {
      return reply("", 400);
    }

    const now = Date.now();
    const day = Math.floor(now / DAY_MS);
    const reserved = this.storage.transactionSync(() => {
      const current = this.sql.exec("SELECT day, files, bytes FROM upload_budget WHERE id = 1").toArray()[0];
      const files = current?.day === day ? current.files : 0;
      const bytes = current?.day === day ? current.bytes : 0;
      if (files >= DAILY_UPLOADS || bytes + length > DAILY_BYTES) return false;
      this.sql.exec("INSERT OR REPLACE INTO upload_budget VALUES (1, ?, ?, ?)", day, files + 1, bytes + length);
      return true;
    });
    if (reserved) return new Response(null, { status: 204 });

    const seconds = Math.ceil(((day + 1) * DAY_MS - now) / 1000);
    return reply("", 429, { "Retry-After": String(seconds) });
  }
}

function shareFile(env, id) {
  return env.SHARES.get(env.SHARES.idFromName(id));
}

export class ShareFile {
  constructor(context) {
    this.storage = context.storage;
  }

  async fetch(request) {
    if (request.method === "POST") return this.save(request);
    if (request.method === "GET") return this.download();
    return reply("", 405);
  }

  async save(request) {
    const length = Number(request.headers.get("Content-Length"));
    const bytes = new Uint8Array(length);
    const reader = request.body.getReader();
    let received = 0;
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        if (value.length > length - received) {
          await reader.cancel();
          return reply("", 400);
        }
        bytes.set(value, received);
        received += value.length;
      }
    } finally {
      reader.releaseLock();
    }
    if (received !== length) return reply("", 400);

    const expiresAt = Date.now() + LIFETIME_MS;
    const entries = { meta: { length, expiresAt } };
    for (let offset = 0; offset < length; offset += BLOCK_BYTES) {
      entries["block:" + offset / BLOCK_BYTES] = bytes.buffer.slice(offset, offset + BLOCK_BYTES);
    }
    // Persist the encrypted blocks and their cleanup alarm together.
    await this.storage.transaction(async () => {
      await this.storage.put(entries, { noCache: true });
      await this.storage.setAlarm(expiresAt);
    });
    return new Response(null, { status: 204 });
  }

  async download() {
    const meta = await this.storage.get("meta");
    if (!meta) return reply("", 404);
    if (meta.expiresAt <= Date.now()) return reply("", 410);

    const keys = Array.from({ length: Math.ceil(meta.length / BLOCK_BYTES) }, (_, i) => "block:" + i);
    const blocks = await this.storage.get(keys, { noCache: true });
    if (blocks.size !== keys.length || meta.expiresAt <= Date.now()) return reply("", 410);
    const data = new ReadableStream({
      start(controller) {
        for (const key of keys) controller.enqueue(new Uint8Array(blocks.get(key)));
        controller.close();
      },
    });
    return new Response(data, {
      headers: { ...PRIVATE, "Content-Type": "application/octet-stream" },
    });
  }

  async alarm() {
    const meta = await this.storage.get("meta");
    if (meta?.expiresAt > Date.now()) {
      await this.storage.setAlarm(meta.expiresAt);
      return;
    }
    await this.storage.deleteAll();
  }
}

function reply(body, status, extra = {}) {
  return new Response(body, {
    status,
    headers: { ...PRIVATE, "Content-Type": "text/plain; charset=utf-8", ...extra },
  });
}
