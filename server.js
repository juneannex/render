const crypto = require("crypto");
const { Readable } = require("stream");
const express = require("express");
const app = express();
const api = express.Router();

const PORT = process.env.PORT || 3000;
const HOST = process.env.IP || "0.0.0.0";

const COUNTRY_CODE = process.env.COUNTRY_CODE || "US";
const REFRESH_URL =
  process.env.REFRESH_URL ||
  "https://api.iwanttfc.com/identity/api/iam/refresh?api-version=1.2";

// Render Environment Variables
const AUTH_TOKEN = process.env.AUTH_TOKEN || "";
const REFRESH_TOKEN = process.env.REFRESH_TOKEN || "";
const IW_USERAGENT =
  process.env.IW_USERAGENT ||
  "Name=iWant; Version=26.12.10-1; Platform=web; OSVersion=159.0.0.0 Model=chrome; BuildType=release Environment=production";
const DEVICE_ID = process.env.DEVICE_ID || "PALITAN MO NG DEVICE ID ";

// Upstash Redis REST persistence & admin endpoint
const UPSTASH_URL = (process.env.UPSTASH_REDIS_REST_URL || "").replace(/\/+$/, "");
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || "";
const ADMIN_KEY = process.env.ADMIN_KEY || "";
const REDIS_REFRESH_KEY = "iwanttfc:refresh_token";
const REDIS_BEARER_KEY = "iwanttfc:bearer_token";

const DEFAULT_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36";

const ALLOWED_SEGMENT_HOSTS = new Set([
  "absp-live.akamaized.net",
  "cdn-ue1-prod.tsv2.amagi.tv",
  "live-faws.akamaized.net",
]);

function isAllowedSegmentHost(hostname) {
  const host = String(hostname || "").toLowerCase();
  return (
    ALLOWED_SEGMENT_HOSTS.has(host) ||
    host.endsWith(".akamaized.net") ||
    host.endsWith(".amagi.tv")
  );
}

function isAllowedUpstreamUrl(rawUrl) {
  try {
    const url = new URL(rawUrl);
    return url.protocol === "https:" &&
      (!url.port || url.port === "443") &&
      !url.username && !url.password &&
      isAllowedSegmentHost(url.hostname);
  } catch {
    return false;
  }
}

// 1) GMA Channels (Entitlement + Bearer/Refresh Token)
const GMA_CHANNELS = {
  gmapinoytv: {
    id: "19bbe6be-94d1-403c-b7ab-31721eb1c72d",
    name: "GMA Pinoy TV",
    defaultBaseDir: "https://absp-live.akamaized.net/dash/live/2099522/gmapt3/",
  },
  gmanewstv: {
    id: "e866123c-b06a-4e4f-89cc-d23d9203d4ca",
    name: "GMA News TV",
    defaultBaseDir: "https://absp-live.akamaized.net/dash/live/2099522/gnews3/",
  },
  gmalifetv: {
    id: "c1df52cb-7b2e-44e0-9e61-74167d1c7624",
    name: "GMA Life TV",
    defaultBaseDir: "https://absp-live.akamaized.net/dash/live/2099522/glife3/",
  },
};

// 2) Direct Amagi Channels (No auth token required)
const DIRECT_CHANNELS = {
  kapamilya:
    "https://cdn-ue1-prod.tsv2.amagi.tv/linear/amg01006-abs-cbn-kapcha-dash-abscbnono/index.mpd",
  dzmm:
    "https://cdn-ue1-prod.tsv2.amagi.tv/linear/amg01006-abs-cbn-teleradyo-dash-abscbnono/index.mpd",
  cinemo:
    "https://cdn-ue1-prod.tsv2.amagi.tv/linear/amg01006-abs-cbn-cinemo-dash-abscbnono/index.mpd",
  cinemaone:
    "https://cdn-ue1-prod.tsv2.amagi.tv/linear/amg01006-abs-cbn-cinemaone-dash-abscbnono/index.mpd",
};

let cachedBearer = AUTH_TOKEN || "";
let cachedExpMs = 0;
let activeRefreshToken = REFRESH_TOKEN || "";
let refreshPromise = null;

const lastBaseDirByChannel = {};
let lastActiveChannelKey = "gmapinoytv";
for (const [key, ch] of Object.entries(GMA_CHANNELS)) {
  lastBaseDirByChannel[key] = ch.defaultBaseDir;
}

app.use(express.json());

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,HEAD,OPTIONS,POST");
  res.setHeader("Access-Control-Allow-Headers", "*");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

function getProxyOrigin(req) {
  const proto = req.get("x-forwarded-proto") || req.protocol || "https";
  return `${proto}://${req.get("host")}${req.baseUrl || ""}`;
}

async function redisCommand(cmdArray) {
  if (!UPSTASH_URL || !UPSTASH_TOKEN) return null;
  try {
    const res = await fetch(UPSTASH_URL, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${UPSTASH_TOKEN}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(cmdArray),
    });
    if (!res.ok) {
      const text = await res.text();
      console.error("Redis HTTP error:", res.status, text.slice(0, 200));
      return null;
    }
    const json = await res.json();
    return json?.result ?? null;
  } catch (err) {
    console.error("Redis error:", err.message);
    return null;
  }
}

async function loadPersistedTokens() {
  const savedRefresh = await redisCommand(["GET", REDIS_REFRESH_KEY]);
  if (typeof savedRefresh === "string" && savedRefresh.trim()) {
    activeRefreshToken = savedRefresh.trim();
    console.log("Loaded refresh token from Redis.");
  }

  const savedBearer = await redisCommand(["GET", REDIS_BEARER_KEY]);
  if (typeof savedBearer === "string" && savedBearer.trim()) {
    cachedBearer = savedBearer.trim();
    cachedExpMs = parseJwtExpMs(cachedBearer);
    console.log("Loaded bearer token from Redis.");
  }
}

async function savePersistedTokens({ bearer, refresh }) {
  if (refresh) {
    activeRefreshToken = refresh;
    await redisCommand(["SET", REDIS_REFRESH_KEY, refresh]);
  }
  if (bearer) {
    cachedBearer = bearer;
    cachedExpMs = parseJwtExpMs(bearer) || Date.now() + 10 * 60_000;
    await redisCommand(["SET", REDIS_BEARER_KEY, bearer]);
  }
}

function parseJwtExpMs(bearerOrJwt) {
  if (!bearerOrJwt) return 0;
  const raw = bearerOrJwt.replace(/^Bearer\s+/i, "").trim();
  const parts = raw.split(".");
  if (parts.length !== 3) return 0;
  try {
    const payload = JSON.parse(Buffer.from(parts[1], "base64url").toString("utf8"));
    return typeof payload.exp === "number" ? payload.exp * 1000 : 0;
  } catch {
    return 0;
  }
}

function extractTokenFromRefreshResponse(json) {
  const candidates = [
    json?.accessToken,
    json?.access_token,
    json?.token,
    json?.jwt,
    json?.data?.accessToken,
    json?.data?.access_token,
    json?.data?.token,
    json?.data?.jwt,
  ];
  const found = candidates.find((v) => typeof v === "string" && v.trim().length > 0);
  if (!found) return "";
  const trimmed = found.trim();
  return /^Bearer\s+/i.test(trimmed) ? trimmed : `Bearer ${trimmed}`;
}

function extractNextRefreshToken(json) {
  const candidates = [
    json?.refreshToken,
    json?.refresh_token,
    json?.data?.refreshToken,
    json?.data?.refresh_token,
  ];
  return candidates.find((v) => typeof v === "string" && v.trim().length > 0) || "";
}

function buildApiHeaders({ includeAuth = true, authToken = "" } = {}) {
  const headers = {
    "User-Agent": DEFAULT_UA,
    Accept: "application/json, text/plain, */*",
    "Content-Type": "application/json",
    Origin: "https://www.iwanttfc.com",
    Referer: "https://www.iwanttfc.com/",
    "x-country-code": COUNTRY_CODE,
    "x-device-platform": "web",
    "x-device-subplatform": "chrome",
    "x-iw-useragent": IW_USERAGENT,
  };
  if (includeAuth && authToken) headers["authorization"] = authToken;
  return headers;
}

async function getValidAuthToken(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && cachedBearer) {
    const exp = cachedExpMs || parseJwtExpMs(cachedBearer);
    if (!exp || now < exp - 60_000) return cachedBearer;
  }
  if (refreshPromise) return refreshPromise;

  refreshPromise = (async () => {
    if (!activeRefreshToken) {
      if (cachedBearer) return cachedBearer;
      throw new Error("Missing REFRESH_TOKEN and AUTH_TOKEN");
    }

    const res = await fetch(REFRESH_URL, {
      method: "POST",
      headers: buildApiHeaders({ includeAuth: false }),
      body: JSON.stringify({ token: activeRefreshToken, country: COUNTRY_CODE }),
    });

    if (!res.ok) {
      const errText = await res.text();
      throw new Error(`Refresh failed (${res.status}): ${errText.slice(0, 300)}`);
    }

    const data = await res.json();
    const nextBearer = extractTokenFromRefreshResponse(data);
    if (!nextBearer) throw new Error("No access token found in refresh response");

    const rotatedRefresh = extractNextRefreshToken(data);
    await savePersistedTokens({
      bearer: nextBearer,
      refresh: rotatedRefresh || activeRefreshToken,
    });
    return cachedBearer;
  })().finally(() => {
    refreshPromise = null;
  });

  return refreshPromise;
}

function buildEntitlementUrl(contentId) {
  const cleanId = String(contentId).split("?")[0].trim();
  return `https://api.iwanttfc.com/entitlement/playback/start/${cleanId}?offline=false&country=${encodeURIComponent(COUNTRY_CODE)}&contentId=${cleanId}&platform=web&subPlatform=chrome`;
}

function findManifestUrl(obj) {
  if (!obj) return null;
  if (typeof obj === "string") return obj.includes(".mpd") ? obj : null;
  if (Array.isArray(obj)) {
    for (const item of obj) {
      const found = findManifestUrl(item);
      if (found) return found;
    }
    return null;
  }
  if (typeof obj === "object") {
    for (const key of ["manifestUrl", "mpdUrl", "dashUrl", "playbackUrl", "url", "src"]) {
      if (typeof obj[key] === "string" && obj[key].includes(".mpd")) return obj[key];
    }
    for (const val of Object.values(obj)) {
      const found = findManifestUrl(val);
      if (found) return found;
    }
  }
  return null;
}

async function followRedirects(startUrl, extraHeaders = {}) {
  let currentUrl = startUrl;
  let response;
  for (let i = 0; i < 6; i++) {
    if (!isAllowedUpstreamUrl(currentUrl)) {
      throw new Error("Redirect target is not on the HTTPS CDN allowlist");
    }
    response = await fetch(currentUrl, {
      method: "GET",
      headers: { "User-Agent": DEFAULT_UA, Accept: "*/*", ...extraHeaders },
      redirect: "manual",
    });
    if ([301, 302, 307, 308].includes(response.status)) {
      const loc = response.headers.get("location");
      if (!loc) break;
      currentUrl = new URL(loc, currentUrl).toString();
      continue;
    }
    break;
  }
  return { response, finalUrl: currentUrl };
}

function rewriteGmaMpdUrls(xml, finalUrl, proxyOrigin) {
  const baseDir = finalUrl.slice(0, finalUrl.lastIndexOf("/") + 1);
  const parsedBase = new URL(baseDir);
  const proxyBase = `${proxyOrigin}${parsedBase.pathname}`;

  if (/<BaseURL(\b[^>]*)>[\s\S]*?<\/BaseURL>/i.test(xml)) {
    return xml.replace(/<BaseURL(\b[^>]*)>([\s\S]*?)<\/BaseURL>/gi, (_, attrs) => {
      return `<BaseURL${attrs}>${proxyBase}</BaseURL>`;
    });
  }
  return xml.replace(/<MPD(\b[^>]*)>/i, (match) => `${match}\n  <BaseURL>${proxyBase}</BaseURL>`);
}

function toSegProxiedUrl(rawUrl, baseContextUrl, selfOrigin) {
  const trimmed = rawUrl.trim();
  if (!trimmed || trimmed.startsWith("data:") || trimmed.startsWith("blob:")) return rawUrl;
  const resolved = new URL(trimmed, baseContextUrl).toString();
  const parsed = new URL(resolved);
  const query = parsed.search || "";
  const baseWithoutQuery = `${parsed.origin}${parsed.pathname.slice(0, parsed.pathname.lastIndexOf("/") + 1)}`;
  const filePart = parsed.pathname.slice(parsed.pathname.lastIndexOf("/") + 1);
  return `${selfOrigin}/seg/${encodeURIComponent(baseWithoutQuery)}/${filePart}${query}`;
}

function rewriteDirectMpdUrls(xmlText, manifestEffectiveUrl, selfOrigin) {
  let out = xmlText.replace(/<BaseURL>([\s\S]*?)<\/BaseURL>/g, (_match, inner) => {
    const cleaned = inner.trim();
    if (!cleaned) return "<BaseURL></BaseURL>";
    const resolvedBase = new URL(cleaned, manifestEffectiveUrl).toString();
    const normalizedBase = resolvedBase.endsWith("/") ? resolvedBase : `${resolvedBase}/`;
    return `<BaseURL>${selfOrigin}/seg/${encodeURIComponent(normalizedBase)}/</BaseURL>`;
  });

  out = out.replace(
    /\b(initialization|media)=["'](https?:\/\/[^"']+)["']/gi,
    (_match, attr, absUrl) => `${attr}="${toSegProxiedUrl(absUrl, manifestEffectiveUrl, selfOrigin)}"`
  );
  return out;
}

async function fetchEntitlementWithRetry(contentId, payload) {
  const url = buildEntitlementUrl(contentId);
  let token = await getValidAuthToken(false);
  let apiRes = await fetch(url, {
    method: "POST",
    headers: buildApiHeaders({ includeAuth: true, authToken: token }),
    body: JSON.stringify(payload),
  });
  if (apiRes.status === 401 && activeRefreshToken) {
    token = await getValidAuthToken(true);
    apiRes = await fetch(url, {
      method: "POST",
      headers: buildApiHeaders({ includeAuth: true, authToken: token }),
      body: JSON.stringify(payload),
    });
  }
  return apiRes;
}

function createGmaManifestHandler(channelKey) {
  return async function handleManifest(req, res) {
    const channel = GMA_CHANNELS[channelKey];
    if (!channel) return res.status(404).json({ error: "Unknown channel" });

    try {
      const payload = {
        platform: "web",
        subPlatform: "chrome",
        appVersion: "26.12.10-1",
        appVersionCode: 1,
        playbackSessionId: crypto.randomUUID(),
        playbackCapabilities: {
          drm: ["wv"],
          streamType: ["dash"],
          resolution: ["fhd"],
          audio: ["stereo"],
          hdr: ["hdr10"],
        },
        networkType: "unknown",
        deviceId: DEVICE_ID,
        referralProperties: {
          railTitle: "Live Channels",
          railType: "Circle",
          railSubType: "not_available",
          pageName: "page_content_browser_home",
        },
      };

      const apiRes = await fetchEntitlementWithRetry(channel.id, payload);
      if (!apiRes.ok) {
        const errText = await apiRes.text();
        return res.status(apiRes.status).json({
          error: "Entitlement API failed",
          channel: channelKey,
          status: apiRes.status,
          body: errText.slice(0, 500),
        });
      }

      const data = await apiRes.json();
      const manifestUrl = findManifestUrl(data);
      if (!manifestUrl) {
        return res.status(502).json({ error: "No .mpd URL found", channel: channelKey });
      }

      const { response, finalUrl } = await followRedirects(manifestUrl);
      if (!response.ok) return res.status(response.status).send("Upstream manifest error");

      lastBaseDirByChannel[channelKey] = finalUrl.slice(0, finalUrl.lastIndexOf("/") + 1);
      lastActiveChannelKey = channelKey;

      const xml = await response.text();
      res.setHeader("Content-Type", "application/dash+xml; charset=utf-8");
      res.setHeader("Cache-Control", "no-store");
      return res.send(rewriteGmaMpdUrls(xml, finalUrl, getProxyOrigin(req)));
    } catch (err) {
      console.error(`Manifest error (${channelKey}):`, err);
      return res.status(502).json({ error: "Manifest/Refresh failed", message: err.message });
    }
  };
}

api.post("/admin/token", async (req, res) => {
  if (!ADMIN_KEY || req.headers["x-admin-key"] !== ADMIN_KEY) {
    return res.status(401).json({ error: "Unauthorized" });
  }
  const { refreshToken, authToken } = req.body || {};
  if (!refreshToken && !authToken) {
    return res.status(400).json({ error: "Provide refreshToken or authToken" });
  }
  await savePersistedTokens({
    bearer: authToken
      ? /^Bearer\s+/i.test(authToken) ? authToken.trim() : `Bearer ${authToken.trim()}`
      : undefined,
    refresh: refreshToken ? refreshToken.trim() : undefined,
  });
  return res.json({ ok: true, message: "Tokens saved to memory and Redis" });
});

api.get("/", (req, res) => {
  const origin = getProxyOrigin(req);
  res.json({
    status: "ok",
    gmaChannels: Object.keys(GMA_CHANNELS).map((k) => `${origin}/${k}.mpd`),
    directChannels: Object.keys(DIRECT_CHANNELS).map((k) => `${origin}/${k}.mpd`),
  });
});

api.get("/channels", (req, res) => {
  const origin = getProxyOrigin(req);
  res.json({
    gma: Object.entries(GMA_CHANNELS).map(([key, ch]) => ({
      key,
      name: ch.name,
      mpd: `${origin}/${key}.mpd`,
    })),
    direct: Object.keys(DIRECT_CHANNELS).map((key) => ({
      key,
      mpd: `${origin}/${key}.mpd`,
    })),
  });
});

// GMA manifest routes
api.get("/manifest", createGmaManifestHandler("gmapinoytv"));
api.get("/gmapinoytv.mpd", createGmaManifestHandler("gmapinoytv"));
api.get("/gmanewstv.mpd", createGmaManifestHandler("gmanewstv"));
api.get("/gmalifetv.mpd", createGmaManifestHandler("gmalifetv"));
api.get("/manifest/:channel", (req, res, next) => {
  const key = (req.params.channel || "").toLowerCase();
  if (!GMA_CHANNELS[key]) return res.status(404).json({ error: "Unknown GMA channel" });
  return createGmaManifestHandler(key)(req, res, next);
});

// Direct Amagi manifest routes + HEAD support
api.head("/:slug.mpd", async (req, res) => {
  const slug = req.params.slug.toLowerCase();
  const upstreamManifest = DIRECT_CHANNELS[slug];
  if (!upstreamManifest) return res.status(404).end();
  res.setHeader("Content-Type", "application/dash+xml; charset=utf-8");
  return res.status(200).end();
});

api.get("/:slug.mpd", async (req, res, next) => {
  const slug = req.params.slug.toLowerCase();
  if (GMA_CHANNELS[slug]) return createGmaManifestHandler(slug)(req, res, next);

  const upstreamManifest = DIRECT_CHANNELS[slug];
  if (!upstreamManifest) return res.status(404).send(`Unknown channel: ${slug}.mpd`);

  try {
    const qs = req.url.includes("?")
      ? req.url.slice(req.url.indexOf("?"))
      : "";
    const targetUrl = new URL(`${upstreamManifest}${qs}`).toString();

    const { response: upstreamRes, finalUrl: manifestEffectiveUrl } = await followRedirects(targetUrl, {
      "User-Agent": req.get("user-agent") || DEFAULT_UA,
      Origin: "https://www.iwanttfc.com",
      Referer: "https://www.iwanttfc.com/",
    });

    const xmlText = await upstreamRes.text();
    const selfOrigin = getProxyOrigin(req);
    const rewritten = rewriteDirectMpdUrls(xmlText, manifestEffectiveUrl, selfOrigin);

    res.status(upstreamRes.status);
    res.setHeader("Content-Type", "application/dash+xml; charset=utf-8");
    res.setHeader("Cache-Control", "no-store");
    return res.send(rewritten);
  } catch (err) {
    return res.status(502).send(`Manifest proxy error: ${err.message}`);
  }
});

// Segment proxy for Amagi / Akamai channels
api.get(/^\/seg\/([^/]+)\/(.*)$/, async (req, res) => {
  try {
    const decodedBase = decodeURIComponent(req.params[0]);
    const baseObj = new URL(decodedBase);
    if (!isAllowedSegmentHost(baseObj.hostname)) {
      return res.status(403).send("Host not allowed");
    }

    if (!isAllowedUpstreamUrl(baseObj.toString())) {
      return res.status(403).send("HTTPS CDN host required");
    }

    const cleanBase = baseObj.toString().endsWith("/")
      ? baseObj.toString()
      : `${baseObj.toString()}/`;
    const restAndQs = req.params[1] || "";
    const targetUrl = new URL(restAndQs, cleanBase).toString();
    if (!isAllowedUpstreamUrl(targetUrl)) {
      return res.status(403).send("Target host not allowed");
    }

    const headers = {
      "User-Agent": req.get("user-agent") || DEFAULT_UA,
      Origin: "https://www.iwanttfc.com",
      Referer: "https://www.iwanttfc.com/",
    };
    if (req.get("range")) headers.Range = req.get("range");

    const { response: upstream } = await followRedirects(targetUrl, headers);
    res.status(upstream.status);
    upstream.headers.forEach((value, key) => {
      const lower = key.toLowerCase();
      if (!["content-encoding", "transfer-encoding", "connection"].includes(lower)) {
        res.setHeader(key, value);
      }
    });

    if (upstream.body) {
      const stream = Readable.fromWeb(upstream.body);
      stream.on("error", () => {
        if (!res.headersSent) res.status(502);
        res.end();
      });
      req.on("aborted", () => stream.destroy());
      return stream.pipe(res);
    }
    return res.send(Buffer.from(await upstream.arrayBuffer()));
  } catch (err) {
    return res.status(502).send(`Segment proxy error: ${err.message}`);
  }
});

async function proxyAkamaizedTarget(targetUrl, req, res) {
  const parsed = new URL(targetUrl);
  if (parsed.hostname !== "absp-live.akamaized.net") {
    return res.status(403).send("Host not allowed");
  }
  const extraHeaders = {};
  if (req.headers["range"]) extraHeaders["Range"] = req.headers["range"];

  const { response, finalUrl } = await followRedirects(targetUrl, extraHeaders);
  res.status(response.status);
  const contentType = response.headers.get("content-type") || "application/octet-stream";
  res.setHeader("Content-Type", contentType);
  for (const h of ["cache-control", "accept-ranges", "content-range"]) {
    const val = response.headers.get(h);
    if (val) res.setHeader(h, val);
  }
  if (finalUrl.includes(".mpd") || contentType.includes("dash+xml")) {
    const xml = await response.text();
    return res.send(rewriteGmaMpdUrls(xml, finalUrl, getProxyOrigin(req)));
  }
  if (response.body) {
    const stream = Readable.fromWeb(response.body);
    stream.on("error", () => {
      if (!res.headersSent) res.status(502);
      res.end();
    });
    req.on("aborted", () => stream.destroy());
    return stream.pipe(res);
  }
  return res.send(Buffer.from(await response.arrayBuffer()));
}

api.get("/proxy", async (req, res) => {
  try {
    const targetUrl = req.query.url;
    if (!targetUrl) return res.status(400).send("Missing ?url=");
    if (targetUrl.includes("$") || /%24[A-Za-z0-9_]+%24/i.test(targetUrl)) {
      return res.status(400).send("Unexpanded DASH template");
    }
    return await proxyAkamaizedTarget(targetUrl, req, res);
  } catch (err) {
    return res.status(502).send("Bad Gateway");
  }
});

api.get(/^\/dash\/.+/, async (req, res) => {
  try {
    if (req.url.includes("$") || /%24[A-Za-z0-9_]+%24/i.test(req.url)) {
      return res.status(400).send("Unexpanded DASH template");
    }
    return await proxyAkamaizedTarget(`https://absp-live.akamaized.net${req.url}`, req, res);
  } catch (err) {
    return res.status(502).send("Bad Gateway");
  }
});

api.get(/^\/manifest_.*\.(mp4|m4s|cmfv|cmfa)$/i, async (req, res) => {
  try {
    const fileAndQuery = req.url.replace(/^\//, "");
    const baseDir = lastBaseDirByChannel[lastActiveChannelKey] || GMA_CHANNELS.gmapinoytv.defaultBaseDir;
    return await proxyAkamaizedTarget(new URL(fileAndQuery, baseDir).toString(), req, res);
  } catch (err) {
    return res.status(502).send("Bad Gateway");
  }
});

function startAutoRefreshLoop() {
  setInterval(async () => {
    try {
      const exp = cachedExpMs || parseJwtExpMs(cachedBearer);
      if (!activeRefreshToken) return;
      if (!exp || Date.now() >= exp - 2 * 60_000) {
        console.log("Auto-refreshing token before expiry...");
        await getValidAuthToken(true);
        console.log("Auto-refresh succeeded.");
      }
    } catch (err) {
      console.error("Auto-refresh failed:", err.message);
    }
  }, 5 * 60_000);
}


// Keep public probes separate from authorized proxy routes.
app.get("/healthz", (_req, res) => res.status(200).json({ status: "ok" }));
app.get("/", (_req, res) => res.status(200).json({
  status: "ok",
  message: "Proxy running. Authorized routes require /p/<PROXY_ACCESS_KEY>/...",
}));

const PROXY_ACCESS_KEY = process.env.PROXY_ACCESS_KEY || "";
app.use("/p/:proxyKey", (req, res, next) => {
  if (!PROXY_ACCESS_KEY) {
    return res.status(503).json({ error: "PROXY_ACCESS_KEY is not configured" });
  }
  const candidate = Buffer.from(req.params.proxyKey || "", "utf8");
  const expected = Buffer.from(PROXY_ACCESS_KEY, "utf8");
  if (candidate.length !== expected.length || !crypto.timingSafeEqual(candidate, expected)) {
    return res.status(403).json({ error: "Forbidden" });
  }
  next();
}, api);

app.listen(PORT, HOST, async () => {
  console.log(`Merged server running on ${HOST}:${PORT}`);
  await loadPersistedTokens();
  startAutoRefreshLoop();
});