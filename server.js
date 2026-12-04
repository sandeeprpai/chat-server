const http = require("http");
const https = require("https");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
// Bump this when deploying so /health confirms which server version Render is running.
const RELAY_VERSION = 22;
// Set this in Render before using /admin/clients.
// Example: ADMIN_TOKEN=change-me-to-a-long-random-value
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || "";

// In-memory maps only (zero database, zero disk storage)
const clients = new Map();       // userId -> Set<WebSocket>
const lastSeenAt = new Map();    // userId -> ms, mirrored to Firestore when Firebase is enabled
const pendingQueue = new Map();  // recipientId -> Array<JSON string>
const blockEvents = [];          // recent relay-observed block/unblock signals
const signalEvents = [];         // recent non-chat signals, for owner diagnostics
const MAX_BLOCK_EVENTS = 500;
const MAX_SIGNAL_EVENTS = 500;
// Chats are retried by the sender until the recipient confirms delivery. Keep enough
// distinct messages for a long offline period instead of dropping the oldest at 100.
const MAX_PENDING_MESSAGES = 500;

// S3-compatible object storage is used only for album photos/videos and the album manifest.
// Backblaze B2 is the default (free without a card); Cloudflare R2 env vars still work as a
// fallback. Chats, presence and calls stay on the relay/WebRTC path. Credentials live on the
// server; the APK only ever receives short-lived signed URLs.
const LEGACY_R2_ACCOUNT_ID = process.env.R2_ACCOUNT_ID || "";
const LEGACY_R2_ENDPOINT = LEGACY_R2_ACCOUNT_ID
  ? `https://${LEGACY_R2_ACCOUNT_ID}.r2.cloudflarestorage.com`
  : "";
const STORAGE_BUCKET = process.env.B2_BUCKET || process.env.R2_BUCKET || "sancil-albums";
const STORAGE_ACCESS_KEY_ID = process.env.B2_KEY_ID || process.env.R2_ACCESS_KEY_ID || "";
const STORAGE_SECRET_ACCESS_KEY = process.env.B2_APPLICATION_KEY || process.env.R2_SECRET_ACCESS_KEY || "";
const STORAGE_ENDPOINT = (process.env.B2_ENDPOINT || process.env.R2_ENDPOINT || LEGACY_R2_ENDPOINT)
  .replace(/\/+$/, "");

// Tigris & ImageKit multi-cloud support (side-by-side with B2)
const TIGRIS_BUCKET = process.env.TIGRIS_BUCKET || "";
const TIGRIS_ACCESS_KEY_ID = process.env.TIGRIS_KEY_ID || "";
const TIGRIS_SECRET_ACCESS_KEY = process.env.TIGRIS_SECRET_KEY || "";
const TIGRIS_ENDPOINT = (process.env.TIGRIS_ENDPOINT || "").replace(/\/+$/, "");
const TIGRIS_REGION = process.env.TIGRIS_REGION || "auto";

const IMAGEKIT_PUBLIC_KEY = process.env.IMAGEKIT_PUBLIC_KEY || "";
const IMAGEKIT_PRIVATE_KEY = process.env.IMAGEKIT_PRIVATE_KEY || "";
const IMAGEKIT_URL_ENDPOINT = process.env.IMAGEKIT_URL_ENDPOINT || "";
const IMAGEKIT_ENDPOINT = (process.env.IMAGEKIT_ENDPOINT || "").replace(/\/+$/, "");
const IMAGEKIT_BUCKET = process.env.IMAGEKIT_BUCKET || "";
const IMAGEKIT_ACCESS_KEY_ID = process.env.IMAGEKIT_KEY_ID || "";
const IMAGEKIT_SECRET_ACCESS_KEY = process.env.IMAGEKIT_SECRET_KEY || "";
const IMAGEKIT_REGION = process.env.IMAGEKIT_REGION || "auto";

function getStorageConfig(provider) {
  if (provider === "tigris" && TIGRIS_ENDPOINT && TIGRIS_ACCESS_KEY_ID && TIGRIS_SECRET_ACCESS_KEY && TIGRIS_BUCKET) {
    return {
      bucket: TIGRIS_BUCKET,
      accessKeyId: TIGRIS_ACCESS_KEY_ID,
      secretAccessKey: TIGRIS_SECRET_ACCESS_KEY,
      endpoint: TIGRIS_ENDPOINT,
      region: TIGRIS_REGION
    };
  }
  if (provider === "imagekit" && IMAGEKIT_ENDPOINT && IMAGEKIT_ACCESS_KEY_ID && IMAGEKIT_SECRET_ACCESS_KEY && IMAGEKIT_BUCKET) {
    return {
      bucket: IMAGEKIT_BUCKET,
      accessKeyId: IMAGEKIT_ACCESS_KEY_ID,
      secretAccessKey: IMAGEKIT_SECRET_ACCESS_KEY,
      endpoint: IMAGEKIT_ENDPOINT,
      region: IMAGEKIT_REGION
    };
  }
  return {
    bucket: STORAGE_BUCKET,
    accessKeyId: STORAGE_ACCESS_KEY_ID,
    secretAccessKey: STORAGE_SECRET_ACCESS_KEY,
    endpoint: STORAGE_ENDPOINT,
    region: STORAGE_REGION
  };
}

function configuredStorageProviders() {
  const providers = [];
  if (STORAGE_ENDPOINT && STORAGE_ACCESS_KEY_ID && STORAGE_SECRET_ACCESS_KEY && STORAGE_BUCKET) {
    providers.push("b2");
  }
  if (TIGRIS_ENDPOINT && TIGRIS_ACCESS_KEY_ID && TIGRIS_SECRET_ACCESS_KEY && TIGRIS_BUCKET) {
    providers.push("tigris");
  }
  if (IMAGEKIT_ENDPOINT && IMAGEKIT_ACCESS_KEY_ID && IMAGEKIT_SECRET_ACCESS_KEY && IMAGEKIT_BUCKET) {
    providers.push("imagekit");
  }
  return providers;
}

function normalizeStorageProvider(provider) {
  const value = typeof provider === "string" ? provider.trim().toLowerCase() : "";
  return configuredStorageProviders().includes(value) ? value : "";
}

async function resolveStorageProvider(key, preferred) {
  const explicit = normalizeStorageProvider(preferred);
  if (explicit) return explicit;
  for (const provider of configuredStorageProviders()) {
    try {
      const result = await s3Request("HEAD", key, null, "application/octet-stream", null, provider);
      if (result.status >= 200 && result.status < 300) {
        return provider;
      }
    } catch (_) {
      // Try the next configured provider.
    }
  }
  return "";
}

function inferStorageRegion(endpoint) {
  try {
    const host = new URL(endpoint).hostname;
    const b2Match = host.match(/^s3\.([a-z0-9-]+)\.backblazeb2\.com$/i);
    if (b2Match) return b2Match[1];
  } catch (_) {
  }
  return "auto";
}

const STORAGE_REGION = process.env.B2_REGION || process.env.R2_REGION
  || inferStorageRegion(STORAGE_ENDPOINT);
// Also caps large chat attachments; the app keeps files <= 10 MB on the relay path.
const MAX_ALBUM_UPLOAD_BYTES = parseInt(process.env.MAX_ALBUM_UPLOAD_BYTES || "52428800", 10);
const MAX_ALBUM_MANIFEST_BYTES = 1024 * 1024;
// The app update APK and its tiny manifest live in the same B2/R2 bucket as albums.
// Publishing is admin-only; clients receive short-lived signed GET URLs only.
const APP_UPDATE_APK_KEY = process.env.APP_UPDATE_APK_KEY || "app/sancil-chat.apk";
const APP_UPDATE_MANIFEST_KEY = process.env.APP_UPDATE_MANIFEST_KEY || "app/update.json";
const MAX_APP_UPDATE_BYTES = parseInt(process.env.MAX_APP_UPDATE_BYTES || "104857600", 10);
// Files at least 25 MiB are uploaded as up to 5 parallel parts. S3-compatible storage
// requires every non-final multipart part to be at least 5 MiB, so smaller files keep the
// simpler single PUT path.
const ALBUM_MULTIPART_MAX_PARTS = 5;
const ALBUM_MULTIPART_MIN_PART_BYTES = 5 * 1024 * 1024;
const ALBUM_MULTIPART_THRESHOLD_BYTES =
  ALBUM_MULTIPART_MAX_PARTS * ALBUM_MULTIPART_MIN_PART_BYTES;
const CLOUD_CONFIGURED = Boolean(
  (STORAGE_ENDPOINT && STORAGE_ACCESS_KEY_ID && STORAGE_SECRET_ACCESS_KEY && STORAGE_BUCKET) ||
  (TIGRIS_ENDPOINT && TIGRIS_ACCESS_KEY_ID && TIGRIS_SECRET_ACCESS_KEY && TIGRIS_BUCKET) ||
  (IMAGEKIT_PUBLIC_KEY && IMAGEKIT_PRIVATE_KEY && IMAGEKIT_URL_ENDPOINT)
);

function storageProviderName() {
  try {
    const providers = [];
    if (STORAGE_ENDPOINT) providers.push("Backblaze B2");
    if (TIGRIS_ENDPOINT) providers.push("Tigris S3");
    if (IMAGEKIT_URL_ENDPOINT) providers.push("ImageKit.io");
    return providers.length > 0 ? providers.join(", ") : "S3-compatible storage";
  } catch (_) {
  }
  return "S3-compatible storage";
}

function nowIso(ms) {
  return new Date(ms).toISOString();
}

function clientIp(req) {
  const forwarded = req.headers["x-forwarded-for"];
  if (typeof forwarded === "string" && forwarded.length > 0) {
    return forwarded.split(",")[0].trim();
  }
  return req.socket.remoteAddress || null;
}

function log(event, details) {
  console.log(JSON.stringify({ event, at: nowIso(Date.now()), ...details }));
}

function isAdminAuthorized(req) {
  if (!ADMIN_TOKEN) return false;
  return req.headers.authorization === `Bearer ${ADMIN_TOKEN}`;
}

function sendJson(res, status, body) {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(body, null, 2));
}

function isValidUserId(id) {
  return typeof id === "string" && /^[a-z0-9_]{3,24}$/.test(id.trim().toLowerCase());
}

// Firebase Admin is optional. Missing env vars or the npm package must never stop the relay:
// the socket path keeps working and /health simply reports FCM as disabled.
const INBOX_TTL_MS = 30 * 24 * 60 * 60 * 1000;
let firebaseAdmin = null;
let firestoreDb = null;
let fcmMessaging = null;
let firebaseInitError = "not_configured";

try {
  const adminLib = require("firebase-admin");
  const projectId = process.env.FIREBASE_PROJECT_ID || "";
  const clientEmail = process.env.FIREBASE_CLIENT_EMAIL || "";
  // Render stores literal \n escapes in a single-line env var; Admin needs real newlines.
  const privateKey = (process.env.FIREBASE_PRIVATE_KEY || "").replace(/\\n/g, "\n").trim();
  if (projectId && clientEmail && privateKey.includes("PRIVATE KEY") && privateKey.length > 200) {
    firebaseAdmin = adminLib;
    if (!firebaseAdmin.apps.length) {
      firebaseAdmin.initializeApp({
        credential: firebaseAdmin.credential.cert({ projectId, clientEmail, privateKey })
      });
    }
    firestoreDb = firebaseAdmin.firestore();
    fcmMessaging = firebaseAdmin.messaging();
    firebaseInitError = null;
  } else {
    firebaseInitError = "missing_or_invalid_env";
  }
} catch (error) {
  firebaseInitError = error && error.message ? error.message : "init_failed";
}

function inboxDocId(toId, payload) {
  const seed = [
    toId,
    payload.from || "",
    payload.messageId || "",
    payload.timestamp || "",
    typeof payload.text === "string" ? payload.text : "",
    typeof payload.cloudKey === "string" ? payload.cloudKey : ""
  ].join("|");
  return crypto.createHash("sha256").update(seed).digest("hex");
}

function accountRef(userId) {
  if (!firestoreDb) return null;
  return firestoreDb.collection("accounts").doc(userId);
}

function hashAccountPassword(password) {
  const salt = crypto.randomBytes(16);
  const hash = crypto.scryptSync(String(password || ""), salt, 64, {
    N: 16384,
    r: 8,
    p: 1,
    maxmem: 64 * 1024 * 1024
  });
  return salt.toString("hex") + ":" + hash.toString("hex");
}

function verifyAccountPassword(password, stored) {
  if (typeof stored !== "string" || !stored.includes(":")) return false;
  const parts = stored.split(":");
  if (parts.length !== 2) return false;
  try {
    const salt = Buffer.from(parts[0], "hex");
    const expected = Buffer.from(parts[1], "hex");
    const actual = crypto.scryptSync(String(password || ""), salt, expected.length, {
      N: 16384,
      r: 8,
      p: 1,
      maxmem: 64 * 1024 * 1024
    });
    return expected.length === actual.length && crypto.timingSafeEqual(expected, actual);
  } catch (error) {
    return false;
  }
}

// HTTP write endpoints can reuse the same account proof the WebSocket upgrade checks.
// Accounts created before passwords existed remain allowed until a password is set.
async function isAccountRequestAuthorized(req, userId) {
  const account = await readAccount(userId);
  if (!account || !account.passwordHash) return true;
  const authHeader = typeof req.headers.authorization === "string"
    ? req.headers.authorization
    : "";
  const token = authHeader.startsWith("Bearer ")
    ? authHeader.slice("Bearer ".length).trim()
    : "";
  return verifyAccountPassword(token, account.passwordHash);
}

function hashResetToken(token) {
  return crypto.createHash("sha256").update(String(token || "")).digest("hex");
}

async function readAccount(userId) {
  const ref = accountRef(userId);
  if (!ref) return null;
  const snap = await ref.get();
  return snap.exists ? snap.data() || {} : null;
}

function inboxRef(userId) {
  return firestoreDb.collection("inbox").doc(userId).collection("messages");
}

async function persistInboxAndNotify(toId, payload) {
  if (!firestoreDb || toId === "admin") return;
  const id = inboxDocId(toId, payload);
  const timestamp = Number(payload.timestamp) || Date.now();
  const silent = payload.silent === true;
  await inboxRef(toId).doc(id).set({
    payload,
    to: toId,
    from: payload.from || "",
    type: payload.type || "chat",
    messageId: String(payload.messageId || ""),
    timestamp,
    silent,
    // Numeric values keep retries from resetting the 30-day expiry window.
    createdAt: timestamp,
    updatedAt: Date.now()
  }, { merge: true });
  // Only real chat messages and cloud-file metadata should ring the phone. Relationship and
  // identity signals are durable but must not produce a "New message" push notification.
  const pushType = payload && (payload.type === "chat" || payload.type === "cloud_file");
  if (pushType && !silent) {
    await sendFcmPush(toId, payload);
  }
}

async function sendFcmPush(toId, payload) {
  if (!fcmMessaging || !firestoreDb) return false;
  const deviceSnap = await firestoreDb.collection("fcmTokens").doc(toId)
    .collection("devices").get();
  const tokens = [];
  deviceSnap.forEach((doc) => {
    const t = doc.data() && doc.data().token;
    if (t) tokens.push(t);
  });
  // Backwards compat: older clients stored a single token on the parent doc.
  if (tokens.length === 0) {
    const legacy = await firestoreDb.collection("fcmTokens").doc(toId).get();
    const t = legacy.exists ? legacy.data().token : "";
    if (t) tokens.push(t);
  }
  if (tokens.length === 0) {
    log("fcm_no_token", { toId });
    return false;
  }

  // Deliberately generic. Full message text stays in the relay inbox and is deleted after the
  // app confirms it stored the message; FCM is only a doorbell.
  let anySent = false;
  for (const t of tokens) {
    const message = {
      token: t,
      notification: {
        title: "Sancil Chat",
        body: "New message"
      },
      data: {
        type: "chat_sync",
        messageId: String(payload.messageId || ""),
        timestamp: String(payload.timestamp || "")
      },
      android: {
        priority: "high",
        notification: {
          channelId: "sancil_chat_msg_channel",
          sound: "default"
        }
      }
    };
    try {
      await fcmMessaging.send(message);
      anySent = true;
      log("fcm_sent", { toId, messageId: String(payload.messageId || "") });
    } catch (error) {
      const code = error && error.code ? error.code : "";
      if (code.includes("registration-token-not-registered") || code.includes("invalid-argument")) {
        // Remove the stale device token.
        const devices = await firestoreDb.collection("fcmTokens").doc(toId)
          .collection("devices").get();
        devices.forEach((doc) => {
          if (doc.data() && doc.data().token === t) {
            doc.ref.delete().catch(() => {});
          }
        });
      }
      log("fcm_send_failed", { toId, code });
    }
  }
  return anySent;
}

async function flushFirestoreInbox(userId, ws) {
  if (!firestoreDb || ws.readyState !== ws.OPEN) return;
  try {
    const snapshot = await inboxRef(userId)
      .orderBy("timestamp", "asc")
      .limit(MAX_PENDING_MESSAGES)
      .get();
    for (const doc of snapshot.docs) {
      const data = doc.data();
      if (!data || !data.payload) continue;
      if (ws.readyState !== ws.OPEN) break;
      ws.send(JSON.stringify(data.payload));
    }
    if (snapshot.docs.length > 0) {
      log("flushed_firestore_inbox", { userId, count: snapshot.docs.length });
    }
  } catch (error) {
    log("firestore_inbox_flush_failed", {
      userId,
      error: error && error.message ? error.message : String(error)
    });
  }
}

async function purgeExpiredInbox() {
  if (!firestoreDb) return;
  try {
    const cutoff = Date.now() - INBOX_TTL_MS;
    const snapshot = await firestoreDb.collectionGroup("messages")
      .where("createdAt", "<", cutoff)
      .limit(500)
      .get();
    if (snapshot.empty) return;
    const batch = firestoreDb.batch();
    snapshot.docs.forEach((doc) => batch.delete(doc.ref));
    await batch.commit();
    log("purged_expired_inbox", { count: snapshot.size });
  } catch (error) {
    log("inbox_purge_failed", { error: error && error.message ? error.message : String(error) });
  }
}

if (firestoreDb) {
  setInterval(() => purgeExpiredInbox().catch(() => {}), 6 * 60 * 60 * 1000);
  purgeExpiredInbox().catch(() => {});
}

// Presence is server-authoritative so a killed phone cannot leave a stale "last seen now".
// RAM is the immediate source; Firestore keeps it after a relay restart.
function recordLastSeen(userId, at = Date.now()) {
  if (!isValidUserId(userId)) return;
  const id = userId.trim().toLowerCase();
  const previous = lastSeenAt.get(id) || 0;
  const value = Math.max(previous, Number(at) || Date.now());
  lastSeenAt.set(id, value);
  if (!firestoreDb) return;
  firestoreDb.collection("presence").doc(id).set({
    lastSeenAt: value,
    updatedAt: Date.now()
  }, { merge: true }).catch((error) => {
    log("presence_write_failed", {
      userId: id,
      error: error && error.message ? error.message : String(error)
    });
  });
}

async function readLastSeen(userId) {
  const id = isValidUserId(userId) ? userId.trim().toLowerCase() : "";
  if (!id) return 0;
  const local = lastSeenAt.get(id) || 0;
  if (!firestoreDb) return local;
  try {
    const doc = await firestoreDb.collection("presence").doc(id).get();
    const remote = doc.exists ? Number(doc.data().lastSeenAt) || 0 : 0;
    const value = Math.max(local, remote);
    lastSeenAt.set(id, value);
    return value;
  } catch (error) {
    log("presence_read_failed", {
      userId: id,
      error: error && error.message ? error.message : String(error)
    });
    return local;
  }
}

// Both devices derive the same folder from the two chat participants. Length prefixes keep
// pairs unambiguous even when user ids contain underscores.
function chatAlbumScope(userId, peerId) {
  const a = String(userId || "").trim().toLowerCase();
  const b = String(peerId || "").trim().toLowerCase();
  if (!isValidUserId(a) || !isValidUserId(b)) return "";
  const pair = [a, b].sort();
  return `chat_${pair[0].length}_${pair[0]}_${pair[1].length}_${pair[1]}`;
}

// Personal cloud vault. The path contains a passphrase-derived capability, so neither the relay
// nor storage needs a password or a billing account: it only signs short-lived URLs for a small,
// already-encrypted blob. The app derives the same path/key after a reinstall.
const MAX_PERSONAL_STATE_BYTES = 1024 * 1024;
const MAX_CHAT_BACKUP_BYTES = 8 * 1024 * 1024;

function isValidVaultId(value) {
  return typeof value === "string" && /^[a-f0-9]{32}$/.test(value);
}

function personalVaultKey(userId, vaultId, fileName = "state.bin") {
  return `personal/${userId}/${vaultId}/${fileName}`;
}

function recordBlockEvent(action, blocker, blocked, source) {
  blockEvents.push({
    at: Date.now(),
    action,
    blocker,
    blocked,
    source
  });
  if (blockEvents.length > MAX_BLOCK_EVENTS) {
    blockEvents.shift();
  }
}

function recordSignalEvent(details) {
  signalEvents.push({ at: Date.now(), ...details });
  if (signalEvents.length > MAX_SIGNAL_EVENTS) {
    signalEvents.shift();
  }
}

function currentBlockState() {
  // Last event wins for each blocker/blocked pair.
  const latest = new Map();
  for (const event of blockEvents) {
    latest.set(`${event.blocker}|${event.blocked}`, event);
  }
  const active = [];
  for (const event of latest.values()) {
    if (event.action === "blocked") {
      active.push({
        blocker: event.blocker,
        blocked: event.blocked,
        since: nowIso(event.at),
        source: event.source
      });
    }
  }
  active.sort((a, b) => a.blocker.localeCompare(b.blocker) || a.blocked.localeCompare(b.blocked));
  return active;
}

function readJsonBody(req, maxBytes = 4096) {
  return new Promise((resolve, reject) => {
    let raw = "";
    req.on("data", (chunk) => {
      raw += chunk;
      if (raw.length > maxBytes) {
        reject(new Error("Request body too large"));
        req.destroy();
      }
    });
    req.on("end", () => {
      try {
        resolve(raw.length ? JSON.parse(raw) : {});
      } catch (_) {
        reject(new Error("Invalid JSON body"));
      }
    });
    req.on("error", reject);
  });
}

// --- S3-compatible Signature V4 helpers (supports multi-provider: B2 and Tigris) ---

function sha256Hex(value) {
  return crypto.createHash("sha256").update(value).digest("hex");
}

function hmacSha256(key, value) {
  return crypto.createHmac("sha256", key).update(value).digest();
}

function s3SigningKey(secret, dateStamp, region) {
  let key = hmacSha256(`AWS4${secret}`, dateStamp);
  key = hmacSha256(key, region || STORAGE_REGION);
  key = hmacSha256(key, "s3");
  return hmacSha256(key, "aws4_request");
}

// RFC3986 encoding: encodeURIComponent leaves a few characters unescaped that SigV4 requires.
function s3Encode(value) {
  return encodeURIComponent(String(value))
    .replace(/[!'()*]/g, (ch) => "%" + ch.charCodeAt(0).toString(16).toUpperCase());
}

function s3CanonicalQuery(params) {
  // Signed URL generation passes an array of [name, value] pairs; header signing passes an
  // object. Normalizing both shapes here keeps the canonical query identical to the URL query.
  const source = Array.isArray(params) ? params : Object.entries(params || {});
  const entries = source
    .filter((entry) => Array.isArray(entry) && entry.length >= 1)
    .map((entry) => [String(entry[0]), String(entry[1] == null ? "" : entry[1])]);
  entries.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  return entries.map(([name, value]) => `${s3Encode(name)}=${s3Encode(value)}`).join("&");
}

function s3CanonicalUri(key, provider) {
  const cfg = getStorageConfig(provider);
  const safeKey = String(key || "").replace(/^\/+/, "");
  return "/" + s3Encode(cfg.bucket) + "/" + safeKey.split("/").map(s3Encode).join("/");
}

function s3Host(provider) {
  const cfg = getStorageConfig(provider);
  return new URL(cfg.endpoint).host;
}

function s3Url(key, queryParams, provider) {
  const cfg = getStorageConfig(provider);
  const query = s3CanonicalQuery(queryParams);
  return new URL(cfg.endpoint + s3CanonicalUri(key, provider) + (query ? "?" + query : ""));
}

function s3Timestamp() {
  const now = new Date();
  return {
    amzDate: now.toISOString().replace(/[:-]|\.\d{3}/g, ""),
    dateStamp: now.toISOString().slice(0, 10).replace(/-/g, "")
  };
}

function s3PresignUrl(method, key, expiresSeconds, contentType, extraParams, provider) {
  const cfg = getStorageConfig(provider);
  const { amzDate, dateStamp } = s3Timestamp();
  const host = s3Host(provider);
  const headers = contentType ? { "content-type": contentType, host } : { host };
  const signedHeaders = Object.keys(headers).sort();
  const canonicalHeaders = signedHeaders
    .map((name) => `${name}:${String(headers[name]).trim()}\n`)
    .join("");
  const credential = `${cfg.accessKeyId}/${dateStamp}/${cfg.region}/s3/aws4_request`;
  const params = [
    ["X-Amz-Algorithm", "AWS4-HMAC-SHA256"],
    // AWS SDKs add this to presigned URLs; B2's examples include it too. The client never
    // sends the header, so only the host is signed, but B2 uses this value as the payload
    // hash when verifying the signature.
    ["X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD"],
    ["X-Amz-Credential", credential],
    ["X-Amz-Date", amzDate],
    ["X-Amz-Expires", String(expiresSeconds)],
    ["X-Amz-SignedHeaders", signedHeaders.join(";")]
  ];
  if (extraParams) {
    for (const [name, value] of Object.entries(extraParams)) {
      params.push([name, value == null ? "" : String(value)]);
    }
  }
  const canonicalQuery = s3CanonicalQuery(params);
  const canonicalRequest = [
    method,
    s3CanonicalUri(key, provider),
    canonicalQuery,
    canonicalHeaders,
    signedHeaders.join(";"),
    "UNSIGNED-PAYLOAD"
  ].join("\n");
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    `${dateStamp}/${cfg.region}/s3/aws4_request`,
    sha256Hex(canonicalRequest)
  ].join("\n");
  const signature = crypto
    .createHmac("sha256", s3SigningKey(cfg.secretAccessKey, dateStamp, cfg.region))
    .update(stringToSign)
    .digest("hex");
  return `${cfg.endpoint}${s3CanonicalUri(key, provider)}?${canonicalQuery}&X-Amz-Signature=${signature}`;
}

function s3SignedHeaders(method, key, body, contentType, queryParams, provider) {
  const cfg = getStorageConfig(provider);
  const { amzDate, dateStamp } = s3Timestamp();
  const payloadHash = sha256Hex(body || "");
  const headers = {
    "content-type": contentType || "application/octet-stream",
    host: s3Host(provider),
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate
  };
  const signedHeaders = Object.keys(headers).sort();
  const canonicalHeaders = signedHeaders
    .map((name) => `${name}:${String(headers[name]).trim()}\n`)
    .join("");
  const canonicalRequest = [
    method,
    s3CanonicalUri(key, provider),
    s3CanonicalQuery(queryParams),
    canonicalHeaders,
    signedHeaders.join(";"),
    payloadHash
  ].join("\n");
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    `${dateStamp}/${cfg.region}/s3/aws4_request`,
    sha256Hex(canonicalRequest)
  ].join("\n");
  const signature = crypto
    .createHmac("sha256", s3SigningKey(cfg.secretAccessKey, dateStamp, cfg.region))
    .update(stringToSign)
    .digest("hex");
  headers.Authorization =
    `AWS4-HMAC-SHA256 Credential=${cfg.accessKeyId}/${dateStamp}/${cfg.region}/s3/aws4_request, ` +
    `SignedHeaders=${signedHeaders.join(";")}, Signature=${signature}`;
  return headers;
}

function s3Request(method, key, body, contentType, queryParams, provider) {
  return new Promise((resolve, reject) => {
    const url = s3Url(key, queryParams, provider);
    const payload = body ? Buffer.from(body) : Buffer.alloc(0);
    const headers = s3SignedHeaders(method, key, payload, contentType, queryParams, provider);
    headers["content-length"] = String(payload.length);
    const transport = url.protocol === "http:" ? http : https;
    const req = transport.request(url, { method, headers }, (res) => {
      let raw = "";
      res.setEncoding("utf8");
      res.on("data", (chunk) => {
        raw += chunk;
        if (raw.length > 4 * 1024 * 1024) {
          req.destroy(new Error("Object storage response too large"));
        }
      });
      res.on("end", () => resolve({ status: res.statusCode || 0, body: raw }));
    });
    req.on("error", reject);
    if (payload.length > 0) {
      req.write(payload);
    }
    req.end();
  });
}

function safeAlbumName(name) {
  return String(name || "album")
    .replace(/[^a-zA-Z0-9._-]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 80) || "album";
}

function isValidAlbumId(id) {
  return typeof id === "string" && /^[A-Za-z0-9_-]{4,80}$/.test(id);
}

function isValidAlbumKey(scope, key) {
  return typeof key === "string" && key.startsWith(`albums/${scope}/`)
    && !key.includes("..") && key.length <= 512;
}

function isValidUploadId(uploadId) {
  return typeof uploadId === "string" && uploadId.length > 0 && uploadId.length <= 1024
    && !/[\u0000-\u001f\u007f]/.test(uploadId);
}

function parseUploadId(xml) {
  const match = String(xml || "").match(
    /<UploadId>(?:<!\[CDATA\[)?([\s\S]*?)(?:\]\]>)?<\/UploadId>/i);
  return match ? match[1].trim() : "";
}

function escapeXml(value) {
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

function xmlText(value) {
  return String(value == null ? "" : value)
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, "$1")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, "\"")
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, "&");
}

/**
 * B2 is versioned. A plain S3 DELETE only inserts a hide marker, so the old versions still
 * appear in the bucket. List every version of this key and delete each version explicitly.
 */
function parseObjectVersions(xml, exactKey) {
  const result = [];
  const blocks = String(xml || "").match(/<(Version|DeleteMarker)>[\s\S]*?<\/\1>/g) || [];
  for (const block of blocks) {
    const keyMatch = block.match(/<Key>([\s\S]*?)<\/Key>/i);
    const idMatch = block.match(/<VersionId>([\s\S]*?)<\/VersionId>/i);
    if (!keyMatch || !idMatch) {
      continue;
    }
    const versionId = xmlText(idMatch[1]).trim();
    if (xmlText(keyMatch[1]).trim() === exactKey && versionId) {
      result.push({ versionId, deleteMarker: /^<DeleteMarker>/.test(block) });
    }
  }
  return result;
}

async function deleteStoredObject(key, provider) {
  let listingOk = false;
  let versions = [];
  try {
    const listed = await s3Request("GET", key, null, "application/octet-stream", {
      versions: "",
      prefix: key,
      "max-keys": "1000"
    }, provider);
    if (listed.status >= 200 && listed.status < 300) {
      listingOk = true;
      versions = parseObjectVersions(listed.body, key);
    }
  } catch (_) {
    // Providers without ListObjectVersions fall back to a plain DELETE below.
  }

  if (listingOk && versions.length > 0) {
    for (const version of versions) {
      const result = await s3Request("DELETE", key, null, "application/octet-stream", {
        versionId: version.versionId
      }, provider);
      if (!(result.status >= 200 && result.status < 300) && result.status !== 404) {
        throw new Error(`Storage version delete failed (${result.status})`);
      }
    }
    return versions.length;
  }
  if (listingOk) {
    return 0;
  }

  const result = await s3Request("DELETE", key, null, "application/octet-stream", null, provider);
  if ((result.status >= 200 && result.status < 300) || result.status === 404) {
    return 0;
  }
  throw new Error(`Storage delete failed (${result.status})`);
}

function buildCompleteUploadXml(parts) {
  const nodes = parts
    .map((part) => `<Part><PartNumber>${part.partNumber}</PartNumber>`
      + `<ETag>${escapeXml(part.etag)}</ETag></Part>`)
    .join("");
  return `<?xml version="1.0" encoding="UTF-8"?>`
    + `<CompleteMultipartUpload>${nodes}</CompleteMultipartUpload>`;
}

// Albums use `albums/<scope>/...`, large chat attachments use `files/<scope>/...`. Both
// objects are private and reachable only through short-lived signed URLs from this relay.
function objectPrefix(kind) {
  return kind === "chat" ? "files" : "albums";
}

function isValidScopedObjectKey(scope, key, kind) {
  return typeof key === "string" && key.startsWith(`${objectPrefix(kind)}/${scope}/`)
    && !key.includes("..") && key.length <= 512;
}

function objectEvent(kind, name) {
  return `${kind === "chat" ? "chat_file" : "album"}_${name}`;
}

async function respondUploadUrls(res, options) {
  const { userId, peerId, scope, key, mime, size, kind, provider } = options;
  if (size < ALBUM_MULTIPART_THRESHOLD_BYTES) {
    // Sign only the host header: the app sends no Content-Type, which keeps presigned
    // PUTs compatible with Backblaze B2 and R2.
    const uploadUrl = s3PresignUrl("PUT", key, 900, null, null, provider);
    log(objectEvent(kind, "upload_url"), { userId, peerId, scope, size, key, provider });
    sendJson(res, 200, { ok: true, key, uploadUrl, multipart: false, mime, expiresIn: 900, provider });
    return;
  }

  try {
    const created = await s3Request("POST", key, "", "application/octet-stream", { uploads: "" }, provider);
    if (created.status < 200 || created.status >= 300) {
      sendJson(res, 502, { ok: false, error: `Multipart start failed (${created.status})` });
      return;
    }
    const uploadId = parseUploadId(created.body);
    if (!uploadId) {
      sendJson(res, 502, { ok: false, error: "Storage did not return an upload id" });
      return;
    }
    const partSize = Math.max(ALBUM_MULTIPART_MIN_PART_BYTES,
      Math.ceil(size / ALBUM_MULTIPART_MAX_PARTS));
    const parts = [];
    for (let start = 0, partNumber = 1; start < size; start += partSize, partNumber++) {
      const end = Math.min(start + partSize - 1, size - 1);
      parts.push({
        partNumber,
        start,
        end,
        uploadUrl: s3PresignUrl("PUT", key, 900, null, {
          partNumber: String(partNumber),
          uploadId
        }, provider)
      });
    }
    log(objectEvent(kind, "multipart_start"), {
      userId, peerId, scope, size, key, uploadId, partCount: parts.length, provider
    });
    sendJson(res, 200, {
      ok: true, key, uploadId, multipart: true, partSize, parts, mime, expiresIn: 900, provider
    });
  } catch (error) {
    sendJson(res, 502, { ok: false, error: error.message });
  }
}

async function respondCompleteUpload(res, options) {
  const { userId, peerId, scope, key, uploadId, rawParts, kind, provider } = options;
  if (!scope || !isValidScopedObjectKey(scope, key, kind) || !isValidUploadId(uploadId)
      || rawParts.length < 1 || rawParts.length > ALBUM_MULTIPART_MAX_PARTS) {
    sendJson(res, 400, { ok: false, error: "Invalid multipart completion request" });
    return;
  }
  const parts = [];
  for (const raw of rawParts) {
    const partNumber = Number(raw && raw.partNumber);
    const etag = typeof (raw && raw.etag) === "string" ? raw.etag.trim() : "";
    if (!Number.isInteger(partNumber) || partNumber < 1
        || partNumber > ALBUM_MULTIPART_MAX_PARTS || !etag || etag.length > 256) {
      sendJson(res, 400, { ok: false, error: "Invalid multipart part" });
      return;
    }
    parts.push({ partNumber, etag });
  }
  parts.sort((a, b) => a.partNumber - b.partNumber);
  if (new Set(parts.map((part) => part.partNumber)).size !== parts.length) {
    sendJson(res, 400, { ok: false, error: "Duplicate multipart part number" });
    return;
  }
  try {
    const result = await s3Request("POST", key, buildCompleteUploadXml(parts),
      "application/xml", { uploadId }, provider);
    if (result.status >= 200 && result.status < 300) {
      log(objectEvent(kind, "multipart_complete"), { userId, peerId, scope, key, provider });
      sendJson(res, 200, { ok: true, key });
    } else {
      sendJson(res, 502, { ok: false, error: `Storage complete failed (${result.status})` });
    }
  } catch (error) {
    sendJson(res, 502, { ok: error.message });
  }
}

async function respondAbortUpload(res, options) {
  const { userId, peerId, scope, key, uploadId, kind, provider } = options;
  if (!scope || !isValidScopedObjectKey(scope, key, kind) || !isValidUploadId(uploadId)) {
    sendJson(res, 400, { ok: false, error: "Invalid multipart abort request" });
    return;
  }
  try {
    const result = await s3Request("DELETE", key, null, "application/octet-stream", { uploadId }, provider);
    if ((result.status >= 200 && result.status < 300) || result.status === 404) {
      log(objectEvent(kind, "multipart_abort"), { userId, peerId, scope, key, provider });
      sendJson(res, 200, { ok: true, key });
    } else {
      sendJson(res, 502, { ok: false, error: `Storage abort failed (${result.status})` });
    }
  } catch (error) {
    sendJson(res, 502, { ok: false, error: error.message });
  }
}

function respondDownloadUrl(res, options) {
  const { scope, key, kind, provider } = options;
  if (!scope || !isValidScopedObjectKey(scope, key, kind)) {
    sendJson(res, 400, { ok: false, error: "Invalid object key for this chat" });
    return;
  }
  sendJson(res, 200, {
    ok: true, key, downloadUrl: s3PresignUrl("GET", key, 900, null, null, provider), expiresIn: 900, provider
  });
}

function parseAppUpdateManifest(raw) {
  const manifest = JSON.parse(raw);
  const versionCode = Number(manifest.versionCode);
  if (!Number.isInteger(versionCode) || versionCode <= 0) {
    throw new Error("Invalid update versionCode");
  }
  const apkKey = typeof manifest.apkKey === "string" ? manifest.apkKey : APP_UPDATE_APK_KEY;
  if (apkKey !== APP_UPDATE_APK_KEY || apkKey.includes("..")) {
    throw new Error("Invalid update APK key");
  }
  return {
    versionCode,
    versionName: typeof manifest.versionName === "string" ? manifest.versionName : `v${versionCode}`,
    notes: typeof manifest.notes === "string" ? manifest.notes.slice(0, 1000) : "",
    size: Number(manifest.size) > 0 ? Number(manifest.size) : 0,
    apkKey,
    updatedAt: typeof manifest.updatedAt === "string" ? manifest.updatedAt : ""
  };
}

function buildHealthFeatures() {
  const features = [
    "admin_clients", "admin_blocks", "admin_unblock", "admin_signals", "signal_logs",
    "flush_logs", "socket_dedupe", "chat_retry_dedupe", "album_cloud_b2",
    "album_chat_scoped", "album_multipart_upload", "chat_file_cloud_b2",
    "album_presigned_url_fixed", "album_delete_all_versions",
    "presence_authoritative_last_seen", "socket_aware_file_routing",
    "e2ee_opaque_payload", "personal_cloud_vault", "app_update_b2"
  ];
  if (fcmMessaging) features.push("fcm_push");
  if (firestoreDb) features.push("firestore_inbox");
  return features;
}

const server = http.createServer(async (req, res) => {
  let url;
  try {
    url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  } catch (_) {
    res.writeHead(400);
    res.end("Bad Request");
    return;
  }

  // Simple HTTP health check endpoint for Render / uptime checks
  if (url.pathname === "/" || url.pathname === "/health") {
    sendJson(res, 200, {
      ok: true,
      service: "sancil-chat-relay",
      version: RELAY_VERSION,
      features: buildHealthFeatures(),
      services: {
        fcm: Boolean(fcmMessaging),
        firestore: Boolean(firestoreDb)
      },
      firebaseInitError: firebaseInitError && firebaseInitError !== "not_configured"
        ? firebaseInitError
        : null
    });
    return;
  }

  // B2-backed app updates. The client only gets a signed download URL after a newer manifest
  // is found; publishing the APK/manifest requires the relay admin token.
  if (url.pathname === "/api/app/update") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 200, { ok: true, available: false, reason: "cloud_not_configured" });
      return;
    }
    const currentVersion = Number(url.searchParams.get("currentVersion") || 0);
    try {
      const result = await s3Request("GET", APP_UPDATE_MANIFEST_KEY, null, "application/json", {});
      if (result.status === 404) {
        sendJson(res, 200, { ok: true, available: false, reason: "no_manifest" });
        return;
      }
      if (result.status < 200 || result.status >= 300) {
        sendJson(res, 502, { ok: false, error: `Manifest fetch failed (${result.status})` });
        return;
      }
      const manifest = parseAppUpdateManifest(result.body);
      const available = Number.isFinite(currentVersion) && manifest.versionCode > currentVersion;
      sendJson(res, 200, {
        ok: true,
        available,
        versionCode: manifest.versionCode,
        versionName: manifest.versionName,
        notes: manifest.notes,
        size: manifest.size,
        updatedAt: manifest.updatedAt,
        downloadUrl: available
          ? s3PresignUrl("GET", APP_UPDATE_APK_KEY, 900)
          : "",
        expiresIn: available ? 900 : 0
      });
    } catch (error) {
      sendJson(res, 200, { ok: true, available: false, reason: "invalid_manifest" });
    }
    return;
  }

  // Admin: returns a signed PUT URL for the fixed update APK object in B2.
  if (url.pathname === "/api/app/update/upload-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED || !isAdminAuthorized(req)) {
      sendJson(res, 403, { ok: false, error: "Admin token required" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const size = Number(body.size);
    if (!Number.isFinite(size) || size <= 0 || size > MAX_APP_UPDATE_BYTES) {
      sendJson(res, 400, { ok: false, error: "Invalid APK size" });
      return;
    }
    sendJson(res, 200, {
      ok: true,
      key: APP_UPDATE_APK_KEY,
      uploadUrl: s3PresignUrl("PUT", APP_UPDATE_APK_KEY, 900, "application/vnd.android.package-archive"),
      expiresIn: 900
    });
    return;
  }

  // Admin: publishes the manifest after the APK is uploaded, which makes it visible to clients.
  if (url.pathname === "/api/app/update/publish") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED || !isAdminAuthorized(req)) {
      sendJson(res, 403, { ok: false, error: "Admin token required" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const versionCode = Number(body.versionCode);
    const versionName = typeof body.versionName === "string" ? body.versionName.trim() : "";
    const size = Number(body.size);
    if (!Number.isInteger(versionCode) || versionCode <= 0 || versionName.length === 0
        || versionName.length > 40 || !Number.isFinite(size) || size <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid update manifest" });
      return;
    }
    const manifest = {
      versionCode,
      versionName,
      notes: typeof body.notes === "string" ? body.notes.slice(0, 1000) : "",
      size,
      apkKey: APP_UPDATE_APK_KEY,
      updatedAt: nowIso(Date.now())
    };
    try {
      const result = await s3Request("PUT", APP_UPDATE_MANIFEST_KEY,
        JSON.stringify(manifest), "application/json", {});
      if (result.status < 200 || result.status >= 300) {
        sendJson(res, 502, { ok: false, error: `Manifest publish failed (${result.status})` });
        return;
      }
      log("app_update_published", { versionCode, versionName, size, key: APP_UPDATE_APK_KEY });
      sendJson(res, 200, { ok: true, manifest });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Registers the device's current FCM token. Tokens are tiny and belong to the relay, not the APK.
  if (url.pathname === "/api/fcm/token") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 16384);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const token = typeof body.token === "string" ? body.token.trim() : "";
    const deviceId = typeof body.deviceId === "string" && body.deviceId.trim()
      ? body.deviceId.trim().slice(0, 64) : "default";
    if (!userId || !token || token.length > 4096) {
      sendJson(res, 400, { ok: false, error: "Invalid userId or FCM token" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 200, { ok: true, enabled: false });
      return;
    }
    try {
      // Per-device tokens so a message can reach every device of a multi-device account.
      await firestoreDb.collection("fcmTokens").doc(userId)
        .collection("devices").doc(deviceId).set({
          token,
          platform: typeof body.platform === "string" ? body.platform : "android",
          deviceId,
          updatedAt: firebaseAdmin.firestore.FieldValue.serverTimestamp()
        }, { merge: true });
      sendJson(res, 200, { ok: true, enabled: true });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Durable mailbox. The app calls this on open and whenever FCM rings; docs are removed only
  // after the app confirms it injected them into the local chat database.
  if (url.pathname === "/api/inbox/sync") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    const userId = url.searchParams.get("userId") || "";
    const deviceId = (url.searchParams.get("deviceId") || "default").trim().slice(0, 64) || "default";
    if (!isValidUserId(userId)) {
      sendJson(res, 400, { ok: false, error: "Invalid userId" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 200, { ok: true, enabled: false, messages: [] });
      return;
    }
    try {
      const snapshot = await inboxRef(userId.trim().toLowerCase())
        .orderBy("timestamp", "asc")
        .limit(MAX_PENDING_MESSAGES)
        .get();
      const messages = [];
      for (const doc of snapshot.docs) {
        const data = doc.data();
        if (!data || !data.payload) continue;
        const acked = Array.isArray(data.ackedDevices) ? data.ackedDevices : [];
        if (acked.indexOf(deviceId) >= 0) continue;
        messages.push({ id: doc.id, payload: data.payload });
      }
      sendJson(res, 200, { ok: true, enabled: true, messages });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  if (url.pathname === "/api/inbox/ack") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 65536);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const deviceId = (typeof body.deviceId === "string" && body.deviceId.trim())
      ? body.deviceId.trim().slice(0, 64) : "default";
    const ids = Array.isArray(body.messageIds) ? body.messageIds : [];
    if (!userId || ids.length === 0 || ids.length > 1000) {
      sendJson(res, 400, { ok: false, error: "Invalid ack request" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 200, { ok: true, enabled: false });
      return;
    }
    try {
      const ref = inboxRef(userId);
      const validIds = ids.filter((id) => typeof id === "string" && /^[a-f0-9]{64}$/.test(id));
      // Device list for this account, used to decide when a doc is fully acked.
      const deviceSnap = await firestoreDb.collection("fcmTokens").doc(userId)
        .collection("devices").get();
      const deviceCount = Math.max(1, deviceSnap.size);
      for (let i = 0; i < validIds.length; i += 500) {
        const chunk = validIds.slice(i, i + 500);
        for (const id of chunk) {
          const docRef = ref.doc(id);
          const snap = await docRef.get();
          if (!snap.exists) continue;
          const data = snap.data() || {};
          const acked = Array.isArray(data.ackedDevices) ? data.ackedDevices.slice() : [];
          if (acked.indexOf(deviceId) < 0) acked.push(deviceId);
          if (acked.length >= deviceCount) {
            await docRef.delete();
          } else {
            await docRef.update({ ackedDevices: acked, updatedAt: Date.now() });
          }
        }
      }
      sendJson(res, 200, { ok: true, enabled: true, acknowledged: validIds.length });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Read-state sync: last-read timestamp per user per peer, synced across devices.
  if (url.pathname === "/api/read-state/upload") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 1024);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const lastReadAt = Number(body.lastReadAt) || 0;
    if (!userId || !peerId || userId === peerId) {
      sendJson(res, 400, { ok: false, error: "Invalid userId or peerId" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 200, { ok: true, enabled: false });
      return;
    }
    try {
      await firestoreDb.collection("readState").doc(userId).collection("peers").doc(peerId).set({
        lastReadAt,
        updatedAt: firebaseAdmin.firestore.FieldValue.serverTimestamp()
      }, { merge: true });
      sendJson(res, 200, { ok: true, enabled: true });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  if (url.pathname === "/api/read-state/get") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    const userId = isValidUserId(url.searchParams.get("userId") || "") ? url.searchParams.get("userId").trim().toLowerCase() : "";
    if (!userId) {
      sendJson(res, 400, { ok: false, error: "Invalid userId" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 200, { ok: true, lastReadAtMap: {} });
      return;
    }
    try {
      const snapshot = await firestoreDb.collection("readState").doc(userId).collection("peers").get();
      const lastReadAtMap = {};
      snapshot.forEach((doc) => {
        const data = doc.data();
        if (data && typeof data.lastReadAt === "number") {
          lastReadAtMap[doc.id] = data.lastReadAt;
        }
      });
      sendJson(res, 200, { ok: true, enabled: true, lastReadAtMap });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Authoritative last-seen time. The app compares this with any locally stored value and keeps
  // the newest, so a delayed/offline presence signal can never turn into "last seen now".
  if (url.pathname === "/api/presence/last-seen") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    const peerId = url.searchParams.get("peerId") || "";
    if (!isValidUserId(peerId)) {
      sendJson(res, 400, { ok: false, error: "Invalid userId" });
      return;
    }
    try {
      const at = await readLastSeen(peerId);
      sendJson(res, 200, { ok: true, lastSeenAt: at });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Senders ask this before choosing a transfer path. A live socket allows cheap direct chunks;
  // anything else means B2, because relay RAM and offline chunk queues can disappear on restart.
  if (url.pathname === "/api/presence/socket") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    const peerId = url.searchParams.get("peerId") || "";
    if (!isValidUserId(peerId)) {
      sendJson(res, 400, { ok: false, error: "Invalid userId" });
      return;
    }
    sendJson(res, 200, { ok: true, peerId: peerId.trim().toLowerCase(),
      connected: isSocketConnected(peerId) });
    return;
  }

  // Owner-only list of currently connected sockets.
  // This is the closest thing to "connected devices" the relay can know:
  // one WebSocket normally means one app session/device.
  if (url.pathname === "/admin/clients") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!ADMIN_TOKEN) {
      sendJson(res, 503, { ok: false, error: "ADMIN_TOKEN is not configured" });
      return;
    }
    if (!isAdminAuthorized(req)) {
      sendJson(res, 401, { ok: false, error: "Unauthorized" });
      return;
    }

    const connectedUsers = [];
    for (const [userId, sockets] of clients.entries()) {
      connectedUsers.push({
        userId,
        socketCount: sockets.size,
        sockets: Array.from(sockets).map((ws) => ({
          connectedAt: nowIso(ws.connectedAt),
          lastSeenAt: nowIso(ws.lastSeenAt),
          ip: ws.ip || null,
          userAgent: ws.userAgent || null
        }))
      });
    }
    connectedUsers.sort((a, b) => a.userId.localeCompare(b.userId));

    let queuedMessages = 0;
    const queueDetails = [];
    for (const [recipientId, queue] of pendingQueue.entries()) {
      queuedMessages += queue.length;
      queueDetails.push({
        recipientId,
        count: queue.length,
        types: queue.slice(0, 10).map((raw) => {
          try {
            return JSON.parse(raw).type || "chat";
          } catch (_) {
            return "invalid";
          }
        })
      });
    }

    sendJson(res, 200, {
      ok: true,
      generatedAt: nowIso(Date.now()),
      connectedSockets: wss.clients.size,
      connectedUsers,
      pendingQueue: {
        users: pendingQueue.size,
        messages: queuedMessages,
        details: queueDetails
      }
    });
    return;
  }

  // Owner-only view of block signals the relay has observed since the last restart.
  if (url.pathname === "/admin/blocks") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!ADMIN_TOKEN) {
      sendJson(res, 503, { ok: false, error: "ADMIN_TOKEN is not configured" });
      return;
    }
    if (!isAdminAuthorized(req)) {
      sendJson(res, 401, { ok: false, error: "Unauthorized" });
      return;
    }

    sendJson(res, 200, {
      ok: true,
      generatedAt: nowIso(Date.now()),
      note: "Relay-observed only; blocks made while offline are not visible until relayed.",
      currentBlocks: currentBlockState(),
      events: blockEvents.slice().reverse().map((event) => ({
        at: nowIso(event.at),
        action: event.action,
        blocker: event.blocker,
        blocked: event.blocked,
        source: event.source
      }))
    });
    return;
  }

  // Owner override. Sends an admin_unblock signal to both ids so both local databases
  // clear their block flags for each other. Works immediately if both are connected;
  // otherwise the signal is queued in RAM until they reconnect.
  if (url.pathname === "/admin/unblock") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!ADMIN_TOKEN) {
      sendJson(res, 503, { ok: false, error: "ADMIN_TOKEN is not configured" });
      return;
    }
    if (!isAdminAuthorized(req)) {
      sendJson(res, 401, { ok: false, error: "Unauthorized" });
      return;
    }

    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }

    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    if (!userId || !peerId || userId === peerId) {
      sendJson(res, 400, {
        ok: false,
        error: "Provide two different valid userId values (3-24 lowercase letters, numbers or underscore)"
      });
      return;
    }

    const sendTo = [
      { targetId: userId, otherId: peerId },
      { targetId: peerId, otherId: userId }
    ];
    const sentTo = [];
    for (const item of sendTo) {
      const raw = JSON.stringify({
        type: "admin_unblock",
        from: "admin",
        to: item.targetId,
        peerId: item.otherId,
        timestamp: Date.now()
      });
      const delivered = deliverOrQueue(item.targetId, raw);
      log("admin_unblock_sent", {
        targetId: item.targetId,
        peerId: item.otherId,
        delivered,
        queued: !delivered
      });
      sentTo.push({ userId: item.targetId, peerId: item.otherId, delivered, queued: !delivered });
    }

    recordBlockEvent("unblocked_by_admin", peerId, userId, "admin");
    recordBlockEvent("unblocked_by_admin", userId, peerId, "admin");

    sendJson(res, 200, {
      ok: true,
      message: "Unblock signal sent to both users",
      sentTo
    });
    return;
  }

  // Owner-only history of relationship/call signals, without chat message text.
  if (url.pathname === "/admin/signals") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!ADMIN_TOKEN) {
      sendJson(res, 503, { ok: false, error: "ADMIN_TOKEN is not configured" });
      return;
    }
    if (!isAdminAuthorized(req)) {
      sendJson(res, 401, { ok: false, error: "Unauthorized" });
      return;
    }

    sendJson(res, 200, {
      ok: true,
      generatedAt: nowIso(Date.now()),
      note: "Recent non-chat signals since server restart; chat text is never stored.",
      signals: signalEvents.slice().reverse().map((event) => ({
        at: nowIso(event.at),
        type: event.type,
        from: event.from,
        to: event.to,
        delivered: event.delivered,
        queued: event.queued
      }))
    });
    return;
  }

  // Album cloud status. The app uses this to show "Local only" instead of failing silently
  // when object storage has not been configured on the server yet.
  if (url.pathname === "/api/cloud/status") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    sendJson(res, 200, {
      ok: true,
      enabled: CLOUD_CONFIGURED,
      provider: storageProviderName(),
      maxUploadBytes: Number.isFinite(MAX_ALBUM_UPLOAD_BYTES) ? MAX_ALBUM_UPLOAD_BYTES : 52428800,
      multipartParts: ALBUM_MULTIPART_MAX_PARTS,
      multipartThresholdBytes: ALBUM_MULTIPART_THRESHOLD_BYTES
    });
    return;
  }

  // Personal encrypted state blob (Keep Memo, Notes and album mapping). The relay never receives
  // the plaintext or the passphrase; it only signs a direct device <-> B2/R2 URL.
  if (url.pathname === "/api/personal-state/upload-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Personal cloud restore is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 65536);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const vaultId = isValidVaultId(body.vaultId) ? body.vaultId : "";
    const size = Number(body.size);
    if (!userId || !vaultId || !Number.isFinite(size) || size <= 0
        || size > MAX_PERSONAL_STATE_BYTES) {
      sendJson(res, 400, { ok: false, error: "Invalid personal state upload request" });
      return;
    }
    const key = personalVaultKey(userId, vaultId);
    sendJson(res, 200, {
      ok: true,
      key,
      uploadUrl: s3PresignUrl("PUT", key, 900),
      expiresIn: 900
    });
    return;
  }

  if (url.pathname === "/api/personal-state/download-url") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Personal cloud restore is not configured on the server" });
      return;
    }
    const userId = (url.searchParams.get("userId") || "").trim().toLowerCase();
    const vaultId = (url.searchParams.get("vaultId") || "").trim().toLowerCase();
    if (!isValidUserId(userId) || !isValidVaultId(vaultId)) {
      sendJson(res, 400, { ok: false, error: "Invalid personal state request" });
      return;
    }
    const key = personalVaultKey(userId, vaultId);
    sendJson(res, 200, {
      ok: true,
      key,
      downloadUrl: s3PresignUrl("GET", key, 900),
      expiresIn: 900
    });
    return;
  }

  // Encrypted full chat backup. It uses the same vault capability as personal state, but lives
  // in a separate object so a large chat history never displaces the small state blob.
  if (url.pathname === "/api/chat-backup/upload-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Personal cloud restore is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 65536);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const vaultId = isValidVaultId(body.vaultId) ? body.vaultId : "";
    const size = Number(body.size);
    if (!userId || !vaultId || !Number.isFinite(size) || size <= 0
        || size > MAX_CHAT_BACKUP_BYTES) {
      sendJson(res, 400, { ok: false, error: "Invalid chat backup upload request" });
      return;
    }
    const key = personalVaultKey(userId, vaultId, "chats.bin");
    sendJson(res, 200, {
      ok: true,
      key,
      uploadUrl: s3PresignUrl("PUT", key, 900),
      expiresIn: 900
    });
    return;
  }

  if (url.pathname === "/api/chat-backup/download-url") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Personal cloud restore is not configured on the server" });
      return;
    }
    const userId = (url.searchParams.get("userId") || "").trim().toLowerCase();
    const vaultId = (url.searchParams.get("vaultId") || "").trim().toLowerCase();
    if (!isValidUserId(userId) || !isValidVaultId(vaultId)) {
      sendJson(res, 400, { ok: false, error: "Invalid chat backup request" });
      return;
    }
    const key = personalVaultKey(userId, vaultId, "chats.bin");
    sendJson(res, 200, {
      ok: true,
      key,
      downloadUrl: s3PresignUrl("GET", key, 900),
      expiresIn: 900
    });
    return;
  }

  // Signed upload URLs for one album photo/video. Media bytes go phone -> storage directly;
  // the relay only signs tiny requests. Large files get up to 5 part URLs for parallel upload.
  if (url.pathname === "/api/album/upload-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Album cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const albumId = isValidAlbumId(body.albumId) ? body.albumId : "";
    const mime = typeof body.mime === "string" ? body.mime.toLowerCase() : "";
    const size = Number(body.size);
    const name = typeof body.name === "string" ? body.name : "media";
    if (!scope || !albumId || !(mime.startsWith("image/") || mime.startsWith("video/"))
        || !Number.isFinite(size) || size <= 0 || size > MAX_ALBUM_UPLOAD_BYTES) {
      sendJson(res, 400, { ok: false, error: "Invalid album upload request" });
      return;
    }
    const timestamp = Date.now();
    const key = `albums/${scope}/${albumId}/${timestamp}-${crypto.randomUUID()}-${safeAlbumName(name)}`;
    const provider = typeof body.provider === "string" ? body.provider.trim().toLowerCase() : "";
    await respondUploadUrls(res, { userId, peerId, scope, key, mime, size, kind: "album", provider });
    return;
  }

  // B2/R2 assembles the uploaded parts into the final album object.
  if (url.pathname === "/api/album/upload-complete") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Album cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const provider = typeof body.provider === "string" ? body.provider.trim().toLowerCase() : "";
    await respondCompleteUpload(res, {
      userId,
      peerId,
      scope,
      key: body.key,
      uploadId: body.uploadId,
      rawParts: Array.isArray(body.parts) ? body.parts : [],
      kind: "album",
      provider
    });
    return;
  }

  // Cleanup abandoned multipart uploads so failed transfers do not leave orphaned parts.
  if (url.pathname === "/api/album/upload-abort") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Album cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const provider = typeof body.provider === "string" ? body.provider.trim().toLowerCase() : "";
    await respondAbortUpload(res, {
      userId,
      peerId,
      scope,
      key: body.key,
      uploadId: body.uploadId,
      kind: "album",
      provider
    });
    return;
  }

  // Short-lived signed GET URL for viewing/downloading an album item.
  if (url.pathname === "/api/album/download-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Album cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const key = typeof body.key === "string" ? body.key.trim() : "";
    const provider = await resolveStorageProvider(key, body.provider);
    respondDownloadUrl(res, { scope, key, kind: "album", provider });
    return;
  }

  // Large chat attachments use the same private pair scope as albums, but live under files/.
  // The relay only issues signed URLs; bytes go phone -> B2 -> phone, never through Render.
  if (url.pathname === "/api/chat-file/upload-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const mime = typeof body.mime === "string" && body.mime.length <= 128
      ? body.mime.toLowerCase() : "application/octet-stream";
    const size = Number(body.size);
    const name = typeof body.name === "string" ? body.name : "file";
    if (!scope || !Number.isFinite(size) || size <= 0 || size > MAX_ALBUM_UPLOAD_BYTES) {
      sendJson(res, 400, { ok: false, error: "Invalid chat file upload request" });
      return;
    }
    const key = `files/${scope}/${Date.now()}-${crypto.randomUUID()}-${safeAlbumName(name)}`;
    const provider = typeof body.provider === "string" ? body.provider.trim().toLowerCase() : "";
    await respondUploadUrls(res, { userId, peerId, scope, key, mime, size, kind: "chat", provider });
    return;
  }

  // Tiny metadata signal for a file already in B2. It goes over HTTP so a sender whose socket
  // dropped during the upload cannot strand the object; the relay then uses its normal
  // live-socket / Firestore inbox / FCM path for delivery.
  if (url.pathname === "/api/chat-file/notify") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const transferId = typeof body.transferId === "string" ? body.transferId.trim() : "";
    const cloudKey = typeof body.cloudKey === "string" ? body.cloudKey.trim() : "";
    const scope = chatAlbumScope(userId, peerId);
    const fileSize = Number(body.fileSize);
    if (!userId || !peerId || !transferId || !scope
        || !isValidScopedObjectKey(scope, cloudKey, "chat")
        || !Number.isFinite(fileSize) || fileSize <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid chat file metadata" });
      return;
    }
    const cloudProvider = await resolveStorageProvider(cloudKey, body.cloudProvider || body.provider);
    const payload = {
      type: "cloud_file",
      from: userId,
      to: peerId,
      messageId: transferId,
      transferId,
      cloudKey,
      cloudProvider,
      fileName: typeof body.fileName === "string" ? body.fileName.slice(0, 255) : "file",
      fileMime: typeof body.fileMime === "string" ? body.fileMime.slice(0, 128) : "*/*",
      fileSize,
      timestamp: Number(body.timestamp) || Date.now(),
      text: typeof body.text === "string" ? body.text.slice(0, 2000) : ""
    };
    // E2EE chat payloads are already opaque to the relay. Cloud-file metadata is built here,
    // so copy the encrypted envelope through without trying to read or rewrite its contents.
    if (body.e2ee === 1 || body.e2ee === "1") {
      payload.e2ee = 1;
      if (typeof body.cipher === "string") payload.cipher = body.cipher.slice(0, 8000);
    }
    try {
      // Wait for the durable inbox write before telling the sender "sent". A fire-and-forget
      // write could be cut off when the free relay sleeps right after answering this request,
      // which left the text in Firestore but lost the photo's one metadata signal.
      const delivered = deliverOrQueue(peerId, JSON.stringify(payload), { skipInbox: true });
      if (!delivered) {
        await persistInboxAndNotify(peerId, payload);
      }
      log("cloud_file_notify", { from: userId, to: peerId, delivered, transferId });
      sendJson(res, 200, { ok: true, delivered });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  if (url.pathname === "/api/chat-file/upload-complete") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const provider = typeof body.provider === "string" ? body.provider.trim().toLowerCase() : "";
    await respondCompleteUpload(res, {
      userId,
      peerId,
      scope: chatAlbumScope(userId, peerId),
      key: body.key,
      uploadId: body.uploadId,
      rawParts: Array.isArray(body.parts) ? body.parts : [],
      kind: "chat",
      provider
    });
    return;
  }

  if (url.pathname === "/api/chat-file/upload-abort") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const provider = typeof body.provider === "string" ? body.provider.trim().toLowerCase() : "";
    await respondAbortUpload(res, {
      userId,
      peerId,
      scope: chatAlbumScope(userId, peerId),
      key: body.key,
      uploadId: body.uploadId,
      kind: "chat",
      provider
    });
    return;
  }

  // Lists already-uploaded parts of an in-flight multipart upload so a retry can skip them
  // instead of re-uploading everything (multipart resume).
  if (url.pathname === "/api/chat-file/list-parts") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const key = typeof body.key === "string" ? body.key.trim() : "";
    const uploadId = typeof body.uploadId === "string" ? body.uploadId.trim() : "";
    const scope = chatAlbumScope(userId, peerId);
    if (!scope || !isValidScopedObjectKey(scope, key, "chat") || !isValidUploadId(uploadId)) {
      sendJson(res, 400, { ok: false, error: "Invalid list-parts request" });
      return;
    }
    try {
      const parts = [];
      let marker = "";
      let truncated = true;
      while (truncated) {
        const params = { uploadId };
        if (marker) params["part-number-marker"] = marker;
        const listed = await s3Request("GET", key, null, "application/octet-stream", params);
        if (listed.status < 200 || listed.status >= 300) {
          sendJson(res, 502, { ok: false, error: "ListParts failed (" + listed.status + ")" });
          return;
        }
        const partBlocks = String(listed.body || "").match(/<Part>[\s\S]*?<\/Part>/g) || [];
        for (const block of partBlocks) {
          const numMatch = block.match(/<PartNumber>(\d+)<\/PartNumber>/);
          const etagMatch = block.match(/<ETag>([\s\S]*?)<\/ETag>/);
          if (numMatch && etagMatch) {
            parts.push({
              partNumber: Number(numMatch[1]),
              etag: xmlText(etagMatch[1]).trim()
            });
          }
        }
        const truncMatch = String(listed.body || "").match(/<IsTruncated>(true|false)<\/IsTruncated>/i);
        truncated = truncMatch ? truncMatch[1].toLowerCase() === "true" : false;
        const nextMatch = String(listed.body || "").match(/<NextPartNumberMarker>(\d+)<\/NextPartNumberMarker>/);
        marker = nextMatch ? nextMatch[1] : "";
        if (truncated && !marker) break;
      }
      sendJson(res, 200, { ok: true, key, uploadId, parts });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  if (url.pathname === "/api/chat-file/download-url") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const key = typeof body.key === "string" ? body.key.trim() : "";
    const provider = await resolveStorageProvider(key, body.provider);
    respondDownloadUrl(res, {
      scope: chatAlbumScope(userId, peerId),
      key,
      kind: "chat",
      provider
    });
    return;
  }

  // Cloud album manifest: album names + item metadata. Media bytes stay in storage objects.
  if (url.pathname === "/api/album/manifest") {
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Album cloud storage is not configured on the server" });
      return;
    }
    if (req.method === "GET") {
      const userId = (url.searchParams.get("userId") || "").trim().toLowerCase();
      const peerId = (url.searchParams.get("peerId") || "").trim().toLowerCase();
      const scope = chatAlbumScope(userId, peerId);
      if (!scope) {
        sendJson(res, 400, { ok: false, error: "Invalid chat participants" });
        return;
      }
      const key = `albums/${scope}/manifest.json`;
      try {
        const result = await s3Request("GET", key, null, "application/json");
        if (result.status === 404) {
          sendJson(res, 200, { ok: true, userId, peerId, scope, manifest: null });
        } else if (result.status >= 200 && result.status < 300) {
          sendJson(res, 200, { ok: true, userId, peerId, scope,
            manifest: JSON.parse(result.body || "{}") });
        } else {
          sendJson(res, 502, { ok: false, error: `Storage read failed (${result.status})` });
        }
      } catch (error) {
        sendJson(res, 502, { ok: false, error: error.message });
      }
      return;
    }
    if (req.method === "POST") {
      let body;
      try {
        body = await readJsonBody(req, MAX_ALBUM_MANIFEST_BYTES);
      } catch (error) {
        sendJson(res, 400, { ok: false, error: error.message });
        return;
      }
      const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
      const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
      const scope = chatAlbumScope(userId, peerId);
      if (!scope) {
        sendJson(res, 400, { ok: false, error: "Invalid chat participants" });
        return;
      }
      if (!body.manifest || typeof body.manifest !== "object") {
        sendJson(res, 400, { ok: false, error: "Missing manifest" });
        return;
      }
      const serialized = JSON.stringify(body.manifest);
      if (Buffer.byteLength(serialized) > MAX_ALBUM_MANIFEST_BYTES) {
        sendJson(res, 413, { ok: false, error: "Album manifest is too large" });
        return;
      }
      const key = `albums/${scope}/manifest.json`;
      try {
        const result = await s3Request("PUT", key, serialized, "application/json");
        if (result.status >= 200 && result.status < 300) {
          sendJson(res, 200, { ok: true, userId, peerId, scope, updatedAt: Date.now() });
        } else {
          sendJson(res, 502, { ok: false, error: `Storage write failed (${result.status})` });
        }
      } catch (error) {
        sendJson(res, 502, { ok: false, error: error.message });
      }
      return;
    }
    sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
    return;
  }

  // Remove an album item from storage when it is removed from every local album.
  if (url.pathname === "/api/album/delete") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Album cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const key = body.key;
    const provider = await resolveStorageProvider(key, body.provider);
    if (!scope || !isValidAlbumKey(scope, key)) {
      sendJson(res, 400, { ok: false, error: "Invalid album key for this chat" });
      return;
    }
    try {
      const deletedVersions = await deleteStoredObject(key, provider);
      sendJson(res, 200, { ok: true, key, provider, deletedVersions });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Remove a chat attachment only after the receiver verified a shared sancilchat copy.
  if (url.pathname === "/api/file/delete") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    if (!CLOUD_CONFIGURED) {
      sendJson(res, 503, { ok: false, error: "Cloud storage is not configured on the server" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const peerId = isValidUserId(body.peerId) ? body.peerId.trim().toLowerCase() : "";
    const scope = chatAlbumScope(userId, peerId);
    const key = typeof body.key === "string" ? body.key.trim() : "";
    const provider = normalizeStorageProvider(body.provider);
    if (!scope || !isValidScopedObjectKey(scope, key, "chat")) {
      sendJson(res, 400, { ok: false, error: "Invalid chat file key for this chat" });
      return;
    }
    try {
      if (!(await isAccountRequestAuthorized(req, userId))) {
        sendJson(res, 401, { ok: false, error: "Account password is required" });
        return;
      }
      const resolvedProvider = await resolveStorageProvider(key, provider);
      const deletedVersions = await deleteStoredObject(key, resolvedProvider);
      log(objectEvent("chat", "delete"), { userId, peerId, scope, key, provider: resolvedProvider, deletedVersions });
      sendJson(res, 200, { ok: true, key, provider: resolvedProvider, deletedVersions });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Account status: does this user id already have a password?
  if (url.pathname === "/api/account/status") {
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    const userId = isValidUserId(url.searchParams.get("userId") || "")
      ? url.searchParams.get("userId").trim().toLowerCase()
      : "";
    if (!userId) {
      sendJson(res, 400, { ok: false, error: "Invalid userId" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 503, { ok: false, error: "Firestore is not configured" });
      return;
    }
    try {
      const account = await readAccount(userId);
      sendJson(res, 200, {
        ok: true,
        userId,
        exists: !!account,
        hasPassword: !!(account && account.passwordHash)
      });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // First-time password setup. Allowed only when the account has no password yet.
  if (url.pathname === "/api/account/set-password") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 65536);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const password = typeof body.password === "string" ? body.password : "";
    const resetToken = typeof body.resetToken === "string" ? body.resetToken : "";
    if (!userId || password.length < 8 || password.length > 256) {
      sendJson(res, 400, { ok: false, error: "Invalid userId or password" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 503, { ok: false, error: "Firestore is not configured" });
      return;
    }
    try {
      const ref = accountRef(userId);
      const existing = await ref.get();
      const data = existing.exists ? existing.data() || {} : {};
      if (data.passwordHash) {
        sendJson(res, 409, { ok: false, error: "Password already set; use change-password" });
        return;
      }
      await ref.set({
        passwordHash: hashAccountPassword(password),
        resetTokenHash: resetToken ? hashResetToken(resetToken) : null,
        passwordSetAt: Date.now(),
        createdAt: data.createdAt || Date.now()
      }, { merge: true });
      sendJson(res, 200, { ok: true, message: "Account password set" });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Change password using the current password.
  if (url.pathname === "/api/account/change-password") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(readJsonBody(req, 65536));
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const currentPassword = typeof body.currentPassword === "string" ? body.currentPassword : "";
    const newPassword = typeof body.newPassword === "string" ? body.newPassword : "";
    if (!userId || currentPassword.length < 8 || newPassword.length < 8) {
      sendJson(res, 400, { ok: false, error: "Invalid password" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 503, { ok: false, error: "Firestore is not configured" });
      return;
    }
    try {
      const ref = accountRef(userId);
      const snap = await ref.get();
      const data = snap.exists ? snap.data() || {} : {};
      if (!data.passwordHash || !verifyAccountPassword(currentPassword, data.passwordHash)) {
        sendJson(res, 401, { ok: false, error: "Current password is incorrect" });
        return;
      }
      await ref.set({
        passwordHash: hashAccountPassword(newPassword),
        passwordSetAt: Date.now()
      }, { merge: true });
      sendJson(res, 200, { ok: true, message: "Password changed" });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  // Reset password using a recovery-code-derived reset token.
  if (url.pathname === "/api/account/reset-password") {
    if (req.method !== "POST") {
      sendJson(res, 405, { ok: false, error: "Method Not Allowed" });
      return;
    }
    let body;
    try {
      body = await readJsonBody(req, 65536);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }
    const userId = isValidUserId(body.userId) ? body.userId.trim().toLowerCase() : "";
    const resetToken = typeof body.resetToken === "string" ? body.resetToken : "";
    const newPassword = typeof body.newPassword === "string" ? body.newPassword : "";
    if (!userId || !resetToken || newPassword.length < 8) {
      sendJson(res, 400, { ok: false, error: "Invalid reset request" });
      return;
    }
    if (!firestoreDb) {
      sendJson(res, 503, { ok: false, error: "Firestore is not configured" });
      return;
    }
    try {
      const ref = accountRef(userId);
      const snap = await ref.get();
      const data = snap.exists ? snap.data() || {} : {};
      if (!data.resetTokenHash || data.resetTokenHash !== hashResetToken(resetToken)) {
        sendJson(res, 401, { ok: false, error: "Recovery proof is invalid or expired" });
        return;
      }
      await ref.set({
        passwordHash: hashAccountPassword(newPassword),
        passwordSetAt: Date.now()
      }, { merge: true });
      sendJson(res, 200, { ok: true, message: "Password reset successfully" });
    } catch (error) {
      sendJson(res, 502, { ok: false, error: error.message });
    }
    return;
  }

  res.writeHead(404);
  res.end("Not Found");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", async (req, socket, head) => {
  const parsedUrl = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  if (parsedUrl.pathname !== "/chat") {
    socket.destroy();
    return;
  }

  const userId = (parsedUrl.searchParams.get("userId") || "").trim().toLowerCase();
  if (!isValidUserId(userId)) {
    socket.destroy();
    return;
  }

  // Accounts with a password require proof on every connection. Legacy accounts without a
  // password keep working until the user sets one.
  try {
    const account = await readAccount(userId);
    if (account && account.passwordHash) {
      const authHeader = typeof req.headers.authorization === "string"
        ? req.headers.authorization
        : "";
      const token = authHeader.startsWith("Bearer ")
        ? authHeader.slice("Bearer ".length).trim()
        : "";
      if (!verifyAccountPassword(token, account.passwordHash)) {
        socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
        socket.destroy();
        return;
      }
    }
  } catch (error) {
    // If Firestore is temporarily unavailable, do not lock everyone out.
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    ws.userId = userId;
    ws.isAlive = true;
    ws.connectedAt = Date.now();
    ws.lastSeenAt = ws.connectedAt;
    ws.ip = clientIp(req);
    ws.userAgent = typeof req.headers["user-agent"] === "string"
      ? req.headers["user-agent"]
      : null;
    wss.emit("connection", ws, req);
  });
});

function registerClient(userId, ws) {
  let set = clients.get(userId);

  // One user id should have exactly one live socket. If an older socket is still
  // registered (stale app process or an old APK), close it so messages always go
  // to the newest connection.
  if (set && set.size > 0) {
    for (const old of set) {
      if (old !== ws && old.readyState === old.OPEN) {
        log("superseded_socket", { userId });
        old.close(4000, "Superseded by newer connection");
      }
    }
    set.clear();
  } else {
    set = new Set();
    clients.set(userId, set);
  }

  set.add(ws);
}

function unregisterClient(userId, ws) {
  const set = clients.get(userId);
  if (!set) {
    return;
  }
  set.delete(ws);
  if (set.size === 0) {
    clients.delete(userId);
    broadcastPresenceOffline(userId);
  }
}

function broadcastPresenceOffline(offlineUserId) {
  if (!isValidUserId(offlineUserId)) return;
  const offlinePayload = JSON.stringify({
    type: "presence",
    from: offlineUserId.trim().toLowerCase(),
    state: "offline",
    at: Date.now()
  });
  clients.forEach((sockets, toId) => {
    if (toId !== offlineUserId.trim().toLowerCase()) {
      for (const sock of sockets) {
        if (sock.readyState === sock.OPEN) {
          sock.send(offlinePayload);
        }
      }
    }
  });
}

/** Live socket state used by senders to choose relay chunks vs. a durable B2 upload. */
function isSocketConnected(userId) {
  if (!isValidUserId(userId)) return false;
  const set = clients.get(userId.trim().toLowerCase());
  if (!set || set.size === 0) return false;
  for (const sock of set) {
    if (sock.readyState === sock.OPEN) return true;
  }
  return false;
}

function queueKey(payload) {
  if (!payload || !payload.messageId) return null;
  return `${payload.from}|${payload.to}|${payload.messageId}`;
}

function deliverOrQueue(toId, rawPayload, options) {
  const targets = clients.get(toId);
  let delivered = false;
  let parsed = null;
  try {
    parsed = JSON.parse(rawPayload);
  } catch (_) {
    // Keep unparseable payloads as-is; they have no dedupe key.
  }

  if (targets && targets.size > 0) {
    for (const sock of targets) {
      if (sock.readyState === sock.OPEN) {
        sock.send(rawPayload);
        delivered = true;
      }
    }
  }

  // Temporary RAM buffer only while the recipient is offline. A sender retries chats until
  // it gets an end-to-end delivery receipt, so replace an existing queued copy by messageId
  // instead of letting retries fill the buffer and push out other conversations.
  if (!delivered) {
    if (!pendingQueue.has(toId)) {
      pendingQueue.set(toId, []);
    }
    const queue = pendingQueue.get(toId);
    const key = queueKey(parsed);
    if (key) {
      for (let i = queue.length - 1; i >= 0; i--) {
        try {
          if (queueKey(JSON.parse(queue[i])) === key) {
            queue.splice(i, 1);
            break;
          }
        } catch (_) {
          // Ignore corrupt entries while scanning.
        }
      }
    }
    queue.push(rawPayload);
    if (queue.length > MAX_PENDING_MESSAGES) {
      queue.splice(0, queue.length - MAX_PENDING_MESSAGES);
    }

    // Durable inbox: chat text, cloud-file metadata and relationship events survive a relay
    // sleep/restart. Presence, calls and raw block signals stay real-time-only so a reopened
    // app never replays stale state.
    const durableType = parsed && (
      parsed.type === "chat" || parsed.type === "cloud_file"
      || parsed.type === "identity_update"
      || String(parsed.type || "").startsWith("friend_")
      || parsed.type === "blocked_by_peer" || parsed.type === "unblocked_by_peer"
      || parsed.type === "admin_unblock"
      || parsed.type === "unsend" || parsed.type === "reaction"
      || parsed.type === "pin" || parsed.type === "receipt_request");
    if (!(options && options.skipInbox) && durableType) {
      persistInboxAndNotify(toId, parsed).catch((error) => {
        log("inbox_write_failed", {
          toId,
          error: error && error.message ? error.message : String(error)
        });
      });
    }
  }

  return delivered;
}

function flushPending(userId, ws) {
  const queue = pendingQueue.get(userId);
  if (!queue || queue.length === 0) return;

  // Stale signals from an earlier session can arrive after a reinstall/reconnect and
  // cancel a brand-new friend request. Log what was flushed so this is diagnosable.
  log("flushed_pending", {
    userId,
    count: queue.length,
    types: queue.slice(0, 20).map((raw) => {
      try {
        return JSON.parse(raw).type || "chat";
      } catch (_) {
        return "invalid";
      }
    })
  });

  while (queue.length > 0 && ws.readyState === ws.OPEN) {
    const item = queue.shift();
    ws.send(item);
  }

  if (queue.length === 0) {
    pendingQueue.delete(userId);
  }
}

wss.on("connection", (ws) => {
  const userId = ws.userId;
  registerClient(userId, ws);
  flushPending(userId, ws);
  flushFirestoreInbox(userId, ws);

  log("connected", {
    userId,
    ip: ws.ip,
    socketCount: clients.get(userId).size
  });

  ws.on("pong", () => {
    ws.isAlive = true;
    ws.lastSeenAt = Date.now();
  });

  ws.on("message", (data) => {
    ws.lastSeenAt = Date.now();

    let payload;
    try {
      payload = JSON.parse(data.toString());
    } catch (_) {
      return;
    }

    const type = typeof payload.type === "string" ? payload.type : "chat";
    const toId = typeof payload.to === "string" ? payload.to.trim() : "";
    if (!toId) {
      log("dropped_no_to", { from: userId, type });
      return;
    }

    // Only update lastSeenAt when active user interaction or explicit foreground presence occurs
    if (type === "chat" || (type === "presence" && payload.state === "online")) {
      recordLastSeen(userId, payload.timestamp || Date.now());
    }

    // Ensure sender ID matches authenticated connection
    payload.from = userId;
    if (!payload.timestamp) {
      payload.timestamp = Date.now();
    }
    // Authoritative relay time for cross-device ordering. Clients sort by this when present.
    if (!payload.serverTs) {
      payload.serverTs = Date.now();
    }

    if (type === "blocked_by_peer" || type === "unblocked_by_peer") {
      recordBlockEvent(
        type === "blocked_by_peer" ? "blocked" : "unblocked",
        userId,
        toId,
        "signal"
      );
    }

    const delivered = deliverOrQueue(toId, JSON.stringify(payload));

    // Log relationship/call/admin-relevant signals, not normal chat text.
    if (type !== "chat") {
      const signalDetails = {
        from: userId,
        to: toId,
        type,
        delivered,
        queued: !delivered
      };
      recordSignalEvent(signalDetails);
      log("relayed_signal", signalDetails);
    }
  });

  ws.on("close", (code, reason) => {
    unregisterClient(userId, ws);
    log("disconnected", {
      userId,
      code,
      reason: String(reason || ""),
      socketCount: clients.has(userId) ? clients.get(userId).size : 0
    });
  });

  ws.on("error", (error) => {
    unregisterClient(userId, ws);
    log("socket_error", {
      userId,
      error: error && error.message ? error.message : String(error)
    });
  });
});

// Keep NAT/proxy WebSocket connections alive every 25 seconds
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      unregisterClient(ws.userId, ws);
      log("heartbeat_timeout", { userId: ws.userId });
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

wss.on("close", () => {
  clearInterval(heartbeat);
});

server.listen(PORT, () => {
  console.log(
    `Chat relay listening on port ${PORT}` +
    (ADMIN_TOKEN ? " (admin endpoint enabled)" : " (admin endpoint disabled: set ADMIN_TOKEN)") +
    (CLOUD_CONFIGURED
      ? ` (album cloud enabled: ${storageProviderName()})`
      : " (album cloud disabled: set B2_KEY_ID, B2_APPLICATION_KEY, B2_BUCKET, B2_ENDPOINT)")
  );
});
