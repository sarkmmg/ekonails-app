require('dotenv').config();
const dns = require('dns');
dns.setDefaultResultOrder('ipv4first');
const crypto = require('crypto');
const express = require('express');
const cors = require('cors');
const QRCode = require('qrcode');
const pino = require('pino');
const fs = require('fs');
const path = require('path');
const admin = require('firebase-admin');
const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion
} = require('@whiskeysockets/baileys');
const { getFirestore } = require('firebase-admin/firestore');
const { useFirestoreAuthState } = require('./firestoreAuthState');

const app = express();
app.set('trust proxy', 1);
app.disable('x-powered-by');

const DEFAULT_ALLOWED_ORIGINS = [
  'https://ekonails.onrender.com',
  'https://localhost',
  'http://localhost',
  'capacitor://localhost',
  'http://localhost:3000',
  'http://localhost:5173',
  'http://127.0.0.1:3000',
  'http://127.0.0.1:5173',
];
const EXTRA_ALLOWED_ORIGINS = String(process.env.ALLOWED_ORIGINS || '')
  .split(',')
  .map((s) => s.trim().replace(/\/+$/, ''))
  .filter(Boolean);
const ALLOWED_ORIGINS_SET = new Set([...DEFAULT_ALLOWED_ORIGINS, ...EXTRA_ALLOWED_ORIGINS]);

function isAllowedOrigin(origin) {
  if (!origin) return false;
  const clean = String(origin).trim().replace(/\/+$/, '');
  return ALLOWED_ORIGINS_SET.has(clean);
}

app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  next();
});

app.use(cors({
  origin(origin, callback) {
    // Allow same-origin / server-to-server health probes with no Origin header;
    // block cross-origin browser requests from unlisted domains.
    if (!origin || isAllowedOrigin(origin)) {
      return callback(null, true);
    }
    return callback(null, false);
  },
  allowedHeaders: ['Content-Type', 'x-api-key', 'x-poll-secret', 'Authorization']
}));
app.use(express.json({ limit: '2mb' }));

const PORT = process.env.PORT || 3000;
const API_KEY = (process.env.API_KEY || '').trim();
const SUPER_ADMIN_EMAIL = (process.env.SUPER_ADMIN_EMAIL || 'sarkmmg@gmail.com').trim().toLowerCase();
const FIRESTORE_DATABASE_ID = (process.env.FIRESTORE_DATABASE_ID || '').trim();
const AUTH_FOLDER = path.join(__dirname, 'auth_info');
const CACHE_TTL_MS = 14 * 24 * 60 * 60 * 1000;
const MIN_REQUEST_GAP_MS = 1500;
const MAX_QR_SESSIONS = 500;
const MAX_AVATAR_MEMORY_CACHE = 500;

// Express 4 async route/middleware safety wrapper (forwards rejections to global error handler)
function asyncHandler(fn) {
  return function wrappedAsyncHandler(req, res, next) {
    Promise.resolve(fn(req, res, next)).catch(next);
  };
}

// ===== Azure Speech TTS Config =====
const AZURE_SPEECH_KEY = (process.env.AZURE_SPEECH_KEY || '').trim();
const AZURE_SPEECH_REGION = (process.env.AZURE_SPEECH_REGION || 'germanywestcentral').trim();
const AZURE_TTS_VOICE = (process.env.AZURE_TTS_VOICE || 'ka-GE-EkaNeural').trim();
const TTS_MAX_CHARS = 600;
const ttsCache = new Map();

let db = null;
if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  try {
    const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
    if (!admin.apps.length) {
      admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });
    }
    db = FIRESTORE_DATABASE_ID
      ? getFirestore(admin.app(), FIRESTORE_DATABASE_ID)
      : admin.firestore();
    console.log('✅ Firebase Firestore დაკავშირებულია');
  } catch (e) {
    console.error('⚠️ FIREBASE_SERVICE_ACCOUNT_JSON შეცდომა:', e.message);
  }
}

let sock = null;
let latestQR = null;
let isConnected = false;
let isConnectingWhatsApp = false;
let whatsappReconnectTimer = null;
let clearAuthFn = null;
let lastLookupTs = 0;
const memoryCache = new Map();

function setMemoryAvatarCache(phone, entry) {
  if (memoryCache.has(phone)) {
    memoryCache.delete(phone);
  }
  while (memoryCache.size >= MAX_AVATAR_MEMORY_CACHE) {
    const oldestKey = memoryCache.keys().next().value;
    if (oldestKey === undefined) break;
    memoryCache.delete(oldestKey);
  }
  memoryCache.set(phone, entry);
}

setInterval(() => {
  const now = Date.now();
  for (const [k, v] of memoryCache.entries()) {
    if (!v || now - v.updatedAt >= CACHE_TTL_MS) {
      memoryCache.delete(k);
    }
  }
}, 10 * 60_000).unref();

// ===== In-Memory Per-IP Rate Limiter =====
const rateLimitStores = [];
function createRateLimiter({ windowMs, max, keyPrefix = 'rl' }) {
  const store = new Map();
  rateLimitStores.push(store);
  return function rateLimitMiddleware(req, res, next) {
    const ip = String(req.ip || req.socket?.remoteAddress || 'unknown').slice(0, 64);
    const key = `${keyPrefix}:${ip}`;
    const now = Date.now();
    const entry = store.get(key);
    if (!entry || entry.resetAt <= now) {
      if (store.size > 5000) store.clear();
      store.set(key, { count: 1, resetAt: now + windowMs });
      return next();
    }
    entry.count += 1;
    if (entry.count > max) {
      const retryAfterSec = Math.max(1, Math.ceil((entry.resetAt - now) / 1000));
      res.setHeader('Retry-After', String(retryAfterSec));
      return res.status(429).json({
        success: false,
        ok: false,
        error: 'ძალიან ბევრი მოთხოვნაა — სცადეთ მოგვიანებით'
      });
    }
    return next();
  };
}

setInterval(() => {
  const now = Date.now();
  for (const store of rateLimitStores) {
    for (const [k, v] of store.entries()) {
      if (v.resetAt <= now) store.delete(k);
    }
  }
}, 60_000).unref();

const telegramNotifyLimiter = createRateLimiter({ windowMs: 15 * 60_000, max: 12, keyPrefix: 'tg_notify' });
const qrCreateLimiter = createRateLimiter({ windowMs: 15 * 60_000, max: 15, keyPrefix: 'qr_create' });
const emailBookingLimiter = createRateLimiter({ windowMs: 15 * 60_000, max: 12, keyPrefix: 'email_book' });
const adminAiLimiter = createRateLimiter({ windowMs: 15 * 60_000, max: 60, keyPrefix: 'admin_ai' });
const generalApiLimiter = createRateLimiter({ windowMs: 15 * 60_000, max: 120, keyPrefix: 'api' });

// ===== QR Login (60s one-time sessions in memory) =====
const qrSessions = new Map();
setInterval(() => {
  const now = Date.now();
  for (const [id, s] of qrSessions.entries()) {
    if (s.expiresAt <= now) qrSessions.delete(id);
  }
}, 15000).unref();

// ===== Booking Notification Deduplication (prevents replay spam per bookingId) =====
const recentBookingNotifyMap = new Map();
setInterval(() => {
  const now = Date.now();
  for (const [k, exp] of recentBookingNotifyMap.entries()) {
    if (exp <= now) recentBookingNotifyMap.delete(k);
  }
}, 60_000).unref();

function normalizePhone(raw) {
  let digits = String(raw || '').replace(/\D/g, '');
  if (digits.length === 9 && digits.startsWith('5')) digits = '995' + digits;
  else if (digits.length === 10 && digits.startsWith('05')) digits = '995' + digits.slice(1);
  return digits;
}

function escapeXml(str) {
  return String(str || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;');
}

function escapeTelegramHtml(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

// Preserves safe Telegram HTML formatting tags (<b>, <i>, <u>, <s>, <code>, <pre>, <blockquote>)
// while escaping stray '<', '>', '&' (e.g., '<3' or 'A & B') so Telegram parse_mode:'HTML' never 400s.
function escapeTelegramTemplate(rawTemplate) {
  const placeholders = [];
  const withPlaceholders = String(rawTemplate || '').replace(
    /<(\/?)(b|strong|i|em|u|ins|s|strike|del|code|pre|blockquote)>/gi,
    (match) => {
      const idx = placeholders.push(match) - 1;
      return `\u0000TG_TAG_${idx}\u0000`;
    }
  );
  const escaped = escapeTelegramHtml(withPlaceholders);
  return escaped.replace(/\u0000TG_TAG_(\d+)\u0000/g, (_, idx) => placeholders[Number(idx)] || '');
}

function cleanTextForTts(input) {
  return String(input || '')
    .replace(/```[\s\S]*?```/g, ' ')
    .replace(/`([^`]+)`/g, '$1')
    .replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/[*_~#>|]/g, ' ')
    .replace(/[\u{1F300}-\u{1FAFF}\u{2600}-\u{27BF}]/gu, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, TTS_MAX_CHARS);
}

// ===== Timing-Safe API Key + Firebase Admin ID Token Verification =====
function timingSafeMatch(provided, expected) {
  if (!expected || !provided) return false;
  const a = Buffer.from(String(provided), 'utf8');
  const b = Buffer.from(String(expected), 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

function extractBearerToken(req) {
  const authHeader = String(req.headers.authorization || '').trim();
  if (!authHeader.toLowerCase().startsWith('bearer ')) return '';
  return authHeader.slice(7).trim();
}

let cachedAdminEmails = { emails: [], expiresAt: 0 };
async function getAuthorizedAdminEmails() {
  const now = Date.now();
  if (cachedAdminEmails.expiresAt > now) {
    return cachedAdminEmails.emails;
  }
  if (!db) return [];
  try {
    const snap = await db.collection('config').doc('admins').get();
    const raw = snap.exists ? snap.data()?.emails : [];
    const list = Array.isArray(raw)
      ? raw.map((e) => String(e || '').trim().toLowerCase()).filter(Boolean)
      : [];
    cachedAdminEmails = { emails: list, expiresAt: now + 5 * 60_000 };
    return list;
  } catch {
    return cachedAdminEmails.emails;
  }
}

async function verifyFirebaseBearerUser(req) {
  if (!admin.apps.length) return null;
  const token = extractBearerToken(req);
  if (!token) return null;
  try {
    const decoded = await admin.auth().verifyIdToken(token);
    const email = String(decoded.email || '').trim().toLowerCase();
    const emailVerified = decoded.email_verified === true;
    let isAdmin = false;
    if (email && emailVerified) {
      if (email === SUPER_ADMIN_EMAIL) {
        isAdmin = true;
      } else {
        const dynamicAdmins = await getAuthorizedAdminEmails();
        isAdmin = dynamicAdmins.includes(email);
      }
    }
    return {
      uid: decoded.uid,
      email,
      emailVerified,
      isAdmin,
    };
  } catch {
    return null;
  }
}

function hasValidApiKey(req) {
  if (!API_KEY) return false; // FAIL-CLOSED: never allow when API_KEY is empty
  const provided = String(req.headers['x-api-key'] || req.query.key || '').trim();
  return timingSafeMatch(provided, API_KEY);
}

const checkApiKey = asyncHandler(async (req, res, next) => {
  if (hasValidApiKey(req)) {
    req.authContext = { method: 'api_key', isAdmin: true };
    return next();
  }

  const fbUser = await verifyFirebaseBearerUser(req);
  if (fbUser && fbUser.isAdmin) {
    req.authContext = { method: 'firebase_admin', ...fbUser };
    return next();
  }

  if (!API_KEY && !admin.apps.length) {
    return res.status(503).json({
      success: false,
      ok: false,
      error: 'სერვერზე ავტორიზაცია არ არის კონფიგურირებული (API_KEY / Firebase)'
    });
  }

  return res.status(401).json({
    success: false,
    ok: false,
    error: 'არასწორი ან არარსებული ავტორიზაცია'
  });
});

// Strict Firebase Admin ID Token guard for AI proxy routes
const requireFirebaseAdminAuth = asyncHandler(async (req, res, next) => {
  if (!admin.apps.length) {
    return res.status(503).json({
      ok: false,
      error: 'Firebase ავტორიზაცია სერვერზე არ არის კონფიგურირებული.'
    });
  }
  const fbUser = await verifyFirebaseBearerUser(req);
  if (!fbUser) {
    return res.status(401).json({
      ok: false,
      error: 'საჭიროა ავტორიზაცია (Firebase ID Token).'
    });
  }
  if (!fbUser.isAdmin) {
    return res.status(403).json({
      ok: false,
      error: 'მხოლოდ ავტორიზებულ ადმინისტრატორს აქვს წვდომა.'
    });
  }
  req.authContext = { method: 'firebase_admin', ...fbUser };
  return next();
});

async function waitRateLimit() {
  const now = Date.now();
  const wait = Math.max(0, MIN_REQUEST_GAP_MS - (now - lastLookupTs));
  if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  lastLookupTs = Date.now();
}

async function fetchWithRetry(url, options = {}, retries = 2, delayMs = 1500) {
  let lastErr;
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      return await fetch(url, options);
    } catch (err) {
      lastErr = err;
      if (attempt < retries) {
        await new Promise((r) => setTimeout(r, delayMs));
      }
    }
  }
  throw lastErr;
}

async function getCachedAvatar(phone) {
  const mem = memoryCache.get(phone);
  if (mem) {
    if (Date.now() - mem.updatedAt < CACHE_TTL_MS) {
      // Refresh LRU order
      setMemoryAvatarCache(phone, mem);
      return mem;
    }
    memoryCache.delete(phone);
  }
  if (db) {
    const snap = await db.collection('wa_avatar_cache').doc(phone).get();
    if (snap.exists) {
      const d = snap.data();
      if (d && Date.now() - d.updatedAt < CACHE_TTL_MS) {
        setMemoryAvatarCache(phone, d);
        return d;
      }
    }
  }
  return null;
}

async function saveCachedAvatar(phone, dataUrl) {
  const entry = { dataUrl: dataUrl || null, updatedAt: Date.now() };
  setMemoryAvatarCache(phone, entry);
  if (db) await db.collection('wa_avatar_cache').doc(phone).set(entry);
}

async function downloadAsDataUrl(url) {
  const resp = await fetchWithRetry(url, {}, 2, 1000);
  if (!resp.ok) throw new Error('Image download failed: ' + resp.status);
  const contentType = resp.headers.get('content-type') || 'image/jpeg';
  const buf = Buffer.from(await resp.arrayBuffer());
  return `data:${contentType};base64,${buf.toString('base64')}`;
}

function scheduleWhatsAppReconnect(delayMs) {
  if (whatsappReconnectTimer) {
    clearTimeout(whatsappReconnectTimer);
    whatsappReconnectTimer = null;
  }
  whatsappReconnectTimer = setTimeout(() => {
    whatsappReconnectTimer = null;
    void connectToWhatsApp();
  }, delayMs);
}

async function connectToWhatsApp() {
  if (isConnectingWhatsApp) {
    return;
  }
  isConnectingWhatsApp = true;
  try {
    if (whatsappReconnectTimer) {
      clearTimeout(whatsappReconnectTimer);
      whatsappReconnectTimer = null;
    }

    if (sock) {
      try {
        sock.ev.removeAllListeners('creds.update');
        sock.ev.removeAllListeners('connection.update');
        sock.end?.();
      } catch {
        // Ignore cleanup errors on stale socket
      }
      sock = null;
    }

    let state, saveCreds;
    if (db) {
      const fsAuth = await useFirestoreAuthState(db);
      state = fsAuth.state;
      saveCreds = fsAuth.saveCreds;
      clearAuthFn = fsAuth.clearState;
    } else {
      const localAuth = await useMultiFileAuthState(AUTH_FOLDER);
      state = localAuth.state;
      saveCreds = localAuth.saveCreds;
      clearAuthFn = async () => {
        if (fs.existsSync(AUTH_FOLDER)) fs.rmSync(AUTH_FOLDER, { recursive: true, force: true });
      };
    }

    const { version } = await fetchLatestBaileysVersion();
    const currentSock = makeWASocket({
      version,
      auth: state,
      logger: pino({ level: 'silent' }),
      printQRInTerminal: false,
      syncFullHistory: false,
      shouldSyncHistoryMessage: () => false,
      connectTimeoutMs: 60000,
      browser: ['EkoNails Avatar API', 'Chrome', '1.0.0']
    });
    sock = currentSock;

    currentSock.ev.on('creds.update', saveCreds);
    currentSock.ev.on('connection.update', async (update) => {
      if (sock !== currentSock) return;
      const { connection, lastDisconnect, qr } = update;
      if (qr) {
        latestQR = qr;
        isConnected = false;
      }
      if (connection === 'open') {
        isConnected = true;
        latestQR = null;
        console.log('✅ WhatsApp დაუკავშირდა!');
      }
      if (connection === 'close') {
        isConnected = false;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const isLoggedOut = statusCode === DisconnectReason.loggedOut;
        const isReplacedConflict = statusCode === 440 || statusCode === DisconnectReason.connectionReplaced;
        if (isLoggedOut) {
          try {
            if (clearAuthFn) await clearAuthFn();
          } catch (clearErr) {
            console.error('WhatsApp auth clear error:', clearErr?.message || clearErr);
          }
          scheduleWhatsAppReconnect(3000);
        } else if (isReplacedConflict) {
          // Back off longer on 440 conflict so two instances do not fight each other
          scheduleWhatsAppReconnect(15000);
        } else {
          scheduleWhatsAppReconnect(4000);
        }
      }
    });
  } catch (err) {
    console.error('WhatsApp შეცდომა:', err?.message || err);
    scheduleWhatsAppReconnect(5000);
  } finally {
    isConnectingWhatsApp = false;
  }
}

// ===== Telegram Helper =====
async function getTelegramConfig() {
  if (!db) return null;
  const snap = await db.collection('config').doc('telegram').get();
  return snap.exists ? snap.data() : null;
}

function extractChatIds(rawList) {
  if (!Array.isArray(rawList)) return [];
  return rawList
    .map((item) => {
      if (typeof item === 'object' && item !== null) {
        if (item.enabled === false) return '';
        return String(item.chatId || item.id || '').trim();
      }
      return String(item || '').trim();
    })
    .filter(Boolean);
}

async function sendTelegramMessage(botToken, chatIds, text) {
  const results = [];
  const ids = extractChatIds(chatIds);
  for (const cleanId of ids) {
    const resp = await fetchWithRetry(`https://api.telegram.org/bot${botToken}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: cleanId, text, parse_mode: 'HTML' })
    }, 2, 1500);
    const data = await resp.json().catch(() => ({ ok: false, description: `HTTP ${resp.status}` }));
    results.push({ chatId: cleanId, ok: Boolean(data.ok), error: data.description || null });
  }
  return results;
}

function renderTemplate(template, vars = {}) {
  return String(template || '').replace(/\{(\w+)\}/g, (_, k) =>
    vars[k] !== undefined && vars[k] !== null && vars[k] !== '' ? String(vars[k]) : '—'
  );
}

// ===== Brevo Transactional Email Helper =====
async function sendBrevoEmail({ to, subject, html, text }) {
  const apiKey = (process.env.BREVO_API_KEY || '').trim();
  const senderEmail = (process.env.BREVO_SENDER_EMAIL || 'sarkmmg@gmail.com').trim();
  const senderName = (process.env.BREVO_SENDER_NAME || 'ეკოNail').trim();
  if (!apiKey) throw new Error('BREVO_API_KEY არ არის მითითებული Render-ში');

  const resp = await fetchWithRetry('https://api.brevo.com/v3/smtp/email', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'api-key': apiKey,
      accept: 'application/json'
    },
    body: JSON.stringify({
      sender: { name: senderName, email: senderEmail },
      to: [{ email: String(to).trim() }],
      subject: String(subject),
      htmlContent: html || `<div style="font-family:sans-serif;line-height:1.55;color:#222;">${String(text || '').replace(/\n/g, '<br/>')}</div>`,
      textContent: text || undefined
    })
  }, 2, 1500);

  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.message || `Brevo HTTP ${resp.status}`);
  }
  return data;
}

// ===== Endpoints =====
app.get('/', (req, res) => {
  res.json({
    service: 'ეკოNail WhatsApp, Telegram, Brevo Email & Azure TTS API',
    status: isConnected ? 'connected' : 'disconnected',
    storage: db ? 'firestore' : 'local',
    emailConfigured: Boolean((process.env.BREVO_API_KEY || '').trim()),
    ttsConfigured: Boolean(AZURE_SPEECH_KEY),
    qrLoginReady: Boolean(admin.apps.length)
  });
});

app.get('/health', (req, res) => {
  res.json({
    ok: true,
    service: 'ekonails-app',
    whatsapp: isConnected ? 'connected' : 'disconnected',
    storage: db ? 'firestore' : 'local',
    ttsConfigured: Boolean(AZURE_SPEECH_KEY),
    qrLoginReady: Boolean(admin.apps.length)
  });
});

// ===== Azure Speech TTS Endpoints =====
app.get('/tts/status', (req, res) => {
  res.json({
    ok: true,
    enabled: Boolean(AZURE_SPEECH_KEY),
    region: AZURE_SPEECH_REGION,
    voice: AZURE_TTS_VOICE,
    cached: ttsCache.size
  });
});

app.post('/tts', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    if (!AZURE_SPEECH_KEY) {
      return res.status(503).json({ ok: false, success: false, error: 'AZURE_SPEECH_KEY არ არის მითითებული Render-ში' });
    }
    const text = cleanTextForTts(req.body?.text || '');
    if (!text) {
      return res.status(400).json({ ok: false, success: false, error: 'ტექსტი ცარიელია' });
    }

    const allowedVoices = ['ka-GE-EkaNeural', 'ka-GE-GiorgiNeural'];
    const requestedVoice = String(req.body?.voice || AZURE_TTS_VOICE).trim();
    const voice = allowedVoices.includes(requestedVoice) ? requestedVoice : 'ka-GE-EkaNeural';

    const cacheKey = crypto.createHash('sha1').update(`${voice}|${text}`).digest('hex');
    if (ttsCache.has(cacheKey)) {
      res.set('Content-Type', 'audio/mpeg');
      res.set('X-TTS-Cache', 'HIT');
      return res.send(ttsCache.get(cacheKey));
    }

    const ssml =
      `<speak version="1.0" xml:lang="ka-GE">` +
      `<voice name="${voice}">${escapeXml(text)}</voice>` +
      `</speak>`;

    const endpoint = `https://${AZURE_SPEECH_REGION}.tts.speech.microsoft.com/cognitiveservices/v1`;
    const ttsResp = await fetchWithRetry(endpoint, {
      method: 'POST',
      headers: {
        'Ocp-Apim-Subscription-Key': AZURE_SPEECH_KEY,
        'Content-Type': 'application/ssml+xml',
        'X-Microsoft-OutputFormat': 'audio-24khz-48kbitrate-mono-mp3',
        'User-Agent': 'ekonail-tts'
      },
      body: ssml
    }, 1, 800);

    if (!ttsResp.ok) {
      const errText = await ttsResp.text().catch(() => '');
      return res.status(ttsResp.status).json({
        ok: false,
        success: false,
        error: 'Azure TTS შეცდომა',
        status: ttsResp.status,
        detail: errText.slice(0, 200)
      });
    }

    const audioBuffer = Buffer.from(await ttsResp.arrayBuffer());
    if (ttsCache.size >= 80) {
      const firstKey = ttsCache.keys().next().value;
      if (firstKey) ttsCache.delete(firstKey);
    }
    ttsCache.set(cacheKey, audioBuffer);

    res.set('Content-Type', 'audio/mpeg');
    res.set('X-TTS-Cache', 'MISS');
    res.set('Cache-Control', 'public, max-age=86400');
    return res.send(audioBuffer);
  } catch (err) {
    console.error('TTS error:', err?.message || err);
    return res.status(500).json({ ok: false, success: false, error: 'TTS სერვერის შეცდომა' });
  }
}));

// ===== Helper: Verify recent public booking in Firestore =====
async function verifyRecentPublicBooking(bookingId) {
  if (!db) return null;
  const cleanId = String(bookingId || '').trim();
  if (!cleanId || !/^[a-zA-Z0-9_-]{4,128}$/.test(cleanId)) return null;
  try {
    const snap = await db.collection('public_bookings').doc(cleanId).get();
    if (!snap.exists) return null;
    const data = snap.data() || {};
    const createdMs =
      data.createdAt && typeof data.createdAt.toMillis === 'function'
        ? data.createdAt.toMillis()
        : typeof data.createdAt === 'number'
          ? data.createdAt
          : Date.parse(String(data.createdAt || ''));
    if (Number.isFinite(createdMs) && Date.now() - createdMs > 15 * 60_000) {
      return null;
    }
    return { id: snap.id, ...data };
  } catch {
    return null;
  }
}

async function getAdminEmailNotificationConfig() {
  if (!db) return { enabled: true, adminEmails: [] };
  try {
    const [adminSnap, siteSnap] = await Promise.all([
      db.collection('config').doc('admin_settings').get().catch(() => null),
      db.collection('config').doc('site_settings').get().catch(() => null),
    ]);
    const adminData = adminSnap?.exists ? adminSnap.data() || {} : {};
    const siteData = siteSnap?.exists ? siteSnap.data() || {} : {};
    const enabled =
      typeof adminData.emailNotificationsEnabled === 'boolean'
        ? adminData.emailNotificationsEnabled
        : siteData.emailNotificationsEnabled !== false;
    const rawEmails = Array.isArray(adminData.adminNotificationEmails)
      ? adminData.adminNotificationEmails
      : Array.isArray(siteData.adminNotificationEmails)
        ? siteData.adminNotificationEmails
        : [];
    const adminEmails = Array.from(
      new Set(
        rawEmails
          .map((e) => String(e || '').trim().toLowerCase())
          .filter((e) => e.length >= 5 && e.length <= 160 && e.includes('@') && e.includes('.'))
      )
    ).slice(0, 10);
    return { enabled, adminEmails };
  } catch {
    return { enabled: true, adminEmails: [] };
  }
}

async function recordTelegramDeliveryStatusServer({ ok, skipped, event, httpStatus, reason }) {
  if (!db) return;
  try {
    await db.collection('config').doc('telegram_status').set(
      {
        ok: Boolean(ok),
        skipped: Boolean(skipped),
        event: String(event || 'new_booking').slice(0, 40),
        ...(typeof httpStatus === 'number' ? { httpStatus: Math.round(httpStatus) } : {}),
        reason: String(reason || '').slice(0, 240),
        timestamp: new Date().toISOString(),
        updatedAt: admin.firestore.FieldValue.serverTimestamp(),
      },
      { merge: true }
    );
  } catch {
    // Non-blocking diagnostic status write
  }
}

function isConfirmedAvatarNotFoundError(err) {
  const status =
    err?.output?.statusCode ??
    err?.data ??
    err?.statusCode ??
    err?.status;
  if (status === 401 || status === 404 || status === 403) {
    return true;
  }
  const msg = String(err?.message || '').toLowerCase();
  return (
    msg.includes('item-not-found') ||
    msg.includes('not-authorized') ||
    msg.includes('forbidden') ||
    msg.includes('no profile picture') ||
    msg.includes('404') ||
    msg.includes('401')
  );
}

// ===== QR Device Login Endpoints =====
app.post('/auth/qr/create', qrCreateLimiter, asyncHandler(async (req, res) => {
  if (!admin.apps.length) {
    return res.status(503).json({ ok: false, success: false, error: 'FIREBASE_SERVICE_ACCOUNT_JSON not configured' });
  }
  const reqOrigin = String(req.headers.origin || '').trim();
  const hasOriginAuth = isAllowedOrigin(reqOrigin);
  const hasKeyOrToken = hasValidApiKey(req) || Boolean(await verifyFirebaseBearerUser(req));
  if (!hasOriginAuth && !hasKeyOrToken) {
    return res.status(403).json({ ok: false, success: false, error: 'არანებადართული წყარო QR სესიის შესაქმნელად' });
  }
  if (qrSessions.size >= MAX_QR_SESSIONS) {
    return res.status(429).json({ ok: false, success: false, error: 'QR სესიების ლიმიტი ამოიწურა — სცადეთ 1 წუთში' });
  }
  const sessionId = crypto.randomBytes(16).toString('hex');
  const pollSecret = crypto.randomBytes(24).toString('hex');
  const expiresAt = Date.now() + 60_000;
  const deviceLabel = String(req.body?.deviceLabel || 'კომპიუტერი / ბრაუზერი').slice(0, 80);
  qrSessions.set(sessionId, {
    pollSecret,
    deviceLabel,
    expiresAt,
    status: 'pending',
    customToken: null,
    rememberDevice: false
  });
  return res.json({ sessionId, pollSecret, expiresAt });
}));

app.post('/auth/qr/approve', generalApiLimiter, asyncHandler(async (req, res) => {
  if (!admin.apps.length) return res.status(503).json({ ok: false, success: false, error: 'QR login unavailable' });
  const { sessionId, idToken, approve = true, rememberDevice = false } = req.body || {};
  const s = qrSessions.get(String(sessionId || ''));
  if (!s || s.expiresAt <= Date.now()) {
    return res.status(404).json({ ok: false, success: false, error: 'სესია ამოწურულია ან არ არსებობს' });
  }
  if (s.status !== 'pending') {
    return res.status(409).json({ ok: false, success: false, error: 'სესია უკვე დამუშავებულია' });
  }
  try {
    const decoded = await admin.auth().verifyIdToken(String(idToken || ''));
    if (!approve) {
      s.status = 'rejected';
      return res.json({ ok: true, success: true, status: 'rejected' });
    }
    const customToken = await admin.auth().createCustomToken(decoded.uid, { qrLogin: true });
    s.status = 'approved';
    s.customToken = customToken;
    s.rememberDevice = Boolean(rememberDevice);
    return res.json({ ok: true, success: true, status: 'approved', rememberDevice: s.rememberDevice });
  } catch (err) {
    return res.status(401).json({ ok: false, success: false, error: 'ავტორიზაცია ვერ დადასტურდა' });
  }
}));

app.get('/auth/qr/status/:sessionId', generalApiLimiter, (req, res) => {
  const s = qrSessions.get(String(req.params.sessionId || ''));
  if (!s || s.expiresAt <= Date.now()) {
    if (s) qrSessions.delete(req.params.sessionId);
    return res.json({ status: 'expired' });
  }
  const secret = String(req.headers['x-poll-secret'] || '');
  if (!timingSafeMatch(secret, s.pollSecret)) {
    return res.status(403).json({ ok: false, success: false, error: 'Invalid poll secret' });
  }
  if (s.status === 'approved') {
    const payload = { status: 'approved', customToken: s.customToken, rememberDevice: s.rememberDevice };
    qrSessions.delete(req.params.sessionId);
    return res.json(payload);
  }
  if (s.status === 'rejected') {
    qrSessions.delete(req.params.sessionId);
    return res.json({ status: 'rejected' });
  }
  return res.json({ status: 'pending', expiresAt: s.expiresAt });
});

app.get('/qr', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    if (isConnected) return res.send('<div style="text-align:center;font-family:sans-serif;margin-top:50px;"><h2 style="color:green;">✅ WhatsApp უკვე დაკავშირებულია!</h2></div>');
    if (!latestQR) return res.send('<meta http-equiv="refresh" content="3"><div style="text-align:center;font-family:sans-serif;margin-top:50px;"><h2>⏳ QR კოდი იტვირთება...</h2></div>');
    const qrImage = await QRCode.toDataURL(latestQR);
    return res.send(`<meta http-equiv="refresh" content="20"><div style="text-align:center;font-family:sans-serif;margin-top:40px;"><h2>დაასკანერე სარეზერვო WhatsApp-ით</h2><img src="${qrImage}" style="width:280px;height:280px;border:1px solid #ddd;padding:10px;border-radius:12px;" /><p>WhatsApp ➔ <b>Linked Devices</b> ➔ <b>Link a Device</b></p></div>`);
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: 'QR კოდის გენერაციის შეცდომა' });
  }
}));

app.get('/avatar', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    const cleanPhone = normalizePhone(req.query.phone);
    const forceRefresh = req.query.refresh === '1';
    if (cleanPhone.length < 9) {
      return res.status(400).json({ ok: false, success: false, error: 'ტელეფონის ნომერი არასწორია' });
    }
    if (!forceRefresh) {
      const cached = await getCachedAvatar(cleanPhone);
      if (cached) {
        if (!cached.dataUrl) {
          return res.status(404).json({ ok: false, success: false, phone: cleanPhone, dataUrl: null, cached: true, error: 'ავატარი დამალულია ან ვერ მოიძებნა' });
        }
        return res.json({ ok: true, success: true, phone: cleanPhone, dataUrl: cached.dataUrl, cached: true });
      }
    }
    if (!isConnected || !sock) {
      return res.status(503).json({ ok: false, success: false, error: 'WhatsApp არ არის დაკავშირებული' });
    }
    await waitRateLimit();

    let avatarUrl = '';
    try {
      avatarUrl = await sock.profilePictureUrl(`${cleanPhone}@s.whatsapp.net`, 'preview');
    } catch (lookupErr) {
      // Cache null for 14 days ONLY when WhatsApp confirms photo is hidden/absent;
      // do NOT cache transient network/socket errors so the client can retry later.
      if (isConfirmedAvatarNotFoundError(lookupErr)) {
        await saveCachedAvatar(cleanPhone, null);
        return res.status(404).json({ ok: false, success: false, phone: cleanPhone, dataUrl: null, error: 'ავატარი დამალულია ან ვერ მოიძებნა' });
      }
      return res.status(503).json({ ok: false, success: false, phone: cleanPhone, dataUrl: null, error: 'WhatsApp დროებით მიუწვდომელია — სცადეთ მოგვიანებით' });
    }

    if (!avatarUrl) {
      await saveCachedAvatar(cleanPhone, null);
      return res.status(404).json({ ok: false, success: false, phone: cleanPhone, dataUrl: null, error: 'ავატარი დამალულია ან ვერ მოიძებნა' });
    }

    try {
      const dataUrl = await downloadAsDataUrl(avatarUrl);
      await saveCachedAvatar(cleanPhone, dataUrl);
      return res.json({ ok: true, success: true, phone: cleanPhone, dataUrl, cached: false });
    } catch (downloadErr) {
      // Never poison the 14-day cache on transient image download failures
      return res.status(503).json({ ok: false, success: false, phone: cleanPhone, dataUrl: null, error: 'ავატარის ჩამოტვირთვა დროებით ვერ მოხერხდა' });
    }
  } catch (err) {
    return res.status(500).json({ ok: false, success: false, error: 'ავატარის მიღების შეცდომა' });
  }
}));

app.post('/logout', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    if (sock) await sock.logout();
    return res.json({ ok: true, success: true, message: 'სესია გაუქმდა' });
  } catch (err) {
    return res.status(500).json({ ok: false, success: false, error: 'გამოსვლის შეცდომა' });
  }
}));

// 1. Telegram საჯარო შეტყობინება საიტიდან (დაცულია ავტორიზაციით / bookingId ვერიფიკაციით + Rate Limit)
app.post('/telegram/notify', telegramNotifyLimiter, asyncHandler(async (req, res) => {
  try {
    const { event = 'new_booking', vars = {}, bookingId = '' } = req.body || {};
    const validEvents = ['new_booking', 'new_registration', 'booking_cancelled'];
    const cleanEvent = validEvents.includes(String(event)) ? String(event) : 'new_booking';

    // Authorization check:
    // 1) Valid API key or verified Firebase user (admin or signed-in customer), OR
    // 2) For guest new_booking, verified recent public_bookings/{bookingId} document in Firestore
    const keyOk = hasValidApiKey(req);
    const fbUser = keyOk ? null : await verifyFirebaseBearerUser(req);
    let authorized = keyOk || Boolean(fbUser);

    if (!authorized && cleanEvent === 'new_booking' && bookingId) {
      const dedupeKey = `tg:${String(bookingId).trim()}`;
      if (recentBookingNotifyMap.has(dedupeKey)) {
        return res.json({ success: true, ok: true, skipped: true, reason: 'უკვე გაგზავნილია' });
      }
      const bookingDoc = await verifyRecentPublicBooking(bookingId);
      if (bookingDoc && bookingDoc.status === 'pending') {
        authorized = true;
        recentBookingNotifyMap.set(dedupeKey, Date.now() + 10 * 60_000);
      }
    }

    if (!authorized) {
      return res.status(401).json({
        success: false,
        ok: false,
        error: 'ავტორიზაცია ან ვალიდური ჯავშნის ID სავალდებულოა'
      });
    }

    const cfg = await getTelegramConfig();
    const ids = extractChatIds(cfg?.chatIds || []);
    if (!cfg || !cfg.enabled || !cfg.botToken || ids.length === 0) {
      return res.json({ success: true, ok: true, skipped: true, reason: 'Telegram გამორთულია ან არ არის დაკონფიგურირებული' });
    }
    if (cfg.events && cfg.events[cleanEvent] === false) {
      return res.json({ success: true, ok: true, skipped: true, reason: 'ეს მოვლენა გამორთულია' });
    }

    const safeVars = {};
    if (vars && typeof vars === 'object') {
      for (const [k, v] of Object.entries(vars)) {
        safeVars[k] = escapeTelegramHtml(String(v ?? '').slice(0, 300));
      }
    }
    const defaultTpl = '💅 <b>ახალი შეკვეთა ეკოNail საიტიდან!</b>\n👤 მომხმარებელი: {name}\n📞 ტელეფონი: {phone}\n📍 უბანი/მისამართი: {district} {address}\n✨ სერვისი: {service}\n📅 თარიღი/დრო: {date} {time}\n📝 შენიშვნა: {note}';
    const safeTemplate = escapeTelegramTemplate(cfg.template || defaultTpl);
    const text = renderTemplate(safeTemplate, safeVars);
    const results = await sendTelegramMessage(cfg.botToken.trim(), ids, text);
    const sentCount = results.filter((r) => r.ok).length;
    const anyOk = sentCount > 0;
    const firstError = results.find((r) => !r.ok)?.error || 'Telegram გაგზავნა ვერ მოხერხდა';
    void recordTelegramDeliveryStatusServer({
      ok: anyOk,
      skipped: false,
      event: cleanEvent,
      httpStatus: anyOk ? 200 : 502,
      reason: anyOk ? `წარმატებით გაიგზავნა (${sentCount} მიმღებთან)` : firstError,
    });
    return res.status(anyOk ? 200 : 502).json({
      success: anyOk,
      ok: anyOk,
      sent: sentCount,
      results,
      ...(anyOk ? {} : { error: firstError }),
    });
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: err?.message || 'Telegram სერვერის შეცდომა' });
  }
}));

// 2. Telegram ადმინის სატესტო შეტყობინება
app.post('/telegram/test', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    const cfg = await getTelegramConfig();
    const botToken = (req.body?.botToken || cfg?.botToken || '').trim();
    const chatIds = extractChatIds(req.body?.chatIds || cfg?.chatIds || []);
    if (!botToken || !chatIds.length) {
      return res.status(400).json({ success: false, ok: false, error: 'მიუთითე Bot Token და მინიმუმ 1 Chat ID' });
    }

    const now = new Date();
    const sampleVars = {
      name: escapeTelegramHtml('სატესტო მომხმარებელი'),
      phone: escapeTelegramHtml('+995 599 00 00 00'),
      district: escapeTelegramHtml('საბურთალო'),
      address: escapeTelegramHtml('ვაჟა-ფშაველას 10'),
      service: escapeTelegramHtml('გელ-ლაქი (სატესტო)'),
      date: escapeTelegramHtml(now.toISOString().slice(0, 10)),
      time: escapeTelegramHtml(now.toLocaleTimeString('ka-GE', { hour: '2-digit', minute: '2-digit' })),
      note: escapeTelegramHtml('სატესტო შეტყობინება ეკოNail ადმინ-პანელიდან'),
    };
    const rawTemplate = typeof req.body?.template === 'string' ? req.body.template.trim() : '';
    const rawText = typeof req.body?.text === 'string' ? req.body.text.trim() : '';
    const text = rawTemplate
      ? renderTemplate(escapeTelegramTemplate(rawTemplate), sampleVars)
      : rawText
        ? escapeTelegramTemplate(rawText)
        : '✅ სატესტო შეტყობინება ეკოNail ადმინ-პანელიდან! Telegram ბოტი გამართულად მუშაობს.';

    const results = await sendTelegramMessage(botToken, chatIds, text);
    const sentCount = results.filter((r) => r.ok).length;
    const anyOk = sentCount > 0;
    const firstError = results.find((r) => !r.ok)?.error || 'სატესტო შეტყობინება ვერ გაიგზავნა';
    return res.status(anyOk ? 200 : 502).json({
      success: anyOk,
      ok: anyOk,
      sent: sentCount,
      results,
      ...(anyOk ? {} : { error: firstError }),
    });
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: err?.message || 'Telegram სატესტო შეცდომა' });
  }
}));

// 3. Telegram Chat ID-ის ავტო-პოვნა (getUpdates)
app.post('/telegram/detect-chats', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    const cfg = await getTelegramConfig();
    const botToken = (req.body?.botToken || cfg?.botToken || '').trim();
    if (!botToken) return res.status(400).json({ success: false, ok: false, error: 'მიუთითე Bot Token' });
    const resp = await fetchWithRetry(`https://api.telegram.org/bot${botToken}/getUpdates`, {}, 2, 1500);
    const data = await resp.json().catch(() => ({ ok: false, description: `HTTP ${resp.status}` }));
    if (!data.ok) return res.status(400).json({ success: false, ok: false, error: data.description || 'Telegram შეცდომა' });
    const seen = new Map();
    for (const u of data.result || []) {
      const c = u.message?.chat || u.callback_query?.message?.chat;
      if (c && c.id) {
        seen.set(String(c.id), {
          chatId: String(c.id),
          name: [c.first_name, c.last_name].filter(Boolean).join(' ') || c.title || c.username || String(c.id),
          username: c.username || ''
        });
      }
    }
    return res.json({ success: true, ok: true, chats: [...seen.values()] });
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: err?.message || 'Telegram Chat ID-ის პოვნა ვერ მოხერხდა' });
  }
}));

// 4. Brevo იმეილ-შეტყობინება საჯარო ჯავშნისთვის (ადმინის იმეილები იკითხება სერვერზე, არა ბრაუზერში)
app.post('/email/booking-notify', emailBookingLimiter, asyncHandler(async (req, res) => {
  try {
    const { bookingId, target = 'admin', subject, html, text, excludeEmail = '' } = req.body || {};
    if (!bookingId || !subject || (!html && !text)) {
      return res.status(400).json({ success: false, ok: false, error: 'სავალდებულოა bookingId, subject და html/text' });
    }

    const dedupeKey = `email:${target}:${String(bookingId).trim()}`;
    if (recentBookingNotifyMap.has(dedupeKey)) {
      return res.json({ success: true, ok: true, skipped: true, reason: 'უკვე გაგზავნილია' });
    }

    const bookingDoc = await verifyRecentPublicBooking(bookingId);
    if (!bookingDoc) {
      return res.status(401).json({ success: false, ok: false, error: 'ჯავშანი ვერ დადასტურდა' });
    }

    const emailCfg = await getAdminEmailNotificationConfig();
    if (!emailCfg.enabled) {
      return res.json({ success: true, ok: true, skipped: true, reason: 'იმეილ შეტყობინებები გამორთულია' });
    }

    recentBookingNotifyMap.set(dedupeKey, Date.now() + 10 * 60_000);

    if (target === 'customer') {
      const customerTo = String(bookingDoc.email || bookingDoc.userEmail || '').trim().toLowerCase();
      if (!customerTo || !customerTo.includes('@')) {
        return res.json({ success: true, ok: true, skipped: true, reason: 'მომხმარებლის ელ.ფოსტა ცარიელია' });
      }
      const result = await sendBrevoEmail({ to: customerTo, subject, html, text });
      return res.json({ success: true, ok: true, messageId: result.messageId || null });
    }

    // target === 'admin': resolve admin notification recipients strictly server-side from config/admin_settings
    const cleanExclude = String(excludeEmail || bookingDoc.email || bookingDoc.userEmail || '').trim().toLowerCase();
    const recipients = emailCfg.adminEmails.filter((e) => e !== cleanExclude);
    if (recipients.length === 0) {
      return res.json({ success: true, ok: true, skipped: true, reason: 'ადმინის მიმღები არ არის მითითებული' });
    }

    const sent = [];
    for (const adminTo of recipients) {
      const result = await sendBrevoEmail({ to: adminTo, subject, html, text });
      sent.push(result.messageId || null);
    }
    return res.json({ success: true, ok: true, sent: sent.length });
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: err?.message || 'იმეილის გაგზავნის შეცდომა' });
  }
}));

// 5. Brevo იმეილ-შეტყობინება ადმინისგან მომხმარებლისთვის
app.post('/email/notify', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    const { to, subject, html, text } = req.body || {};
    if (!to || !subject || (!html && !text)) {
      return res.status(400).json({ success: false, ok: false, error: 'სავალდებულოა to, subject და html/text' });
    }
    const result = await sendBrevoEmail({ to, subject, html, text });
    return res.json({ success: true, ok: true, messageId: result.messageId || null });
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: err?.message || 'იმეილის გაგზავნის შეცდომა' });
  }
}));

// 6. Brevo სატესტო იმეილი
app.post('/email/test', generalApiLimiter, checkApiKey, asyncHandler(async (req, res) => {
  try {
    const to = req.body?.to || process.env.BREVO_SENDER_EMAIL || 'sarkmmg@gmail.com';
    const result = await sendBrevoEmail({
      to,
      subject: req.body?.subject || 'ეკოNail — ტესტ შეტყობინება',
      html: req.body?.html || undefined,
      text: req.body?.text || 'ეს არის სატესტო წერილი ეკოNail-ის სერვერიდან. Brevo წარმატებით მუშაობს!'
    });
    return res.json({ success: true, ok: true, to, messageId: result.messageId || null });
  } catch (err) {
    return res.status(500).json({ success: false, ok: false, error: err?.message || 'სატესტო იმეილის შეცდომა' });
  }
}));

// ===== 7. Admin Gemini AI Proxy (/api/assistant/status, /api/assistant/chat, /api/parse-notes) =====
const GEMINI_FALLBACK_MODELS = ['gemini-3.5-flash-lite', 'gemini-helium', 'gemini-2.5-flash'];
const GEMINI_REQUEST_TIMEOUT_MS = 25_000;
const VALID_GEMINI_MODEL_ID_RE = /^[a-zA-Z0-9._-]{1,80}$/;

function getServerGeminiApiKey() {
  const raw = String(process.env.GEMINI_API_KEY || '').trim();
  if (!raw || raw === 'MY_GEMINI_API_KEY') return null;
  return raw;
}

function resolveGeminiModelChain(preferredModel) {
  const clean = String(preferredModel || '').trim().replace(/^models\//i, '');
  const list = [];
  if (clean && clean.toLowerCase() !== 'auto' && VALID_GEMINI_MODEL_ID_RE.test(clean)) {
    list.push(clean);
  }
  for (const m of GEMINI_FALLBACK_MODELS) {
    if (!list.includes(m)) list.push(m);
  }
  return list;
}

function sanitizeGeminiHistory(history, currentMessage) {
  const contents = [];
  const items = Array.isArray(history) ? history.slice(-10) : [];
  for (const msg of items) {
    if (!msg || typeof msg !== 'object') continue;
    const role = msg.role === 'assistant' || msg.role === 'model' ? 'model' : 'user';
    const text = String(msg.text || msg.content || '').trim().slice(0, 800);
    if (!text) continue;
    contents.push({ role, parts: [{ text }] });
  }
  contents.push({ role: 'user', parts: [{ text: currentMessage }] });
  return contents;
}

function parseJsonObjectLenient(rawText) {
  const cleaned = String(rawText || '')
    .replace(/^```json\s*/i, '')
    .replace(/^```\s*/i, '')
    .replace(/```\s*$/i, '')
    .trim();
  if (!cleaned) return null;
  try {
    const parsed = JSON.parse(cleaned);
    return parsed && typeof parsed === 'object' ? parsed : null;
  } catch {
    const start = cleaned.indexOf('{');
    const end = cleaned.lastIndexOf('}');
    if (start >= 0 && end > start) {
      try {
        const parsed = JSON.parse(cleaned.slice(start, end + 1));
        return parsed && typeof parsed === 'object' ? parsed : null;
      } catch {
        return null;
      }
    }
    return null;
  }
}

async function callGeminiGenerateContent({
  apiKey,
  model,
  systemInstruction,
  contents,
  temperature = 0.3,
  responseMimeType,
  maxOutputTokens,
}) {
  const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(
    model
  )}:generateContent`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), GEMINI_REQUEST_TIMEOUT_MS);

  try {
    const response = await fetch(endpoint, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-goog-api-key': apiKey,
      },
      body: JSON.stringify({
        systemInstruction: { parts: [{ text: systemInstruction }] },
        contents,
        generationConfig: {
          temperature,
          ...(responseMimeType ? { responseMimeType } : {}),
          ...(typeof maxOutputTokens === 'number' ? { maxOutputTokens } : {}),
        },
      }),
      signal: controller.signal,
    });

    const rawBody = await response.json().catch(() => null);
    if (!response.ok) {
      return {
        ok: false,
        status: response.status,
        code: `HTTP ${response.status}`,
        model,
        detail:
          rawBody?.error?.message ||
          rawBody?.error?.status ||
          response.statusText ||
          'უცნობი API შეცდომა',
      };
    }

    const parts = rawBody?.candidates?.[0]?.content?.parts || [];
    const text = parts
      .map((p) => (typeof p?.text === 'string' ? p.text : ''))
      .join('')
      .trim();

    if (!text) {
      return {
        ok: false,
        status: 502,
        code: 'HTTP 502',
        model,
        detail: 'მოდელმა ცარიელი პასუხი დააბრუნა',
      };
    }

    return { ok: true, model, text };
  } catch (err) {
    const timedOut = err?.name === 'AbortError';
    return {
      ok: false,
      status: timedOut ? 408 : null,
      code: timedOut ? 'TIMEOUT' : 'NETWORK',
      model,
      detail: timedOut ? 'მოთხოვნის დრო ამოიწურა' : (err?.message || 'ქსელის შეცდომა'),
    };
  } finally {
    clearTimeout(timer);
  }
}

async function runGeminiModelChain(models, attemptFn) {
  let lastFailure = { ok: false, status: 503, code: 'UNAVAILABLE', model: models[0] || '', detail: '' };
  for (let i = 0; i < models.length; i++) {
    const model = models[i];
    const res = await attemptFn(model);
    if (res.ok) return res;
    lastFailure = res;
    if (res.status === 401 || res.status === 402 || res.status === 403) {
      break;
    }
    if (i < models.length - 1) {
      await new Promise((r) => setTimeout(r, 500));
    }
  }
  return lastFailure;
}

// 7a. Lightweight admin-only AI proxy status check (zero key leakage, zero quota spend by default)
app.get('/api/assistant/status', adminAiLimiter, requireFirebaseAdminAuth, asyncHandler(async (req, res) => {
  const apiKey = getServerGeminiApiKey();
  const preferredModel = typeof req.query.model === 'string' ? req.query.model.trim().slice(0, 80) : '';
  const modelChain = resolveGeminiModelChain(preferredModel);
  const primaryModel = modelChain[0] || 'gemini-3.5-flash-lite';
  const configured = Boolean(apiKey);
  const shouldPing = String(req.query.ping || '').trim() === '1';

  if (!shouldPing || !apiKey) {
    return res.json({
      ok: true,
      configured,
      model: primaryModel,
      ...(shouldPing ? { pinged: false } : {}),
    });
  }

  const startedAt = Date.now();
  const pingResult = await runGeminiModelChain(modelChain, async (model) => {
    const rest = await callGeminiGenerateContent({
      apiKey,
      model,
      systemInstruction: 'უპასუხე მხოლოდ სიტყვით: OK',
      contents: [{ role: 'user', parts: [{ text: 'OK' }] }],
      temperature: 0,
      maxOutputTokens: 16,
    });
    if (!rest.ok) return rest;
    return { ok: true, model };
  });

  const latencyMs = Math.round(Date.now() - startedAt);
  if (pingResult.ok) {
    return res.json({
      ok: true,
      configured: true,
      model: pingResult.model || primaryModel,
      pinged: true,
      pingOk: true,
      latencyMs,
    });
  }

  return res.json({
    ok: true,
    configured: true,
    model: pingResult.model || primaryModel,
    pinged: true,
    pingOk: false,
    httpStatus: pingResult.status ?? null,
    latencyMs,
  });
}));

// 7b. Admin AI Assistant chat proxy
app.post('/api/assistant/chat', adminAiLimiter, requireFirebaseAdminAuth, asyncHandler(async (req, res) => {
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const message = typeof body.message === 'string' ? body.message.trim().slice(0, 2000) : '';
  if (!message) {
    return res.status(400).json({ ok: false, error: 'გთხოვთ დაწეროთ ან უკარნახოთ შეკითხვა.' });
  }

  const apiKey = getServerGeminiApiKey();
  if (!apiKey) {
    return res.status(503).json({
      ok: false,
      error: 'GEMINI_API_KEY არ არის კონფიგურირებული სერვერზე.',
    });
  }

  const history = Array.isArray(body.history) ? body.history : [];
  const context = body.context && typeof body.context === 'object' ? body.context : {};
  const preferredModel = typeof body.preferredModel === 'string' ? body.preferredModel : '';
  const sanitizedContents = sanitizeGeminiHistory(history, message);
  const contextJson = JSON.stringify(context).slice(0, 22000);

  const systemInstruction = `შენ ხარ „ეკოს AI ასისტენტი“ — ეკოNail მობილური მანიკურისა და პედიკურის სპეციალისტის, ეკოს პერსონალური ასისტენტი საქართველოში.
მკაცრი წესები (არასდროს დაარღვიო):
1. ოსტატს/მფლობელს ჰქვია **ეკო** — ყოველთვის მიმართე როგორც „ეკო“ (ან თავაზიანად სახელის გარეშე). არასდროს დაუძახო „ელენე“ ან სხვა გამოგონილი სახელი.
2. ყოველთვის გამოიყენე ქართული ტერმინი **„მომხმარებელი“ / „მომხმარებლები“ / „მომხმარებელს“ / „მომხმარებლის“** — არასდროს გამოიყენო სიტყვა „კლიენტი“ (არც ერთ ბრუნვაში).
3. ყოველთვის უპასუხე ბუნებრივი, თბილი და ლაკონური ქართულით (მაქსიმუმ 4–6 მოკლე წინადადება ან მოკლე პუნქტები).
4. გამოიყენე მხოლოდ ქვემოთ მოცემული რეალური აპლიკაციის მონაცემები — არ გამოიგონო ვიზიტები, მომხმარებლები ან ციფრები.
ყურადღება მიაქციე ზუსტ თბილისის თარიღსა და დროს (tbilisiDateTime), მიმდინარე თვეს (currentMonthYear), მომხმარებლების რაოდენობას (totalClientsCount), ამ თვისა და მომავალ ჩაწერებს (thisMonthAppointments, upcomingAppointments), უბნებს, სერვისების ფასებს, სამუშაო საათებს, ტრანსპორტისა და პარკინგის ხარჯებს და წმინდა მოგებას.

მოქმედების ღილაკები (actions) დაამატე მხოლოდ მაშინ, როცა ისინი პირდაპირ გამოადგება მომხმარებელს (მაქსიმუმ 3 ღილაკი):
- "shift_appointment": თუ ეკო აგვიანებს ან ითხოვს ვიზიტის გადაწევას (მიუთითე ზუსტი appointmentId კონტექსტიდან და shiftMinutes მაგ. 15 ან 30)
- "open_whatsapp": თუ საჭიროა მომხმარებელთან დაკავშირება / შეტყობინების გაგზავნა (მიუთითე clientPhone ან clientName კონტექსტიდან და whatsappText ქართულად)
- "complete_appointment": თუ ეკო ამბობს რომ ვიზიტი დასრულდა (მიუთითე appointmentId)
- "cancel_appointment": თუ ეკო ითხოვს ვიზიტის გაუქმებას (მიუთითე appointmentId)
- "open_booking": თუ იპოვე თავისუფალი დრო ახალი ჩაწერისთვის (შეგიძლია მიუთითო date YYYY-MM-DD და startTime HH:MM)
- "open_schedule": განრიგის კონკრეტულ დღეზე გადასვლისთვის (მიუთითე date YYYY-MM-DD)
- "open_districts": მომხმარებლებისა და უბნების სანახავად

უპასუხე მხოლოდ ვალიდური JSON ობიექტით:
{"reply": "მკაფიო, ლაკონური პასუხი ქართულ ენაზე", "actions": []}

აპლიკაციის მიმდინარე რეალური მონაცემები (JSON):
${contextJson}`;

  const result = await runGeminiModelChain(resolveGeminiModelChain(preferredModel), async (model) => {
    const rest = await callGeminiGenerateContent({
      apiKey,
      model,
      systemInstruction,
      contents: sanitizedContents,
      temperature: 0.3,
      responseMimeType: 'application/json',
    });
    if (!rest.ok) return rest;

    const parsed = parseJsonObjectLenient(rest.text);
    const replyText =
      typeof parsed?.reply === 'string' && parsed.reply.trim()
        ? parsed.reply.trim()
        : rest.text && !rest.text.startsWith('{')
          ? rest.text
          : '';
    if (!replyText) {
      return { ok: false, status: 502, code: 'HTTP 502', model, detail: 'მოდელმა ცარიელი პასუხი დააბრუნა' };
    }
    return {
      ok: true,
      model,
      data: {
        reply: replyText,
        actions: Array.isArray(parsed?.actions) ? parsed.actions.slice(0, 3) : [],
      },
    };
  });

  if (result.ok) {
    return res.json(result.data);
  }

  const httpStatus = result.status && result.status >= 400 && result.status <= 599 ? result.status : 503;
  return res.status(httpStatus).json({
    ok: false,
    error:
      result.code === 'TIMEOUT' || httpStatus === 408
        ? 'AI ასისტენტმა პასუხი ვერ დააბრუნა დროულად. სცადეთ კიდევ ერთხელ.'
        : httpStatus === 402
          ? 'Gemini API-ის კრედიტები ამოიწურა (HTTP 402). შეამოწმეთ ბალანსი AI Studio-ში.'
          : `AI ასისტენტი დროებით გადატვირთულია (HTTP ${httpStatus}). სცადეთ რამდენიმე წამში.`,
  });
}));

// 7c. Admin AI Notes Parser proxy
app.post('/api/parse-notes', adminAiLimiter, requireFirebaseAdminAuth, asyncHandler(async (req, res) => {
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const text = typeof body.text === 'string' ? body.text.trim().slice(0, 12000) : '';
  if (!text) {
    return res.status(400).json({ ok: false, error: 'გთხოვთ შეიყვანოთ ტექსტი დამუშავებამდე.' });
  }

  const apiKey = getServerGeminiApiKey();
  if (!apiKey) {
    return res.status(503).json({
      ok: false,
      error: 'GEMINI_API_KEY არ არის კონფიგურირებული სერვერზე.',
    });
  }

  const todayIso = typeof body.todayIso === 'string' ? body.todayIso : '';
  const refDate = /^\d{4}-\d{2}-\d{2}$/.test(todayIso) ? todayIso : new Date().toISOString().slice(0, 10);
  const serviceCatalog = Array.isArray(body.serviceCatalog) ? body.serviceCatalog : [];
  const catalogList = serviceCatalog
    .filter((item) => typeof item === 'string' && item.trim().length > 0)
    .slice(0, 50)
    .map((item) => item.trim().slice(0, 100))
    .join(', ');
  const preferredModel = typeof body.preferredModel === 'string' ? body.preferredModel : '';

  const systemInstruction = `შენ ხარ ეკოNail-ის (მობილური მანიკურისა და პედიკურის სპეციალისტი საქართველოში) ჭკვიანი ასისტენტი.
ამოიღე მოწოდებული ქართული ტექსტიდან თითოეული მომხმარებლის ან ჩაწერის სტრუქტურირებული მონაცემები.
დღევანდელი თარიღია: ${refDate}. თუ ტექსტში წერია "დღეს", "ხვალ" ან "ზეგ", გამოთვალე ზუსტი YYYY-MM-DD თარიღი ${refDate}-დან.
თუ ქალაქი მითითებული არ არის მაგრამ თბილისის უბანია (მაგ: საბურთალო, ვაკე, ვერა, გლდანი), ჩაწერე ქალაქი "თბილისი".
არსებული სერვისების კატალოგი: ${catalogList}. შეძლებისდაგვარად შეუსაბამე სერვისების დასახელებები კატალოგს.
თუ მომხმარებელს აქვს კონკრეტული თარიღი და დრო, destination იყოს "schedule", წინააღმდეგ შემთხვევაში "districts".
პასუხი დააბრუნე მხოლოდ ვალიდური JSON მასივის სახით, ქართულ ენაზე:
[{"clientName":"...","phone":"","city":"თბილისი","district":"","street":"","apartment":"","accessNotes":"","nailNotes":"","date":"YYYY-MM-DD ან ცარიელი","time":"HH:MM ან ცარიელი","services":["..."],"price":0,"destination":"schedule ან districts"}]`;

  const result = await runGeminiModelChain(resolveGeminiModelChain(preferredModel), async (model) => {
    const rest = await callGeminiGenerateContent({
      apiKey,
      model,
      systemInstruction,
      contents: [{ role: 'user', parts: [{ text }] }],
      temperature: 0.2,
      responseMimeType: 'application/json',
    });
    if (!rest.ok) return rest;

    try {
      const cleaned = rest.text
        .replace(/^```json\s*/i, '')
        .replace(/^```\s*/i, '')
        .replace(/```\s*$/i, '')
        .trim();
      const parsed = JSON.parse(cleaned);
      if (!Array.isArray(parsed)) {
        return { ok: false, status: 502, code: 'HTTP 502', model, detail: 'AI-მ არასწორი ფორმატის პასუხი დააბრუნა.' };
      }
      return { ok: true, model, data: parsed };
    } catch {
      return { ok: false, status: 502, code: 'HTTP 502', model, detail: 'AI-მ არასწორი JSON პასუხი დააბრუნა.' };
    }
  });

  if (result.ok) {
    return res.json({ items: result.data });
  }

  const httpStatus = result.status && result.status >= 400 && result.status <= 599 ? result.status : 502;
  return res.status(httpStatus).json({
    ok: false,
    error:
      result.code === 'TIMEOUT' || httpStatus === 408
        ? 'მოთხოვნის დრო ამოიწურა. გთხოვთ სცადოთ კიდევ ერთხელ.'
        : httpStatus === 402
          ? 'Gemini API-ის კრედიტები ამოიწურა (HTTP 402). შეამოწმეთ ბალანსი AI Studio-ში.'
          : `Gemini API შეცდომა: ${result.detail}`,
  });
}));

// Global Express 4 error middleware (catches unhandled asyncHandler rejections cleanly)
app.use((err, _req, res, _next) => {
  console.error('Unhandled Express error:', err?.message || err);
  if (res.headersSent) return;
  res.status(500).json({
    ok: false,
    success: false,
    error: 'სერვერის შიდა შეცდომა'
  });
});

app.listen(PORT, () => {
  console.log(`🚀 ეკოNail API გაეშვა პორტზე ${PORT}`);
  connectToWhatsApp();
});