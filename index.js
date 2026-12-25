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
const { useFirestoreAuthState } = require('./firestoreAuthState');

const app = express();
app.use(cors({
  origin: true,
  allowedHeaders: ['Content-Type', 'x-api-key', 'x-poll-secret', 'Authorization']
}));
app.use(express.json({ limit: '2mb' }));

const PORT = process.env.PORT || 3000;
const API_KEY = (process.env.API_KEY || '').trim();
const AUTH_FOLDER = path.join(__dirname, 'auth_info');
const CACHE_TTL_MS = 14 * 24 * 60 * 60 * 1000;
const MIN_REQUEST_GAP_MS = 1500;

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
    db = admin.firestore();
    console.log('✅ Firebase Firestore დაკავშირებულია');
  } catch (e) {
    console.error('⚠️ FIREBASE_SERVICE_ACCOUNT_JSON შეცდომა:', e.message);
  }
}

let sock = null;
let latestQR = null;
let isConnected = false;
let clearAuthFn = null;
let lastLookupTs = 0;
const memoryCache = new Map();

// ===== QR Login (60s one-time sessions in memory) =====
const qrSessions = new Map();
setInterval(() => {
  const now = Date.now();
  for (const [id, s] of qrSessions.entries()) {
    if (s.expiresAt <= now) qrSessions.delete(id);
  }
}, 15000);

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

function checkApiKey(req, res, next) {
  if (!API_KEY) return next();
  const provided = req.headers['x-api-key'] || req.query.key;
  if (provided !== API_KEY) {
    return res.status(401).json({ success: false, error: 'არასწორი ან არარსებული API_KEY' });
  }
  next();
}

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
  if (mem && Date.now() - mem.updatedAt < CACHE_TTL_MS) return mem;
  if (db) {
    const snap = await db.collection('wa_avatar_cache').doc(phone).get();
    if (snap.exists) {
      const d = snap.data();
      if (d && Date.now() - d.updatedAt < CACHE_TTL_MS) {
        memoryCache.set(phone, d);
        return d;
      }
    }
  }
  return null;
}

async function saveCachedAvatar(phone, dataUrl) {
  const entry = { dataUrl: dataUrl || null, updatedAt: Date.now() };
  memoryCache.set(phone, entry);
  if (db) await db.collection('wa_avatar_cache').doc(phone).set(entry);
}

async function downloadAsDataUrl(url) {
  const resp = await fetchWithRetry(url, {}, 2, 1000);
  if (!resp.ok) throw new Error('Image download failed: ' + resp.status);
  const contentType = resp.headers.get('content-type') || 'image/jpeg';
  const buf = Buffer.from(await resp.arrayBuffer());
  return `data:${contentType};base64,${buf.toString('base64')}`;
}

async function connectToWhatsApp() {
  try {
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
    sock = makeWASocket({
      version,
      auth: state,
      logger: pino({ level: 'silent' }),
      printQRInTerminal: false,
      syncFullHistory: false,
      shouldSyncHistoryMessage: () => false,
      connectTimeoutMs: 60000,
      browser: ['EkoNails Avatar API', 'Chrome', '1.0.0']
    });

    sock.ev.on('creds.update', saveCreds);
    sock.ev.on('connection.update', async (update) => {
      const { connection, lastDisconnect, qr } = update;
      if (qr) { latestQR = qr; isConnected = false; }
      if (connection === 'open') { isConnected = true; latestQR = null; console.log('✅ WhatsApp დაუკავშირდა!'); }
      if (connection === 'close') {
        isConnected = false;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
        if (shouldReconnect) setTimeout(connectToWhatsApp, 3000);
        else { if (clearAuthFn) await clearAuthFn(); setTimeout(connectToWhatsApp, 2000); }
      }
    });
  } catch (err) {
    console.error('WhatsApp შეცდომა:', err);
    setTimeout(connectToWhatsApp, 5000);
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
    const data = await resp.json();
    results.push({ chatId: cleanId, ok: Boolean(data.ok), error: data.description || null });
  }
  return results;
}

function renderTemplate(template, vars = {}) {
  return String(template || '').replace(/\{(\w+)\}/g, (_, k) => (vars[k] !== undefined && vars[k] !== null && vars[k] !== '' ? String(vars[k]) : '—'));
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

app.post('/tts', checkApiKey, async (req, res) => {
  try {
    if (!AZURE_SPEECH_KEY) {
      return res.status(503).json({ success: false, error: 'AZURE_SPEECH_KEY არ არის მითითებული Render-ში' });
    }
    const text = cleanTextForTts(req.body?.text || '');
    if (!text) {
      return res.status(400).json({ success: false, error: 'ტექსტი ცარიელია' });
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
    console.error('TTS error:', err);
    return res.status(500).json({ success: false, error: 'TTS სერვერის შეცდომა' });
  }
});

// ===== QR Device Login Endpoints =====
app.post('/auth/qr/create', (req, res) => {
  if (!admin.apps.length) {
    return res.status(503).json({ error: 'FIREBASE_SERVICE_ACCOUNT_JSON not configured' });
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
  res.json({ sessionId, pollSecret, expiresAt });
});

app.post('/auth/qr/approve', async (req, res) => {
  if (!admin.apps.length) return res.status(503).json({ error: 'QR login unavailable' });
  const { sessionId, idToken, approve = true, rememberDevice = false } = req.body || {};
  const s = qrSessions.get(String(sessionId || ''));
  if (!s || s.expiresAt <= Date.now()) {
    return res.status(404).json({ error: 'სესია ამოწურულია ან არ არსებობს' });
  }
  if (!approve) {
    s.status = 'rejected';
    return res.json({ ok: true, status: 'rejected' });
  }
  try {
    const decoded = await admin.auth().verifyIdToken(String(idToken || ''));
    const customToken = await admin.auth().createCustomToken(decoded.uid, { qrLogin: true });
    s.status = 'approved';
    s.customToken = customToken;
    s.rememberDevice = Boolean(rememberDevice);
    return res.json({ ok: true, status: 'approved', rememberDevice: s.rememberDevice });
  } catch (err) {
    return res.status(401).json({ error: 'ავტორიზაცია ვერ დადასტურდა' });
  }
});

app.get('/auth/qr/status/:sessionId', (req, res) => {
  const s = qrSessions.get(String(req.params.sessionId || ''));
  if (!s || s.expiresAt <= Date.now()) {
    if (s) qrSessions.delete(req.params.sessionId);
    return res.json({ status: 'expired' });
  }
  const secret = String(req.headers['x-poll-secret'] || '');
  if (secret !== s.pollSecret) {
    return res.status(403).json({ error: 'Invalid poll secret' });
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

app.get('/qr', checkApiKey, async (req, res) => {
  if (isConnected) return res.send('<div style="text-align:center;font-family:sans-serif;margin-top:50px;"><h2 style="color:green;">✅ WhatsApp უკვე დაკავშირებულია!</h2></div>');
  if (!latestQR) return res.send('<meta http-equiv="refresh" content="3"><div style="text-align:center;font-family:sans-serif;margin-top:50px;"><h2>⏳ QR კოდი იტვირთება...</h2></div>');
  const qrImage = await QRCode.toDataURL(latestQR);
  res.send(`<meta http-equiv="refresh" content="20"><div style="text-align:center;font-family:sans-serif;margin-top:40px;"><h2>დაასკანერე სარეზერვო WhatsApp-ით</h2><img src="${qrImage}" style="width:280px;height:280px;border:1px solid #ddd;padding:10px;border-radius:12px;" /><p>WhatsApp ➔ <b>Linked Devices</b> ➔ <b>Link a Device</b></p></div>`);
});

app.get('/avatar', checkApiKey, async (req, res) => {
  const cleanPhone = normalizePhone(req.query.phone);
  const forceRefresh = req.query.refresh === '1';
  if (cleanPhone.length < 9) return res.status(400).json({ success: false, error: 'ტელეფონის ნომერი არასწორია' });
  if (!forceRefresh) {
    const cached = await getCachedAvatar(cleanPhone);
    if (cached) return res.json({ success: Boolean(cached.dataUrl), phone: cleanPhone, dataUrl: cached.dataUrl, cached: true });
  }
  if (!isConnected || !sock) return res.status(503).json({ success: false, error: 'WhatsApp არ არის დაკავშირებული' });
  await waitRateLimit();
  try {
    const avatarUrl = await sock.profilePictureUrl(`${cleanPhone}@s.whatsapp.net`, 'preview');
    const dataUrl = await downloadAsDataUrl(avatarUrl);
    await saveCachedAvatar(cleanPhone, dataUrl);
    return res.json({ success: true, phone: cleanPhone, dataUrl, cached: false });
  } catch (err) {
    await saveCachedAvatar(cleanPhone, null);
    return res.status(404).json({ success: false, phone: cleanPhone, dataUrl: null, error: 'ავატარი დამალულია ან ვერ მოიძებნა' });
  }
});

app.post('/logout', checkApiKey, async (req, res) => {
  try {
    if (sock) await sock.logout();
    res.json({ success: true, message: 'სესია გაუქმდა' });
  } catch (err) {
    res.status(500).json({ success: false, error: 'გამოსვლის შეცდომა' });
  }
});

// 1. Telegram საჯარო შეტყობინება საიტიდან
app.post('/telegram/notify', async (req, res) => {
  try {
    const { event = 'new_booking', vars = {} } = req.body || {};
    const cfg = await getTelegramConfig();
    const ids = extractChatIds(cfg?.chatIds || []);
    if (!cfg || !cfg.enabled || !cfg.botToken || ids.length === 0) {
      return res.json({ success: false, skipped: true, reason: 'Telegram გამორთულია ან არ არის დაკონფიგურირებული' });
    }
    if (cfg.events && cfg.events[event] === false) {
      return res.json({ success: false, skipped: true, reason: 'ეს მოვლენა გამორთულია' });
    }
    const defaultTpl = '💅 <b>ახალი შეკვეთა ეკოNail საიტიდან!</b>\n👤 მომხმარებელი: {name}\n📞 ტელეფონი: {phone}\n📍 უბანი/მისამართი: {district} {address}\n✨ სერვისი: {service}\n📅 თარიღი/დრო: {date} {time}\n📝 შენიშვნა: {note}';
    const text = renderTemplate(cfg.template || defaultTpl, vars);
    const results = await sendTelegramMessage(cfg.botToken.trim(), ids, text);
    return res.json({ success: results.some((r) => r.ok), results });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

// 2. Telegram ადმინის სატესტო შეტყობინება
app.post('/telegram/test', checkApiKey, async (req, res) => {
  try {
    const cfg = await getTelegramConfig();
    const botToken = (req.body?.botToken || cfg?.botToken || '').trim();
    const chatIds = extractChatIds(req.body?.chatIds || cfg?.chatIds || []);
    const text = req.body?.text || '✅ სატესტო შეტყობინება ეკოNail ადმინ-პანელიდან! Telegram ბოტი გამართულად მუშაობს.';
    if (!botToken || !chatIds.length) return res.status(400).json({ success: false, error: 'მიუთითე Bot Token და მინიმუმ 1 Chat ID' });
    const results = await sendTelegramMessage(botToken, chatIds, text);
    return res.json({ success: results.some((r) => r.ok), results });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

// 3. Telegram Chat ID-ის ავტო-პოვნა (getUpdates)
app.post('/telegram/detect-chats', checkApiKey, async (req, res) => {
  try {
    const cfg = await getTelegramConfig();
    const botToken = (req.body?.botToken || cfg?.botToken || '').trim();
    if (!botToken) return res.status(400).json({ success: false, error: 'მიუთითე Bot Token' });
    const resp = await fetchWithRetry(`https://api.telegram.org/bot${botToken}/getUpdates`, {}, 2, 1500);
    const data = await resp.json();
    if (!data.ok) return res.status(400).json({ success: false, error: data.description || 'Telegram შეცდომა' });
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
    return res.json({ success: true, chats: [...seen.values()] });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

// 4. Brevo იმეილ-შეტყობინება მომხმარებლისთვის
app.post('/email/notify', checkApiKey, async (req, res) => {
  try {
    const { to, subject, html, text } = req.body || {};
    if (!to || !subject || (!html && !text)) {
      return res.status(400).json({ success: false, error: 'სავალდებულოა to, subject და html/text' });
    }
    const result = await sendBrevoEmail({ to, subject, html, text });
    return res.json({ success: true, messageId: result.messageId || null });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

// 5. Brevo სატესტო იმეილი
app.post('/email/test', checkApiKey, async (req, res) => {
  try {
    const to = req.body?.to || process.env.BREVO_SENDER_EMAIL || 'sarkmmg@gmail.com';
    const result = await sendBrevoEmail({
      to,
      subject: 'ეკოNail — ტესტ შეტყობინება',
      text: 'ეს არის სატესტო წერილი ეკოNail-ის სერვერიდან. Brevo წარმატებით მუშაობს!'
    });
    return res.json({ success: true, to, messageId: result.messageId || null });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.listen(PORT, () => {
  console.log(`🚀 ეკოNail API გაეშვა პორტზე ${PORT}`);
  connectToWhatsApp();
});