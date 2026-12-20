require('dotenv').config();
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
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;
const API_KEY = (process.env.API_KEY || '').trim();
const AUTH_FOLDER = path.join(__dirname, 'auth_info');
const CACHE_TTL_MS = 14 * 24 * 60 * 60 * 1000; // 14 დღე ქეში
const MIN_REQUEST_GAP_MS = 1500; // ანტი-ბან 1.5 წამიანი ინტერვალი

// Firebase Admin ინიციალიზაცია (თუ FIREBASE_SERVICE_ACCOUNT_JSON მითითებულია)
let db = null;
if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
  try {
    const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
    admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });
    db = admin.firestore();
    console.log('✅ Firebase Firestore დაკავშირებულია (სესია და ქეში დაცულია)');
  } catch (e) {
    console.error('⚠️ FIREBASE_SERVICE_ACCOUNT_JSON პარსინგის შეცდომა:', e.message);
  }
}

let sock = null;
let latestQR = null;
let isConnected = false;
let clearAuthFn = null;
let lastLookupTs = 0;
const memoryCache = new Map(); // phone -> { dataUrl, updatedAt }

// ქართული ნომრების ავტო-ნორმალიზაცია (599123456 -> 995599123456)
function normalizePhone(raw) {
  let digits = String(raw || '').replace(/\D/g, '');
  if (digits.length === 9 && digits.startsWith('5')) {
    digits = '995' + digits;
  } else if (digits.length === 10 && digits.startsWith('05')) {
    digits = '995' + digits.slice(1);
  }
  return digits;
}

// API_KEY დაცვა (იცავს /avatar, /qr და /logout-ს)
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
  if (db) {
    await db.collection('wa_avatar_cache').doc(phone).set(entry);
  }
}

async function downloadAsDataUrl(url) {
  const resp = await fetch(url);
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

      if (qr) {
        latestQR = qr;
        isConnected = false;
        console.log('📲 ახალი QR კოდი მზადაა /qr გვერდზე');
      }

      if (connection === 'open') {
        isConnected = true;
        latestQR = null;
        console.log('✅ WhatsApp წარმატებით დაუკავშირდა!');
      }

      if (connection === 'close') {
        isConnected = false;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
        console.log(`⚠️ კავშირი გაწყდა (${statusCode}). ხელახალი დაკავშირება: ${shouldReconnect}`);

        if (shouldReconnect) {
          setTimeout(connectToWhatsApp, 3000);
        } else {
          if (clearAuthFn) await clearAuthFn();
          setTimeout(connectToWhatsApp, 2000);
        }
      }
    });
  } catch (err) {
    console.error('დაკავშირების შეცდომა:', err);
    setTimeout(connectToWhatsApp, 5000);
  }
}

// 1. Health check
app.get('/', (req, res) => {
  res.json({
    service: 'EkoNails WhatsApp Avatar API',
    status: isConnected ? 'connected' : 'disconnected',
    storage: db ? 'firestore' : 'local'
  });
});

// 2. დაცული QR გვერდი (?key=API_KEY)
app.get('/qr', checkApiKey, async (req, res) => {
  if (isConnected) {
    return res.send('<div style="text-align:center;font-family:sans-serif;margin-top:50px;"><h2 style="color:green;">✅ WhatsApp უკვე დაკავშირებულია!</h2><p>სერვერი მზადაა EkoNails-ისთვის.</p></div>');
  }
  if (!latestQR) {
    return res.send('<meta http-equiv="refresh" content="3"><div style="text-align:center;font-family:sans-serif;margin-top:50px;"><h2>⏳ QR კოდი იტვირთება...</h2><p>გვერდი ავტომატურად განახლდება 3 წამში.</p></div>');
  }
  try {
    const qrImage = await QRCode.toDataURL(latestQR);
    res.send(`<meta http-equiv="refresh" content="20"><div style="text-align:center;font-family:sans-serif;margin-top:40px;"><h2>დაასკანერე სარეზერვო WhatsApp-ით</h2><img src="${qrImage}" style="width:280px;height:280px;border:1px solid #ddd;padding:10px;border-radius:12px;" /><p>WhatsApp ➔ <b>Linked Devices</b> ➔ <b>Link a Device</b></p></div>`);
  } catch (err) {
    res.status(500).send('QR კოდის გენერაციის შეცდომა');
  }
});

// 3. ავატარის ამოღება Base64 ქეშით (/avatar?phone=599123456)
app.get('/avatar', checkApiKey, async (req, res) => {
  const cleanPhone = normalizePhone(req.query.phone);
  const forceRefresh = req.query.refresh === '1';

  if (cleanPhone.length < 9) {
    return res.status(400).json({ success: false, error: 'ტელეფონის ნომერი არასწორია' });
  }

  if (!forceRefresh) {
    const cached = await getCachedAvatar(cleanPhone);
    if (cached) {
      return res.json({
        success: Boolean(cached.dataUrl),
        phone: cleanPhone,
        dataUrl: cached.dataUrl,
        cached: true
      });
    }
  }

  if (!isConnected || !sock) {
    return res.status(503).json({
      success: false,
      error: 'WhatsApp არ არის დაკავშირებული. დაასკანერე QR /qr გვერდზე.'
    });
  }

  await waitRateLimit();
  const jid = `${cleanPhone}@s.whatsapp.net`;

  try {
    const avatarUrl = await sock.profilePictureUrl(jid, 'preview');
    const dataUrl = await downloadAsDataUrl(avatarUrl);
    await saveCachedAvatar(cleanPhone, dataUrl);
    return res.json({ success: true, phone: cleanPhone, dataUrl, cached: false });
  } catch (err) {
    await saveCachedAvatar(cleanPhone, null);
    return res.status(404).json({
      success: false,
      phone: cleanPhone,
      dataUrl: null,
      error: 'ავატარი დამალულია ან ნომერი არ იძებნება'
    });
  }
});

// 4. სესიიდან გამოსვლა
app.post('/logout', checkApiKey, async (req, res) => {
  try {
    if (sock) await sock.logout();
    res.json({ success: true, message: 'სესია გაუქმდა. ახალი QR მალე გამოჩნდება /qr-ზე.' });
  } catch (err) {
    res.status(500).json({ success: false, error: 'გამოსვლის შეცდომა' });
  }
});

app.listen(PORT, () => {
  console.log(`🚀 EkoNails WA Avatar API გაეშვა პორტზე ${PORT}`);
  connectToWhatsApp();
});