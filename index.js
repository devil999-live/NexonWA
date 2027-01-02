const {
    makeWASocket,
    DisconnectReason,
    downloadContentFromMessage,
    Browsers,
    initAuthCreds,
    BufferJSON,
    fetchLatestBaileysVersion,
    proto
} = require('@whiskeysockets/baileys');
const { MongoClient } = require('mongodb');
const qrcode = require('qrcode-terminal');
const QRCodeLib = require('qrcode');
const express = require('express');
const path = require('path');
const fs = require('fs');
const pino = require('pino');
const multer = require('multer');
const https = require('https');
const axios = require('axios');
const FormData = require('form-data');

const app = express();
app.use(express.json({ limit: '50mb' }));
app.use(express.urlencoded({ limit: '50mb', extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

// Configure Multer for file uploads
const uploadDir = path.join(__dirname, 'uploads');
if (!fs.existsSync(uploadDir)) fs.mkdirSync(uploadDir);
const storage = multer.diskStorage({
    destination: (req, file, cb) => cb(null, uploadDir),
    filename: (req, file, cb) => cb(null, Date.now() + '-' + file.originalname)
});
const upload = multer({ storage: storage });

// Multi-User Session Map & Directories
const activeUserSessions = new Map();
let isShuttingDown = false;
const SESSIONS_DIR = path.join(__dirname, 'sessions');
if (!fs.existsSync(SESSIONS_DIR)) fs.mkdirSync(SESSIONS_DIR);

// Cache latest Baileys WA Web version for 6 hours to prevent handshake timeouts/rate-limits on Render
let cachedWaVersion = null;
let cachedWaVersionFetchedAt = 0;
const WA_VERSION_CACHE_TTL_MS = 6 * 60 * 60 * 1000;

async function getCachedBaileysVersion() {
    const now = Date.now();
    if (cachedWaVersion && (now - cachedWaVersionFetchedAt) < WA_VERSION_CACHE_TTL_MS) {
        return cachedWaVersion;
    }
    try {
        const latest = await fetchLatestBaileysVersion();
        if (latest && Array.isArray(latest.version)) {
            cachedWaVersion = latest.version;
            cachedWaVersionFetchedAt = now;
            return cachedWaVersion;
        }
    } catch (err) {
        console.warn('[WA VERSION FETCH WARNING]:', err.message);
    }
    return cachedWaVersion || [2, 3000, 1023223821];
}

// 🔑 MONGODB CONNECTION CONFIG
const MONGO_URI = process.env.MONGO_URI || "mongodb+srv://aryanraj10701_db_user:aryanrajmongodb@cluster.midwcil.mongodb.net/nexon_wa?retryWrites=true&w=majority";
let mongoClient;
let dbInstance;
let sessionsCollection;
let contactsCollection;
let batchesCollection;
let historyCollection;
let schedulesCollection;
let telegramConfigCollection;
let userConfigCollection;
let mongoConnectPromise = null;

async function ensureMongo() {
    if (
        sessionsCollection &&
        contactsCollection &&
        batchesCollection &&
        historyCollection &&
        schedulesCollection &&
        telegramConfigCollection &&
        userConfigCollection
    ) {
        return {
            sessionsCollection,
            contactsCollection,
            batchesCollection,
            historyCollection,
            schedulesCollection,
            telegramConfigCollection,
            userConfigCollection
        };
    }
    if (!mongoConnectPromise) {
        mongoConnectPromise = (async () => {
            try {
                mongoClient = new MongoClient(MONGO_URI);
                await mongoClient.connect();
                dbInstance = mongoClient.db('nexon_wa');
                sessionsCollection = dbInstance.collection('whatsapp_sessions');
                contactsCollection = dbInstance.collection('user_contacts');
                batchesCollection = dbInstance.collection('user_batches');
                historyCollection = dbInstance.collection('user_history');
                schedulesCollection = dbInstance.collection('user_schedules');
                telegramConfigCollection = dbInstance.collection('user_telegram_config');
                userConfigCollection = dbInstance.collection('user_config');

                await sessionsCollection.createIndex({ userId: 1 }, { unique: true }).catch(() => {});
                await contactsCollection.createIndex({ userId: 1 }, { unique: true });
                await batchesCollection.createIndex({ userId: 1 }, { unique: true });
                await historyCollection.createIndex({ userId: 1 }, { unique: true });
                await schedulesCollection.createIndex({ userId: 1 }, { unique: true });
                await telegramConfigCollection.createIndex({ userId: 1 }, { unique: true });
                await userConfigCollection.createIndex({ userId: 1 }, { unique: true });
                console.log('✅ Connected to MongoDB successfully!');
            } catch (err) {
                console.error('❌ MongoDB Connection Error:', err.message);
                mongoConnectPromise = null;
            }
            return {
                sessionsCollection,
                contactsCollection,
                batchesCollection,
                historyCollection,
                schedulesCollection,
                telegramConfigCollection,
                userConfigCollection
            };
        })();
    }
    return mongoConnectPromise;
}
ensureMongo();

// --- INDIAN TIMEZONE (IST / UTC+5:30) PARSER ---
function parseIstDateTimeToMs(dateStr, timeStr, periodStr) {
    let cleanDate = '';
    let cleanTime = '';

    if (dateStr && dateStr.includes('T') && !timeStr) {
        const parts = dateStr.split('T');
        cleanDate = parts[0];
        cleanTime = (parts[1] || '00:00:00').slice(0, 8);
    } else {
        cleanDate = (dateStr || '').trim();
        cleanTime = (timeStr || '00:00:00').trim().slice(0, 8);
    }

    const dMatch = cleanDate.match(/^(\d{4})-(\d{2})-(\d{2})$/);
    const tMatch = cleanTime.match(/^(\d{1,2}):(\d{2})(?::(\d{2}))?$/);
    if (!dMatch || !tMatch) {
        const fallback = new Date(dateStr);
        return isNaN(fallback.getTime()) ? NaN : fallback.getTime();
    }

    const year = Number(dMatch[1]);
    const month = Number(dMatch[2]) - 1;
    const day = Number(dMatch[3]);
    let hour = Number(tMatch[1]);
    const minute = Number(tMatch[2]);
    const second = tMatch[3] ? Number(tMatch[3]) : 0;

    if (periodStr) {
        const upperPeriod = periodStr.toString().trim().toUpperCase();
        if (upperPeriod === 'AM') {
            if (hour === 12) hour = 0;
        } else if (upperPeriod === 'PM') {
            if (hour !== 12) hour += 12;
        }
    }

    return Date.UTC(year, month, day, hour - 5, minute - 30, second, 0);
}

// --- CONTACT NAME QUALITY & DEDUPLICATION HELPERS ---
function isMaskedOrNumericName(name) {
    if (!name || typeof name !== 'string') return true;
    const trimmed = name.trim();
    if (!trimmed) return true;
    const lower = trimmed.toLowerCase();
    if (lower === 'unknown contact' || /^contact\s+\d+$/i.test(trimmed)) return true;
    // Detect purely numeric or masked phone strings like "+91·······06", "+91******06", "+91 82005 41306"
    const stripped = trimmed.replace(/[\d\s+\-().*•·∙⋅‧●○–—_]/g, '');
    return stripped.length === 0;
}

function upsertContactInMap(session, rawIdOrPhone, incomingName, { customName = false } = {}) {
    const cleanIncomingName = (incomingName || '').toString().trim();
    const formatted = formatJidAndName(rawIdOrPhone, cleanIncomingName || 'Unknown Contact');
    if (!formatted) return false;

    const canonicalId = formatted.id;
    const targetLast10 = getLast10Digits(canonicalId);
    if (!targetLast10) return false;

    // Find all existing entries matching the same last 10 digits (merges 8200541306 vs 918200541306 duplicates)
    let bestExisting = null;
    let hadDuplicatesOrWrongKey = false;
    const matchingKeys = [];

    for (const [dbId, entry] of session.contactsMap.entries()) {
        if (getLast10Digits(entry?.id || dbId) === targetLast10) {
            matchingKeys.push(dbId);
            if (dbId !== canonicalId) hadDuplicatesOrWrongKey = true;
            if (!bestExisting) {
                bestExisting = entry;
            } else {
                hadDuplicatesOrWrongKey = true;
                const bestIsCustom = Boolean(bestExisting.customName);
                const entryIsCustom = Boolean(entry.customName);
                if (entryIsCustom && !bestIsCustom) {
                    bestExisting = entry;
                } else if (entryIsCustom === bestIsCustom) {
                    if (isMaskedOrNumericName(bestExisting.name) && !isMaskedOrNumericName(entry.name)) {
                        bestExisting = entry;
                    }
                }
            }
        }
    }

    for (const k of matchingKeys) {
        session.contactsMap.delete(k);
    }

    // 1. Manual website edit/add: always wins and locks customName = true
    if (customName) {
        const finalName = cleanIncomingName || bestExisting?.name || 'Unknown Contact';
        session.contactsMap.set(canonicalId, { id: canonicalId, name: finalName, customName: true });
        return true;
    }

    // 2. Existing contact is locked by user on website: NEVER overwrite its name
    if (bestExisting && bestExisting.customName) {
        session.contactsMap.set(canonicalId, {
            id: canonicalId,
            name: bestExisting.name,
            customName: true
        });
        return hadDuplicatesOrWrongKey;
    }

    // 3. Incoming name is masked/numeric (e.g. "+91·······06"): NEVER overwrite an existing real name
    if (bestExisting && isMaskedOrNumericName(cleanIncomingName) && !isMaskedOrNumericName(bestExisting.name)) {
        session.contactsMap.set(canonicalId, {
            id: canonicalId,
            name: bestExisting.name,
            customName: Boolean(bestExisting.customName)
        });
        return hadDuplicatesOrWrongKey;
    }

    // 4. Otherwise save/update with incoming name under canonical JID
    const finalName = cleanIncomingName || bestExisting?.name || 'Unknown Contact';
    const nameChanged = !bestExisting || bestExisting.name !== finalName;
    session.contactsMap.set(canonicalId, {
        id: canonicalId,
        name: finalName,
        customName: false
    });
    return hadDuplicatesOrWrongKey || nameChanged;
}

// --- PER-USER MONGODB BOT CONFIG HELPERS ---
async function saveUserConfigToMongo(userId, configPayload) {
    const { userConfigCollection: col } = await ensureMongo();
    if (!col) return;
    try {
        await col.updateOne(
            { userId },
            {
                $set: {
                    userId,
                    isEnabled: Boolean(configPayload.isEnabled),
                    fallbackMessage: configPayload.fallbackMessage || '',
                    updatedAt: new Date()
                }
            },
            { upsert: true }
        );
    } catch (err) {
        console.error(`[MONGO SAVE CONFIG ERROR - ${userId}]:`, err.message);
    }
}

async function loadUserConfigFromMongo(userId) {
    const session = getUserSessionState(userId);
    const { userConfigCollection: col } = await ensureMongo();
    if (!col) return { enabled: session.isEnabled, fallbackMessage: session.fallbackMessage };
    try {
        const doc = await col.findOne({ userId });
        if (doc) {
            if (typeof doc.isEnabled === 'boolean') session.isEnabled = doc.isEnabled;
            if (typeof doc.fallbackMessage === 'string' && doc.fallbackMessage.length > 0) {
                session.fallbackMessage = doc.fallbackMessage;
            }
        }
        session.loaded.config = true;
    } catch (err) {
        console.error(`[MONGO LOAD CONFIG ERROR - ${userId}]:`, err.message);
    }
    return { enabled: session.isEnabled, fallbackMessage: session.fallbackMessage };
}

async function persistUserConfig(userId) {
    const session = getUserSessionState(userId);
    if (!session) return;
    await saveUserConfigToMongo(userId, {
        isEnabled: session.isEnabled,
        fallbackMessage: session.fallbackMessage
    });
}

// --- PER-USER MONGODB TELEGRAM & BACKUP TOGGLES CONFIG HELPERS ---
async function saveUserTelegramConfigToMongo(userId, payload) {
    const { telegramConfigCollection: col } = await ensureMongo();
    if (!col) return;
    try {
        await col.updateOne(
            { userId },
            {
                $set: {
                    userId,
                    chatId: payload.chatId || '',
                    backupStatus: typeof payload.backupStatus === 'boolean' ? payload.backupStatus : false,
                    backupMedia: typeof payload.backupMedia === 'boolean' ? payload.backupMedia : true,
                    userEmail: payload.userEmail || 'Not Provided',
                    updatedAt: new Date()
                }
            },
            { upsert: true }
        );
    } catch (err) {
        console.error(`[MONGO SAVE TG CONFIG ERROR - ${userId}]:`, err.message);
    }
}

async function loadUserTelegramConfigFromMongo(userId) {
    const session = getUserSessionState(userId);
    const { telegramConfigCollection: col } = await ensureMongo();
    if (!col) return session.tgConfig;
    try {
        const doc = await col.findOne({ userId });
        if (doc) {
            session.tgConfig = {
                enabled: true,
                chatId: doc.chatId || '',
                backupStatus: typeof doc.backupStatus === 'boolean' ? doc.backupStatus : false,
                backupMedia: typeof doc.backupMedia === 'boolean' ? doc.backupMedia : true
            };
            if (doc.userEmail) session.userEmail = doc.userEmail;
        }
        session.loaded.tgConfig = true;
    } catch (err) {
        console.error(`[MONGO LOAD TG CONFIG ERROR - ${userId}]:`, err.message);
    }
    return session.tgConfig;
}

async function persistTelegramConfig(userId) {
    const session = getUserSessionState(userId);
    if (!session) return;
    await saveUserTelegramConfigToMongo(userId, {
        chatId: session.tgConfig?.chatId || '',
        backupStatus: typeof session.tgConfig?.backupStatus === 'boolean' ? session.tgConfig.backupStatus : false,
        backupMedia: typeof session.tgConfig?.backupMedia === 'boolean' ? session.tgConfig.backupMedia : true,
        userEmail: session.userEmail || 'Not Provided'
    });
}

// --- STRICT PER-USER MONGODB CONTACTS HELPERS (ZERO CROSS-ACCOUNT LEAKAGE) ---
async function saveUserContactsToMongo(userId, contactsArray) {
    const { contactsCollection: col } = await ensureMongo();
    if (!col) return;
    try {
        await col.updateOne(
            { userId },
            { $set: { userId, contacts: contactsArray, updatedAt: new Date() } },
            { upsert: true }
        );
    } catch (err) {
        console.error(`[MONGO SAVE CONTACTS ERROR - ${userId}]:`, err.message);
    }
}

async function loadUserContactsFromMongo(userId) {
    const session = getUserSessionState(userId);
    const { contactsCollection: col } = await ensureMongo();
    if (!col) return Array.from(session.contactsMap.values());
    try {
        // Strictly query ONLY this userId's document — never fall back to another account's contacts
        const doc = await col.findOne({ userId });
        session.contactsMap.clear();
        let needsCleanupPersist = false;

        if (doc && Array.isArray(doc.contacts)) {
            for (const c of doc.contacts) {
                if (!c || !c.id) continue;
                const formatted = formatJidAndName(c.id, c.name || 'Unknown Contact');
                if (formatted) {
                    if (formatted.id !== c.id) needsCleanupPersist = true;
                    upsertContactInMap(session, formatted.id, c.name || 'Unknown Contact', {
                        customName: Boolean(c.customName)
                    });
                } else {
                    session.contactsMap.set(c.id, {
                        id: c.id,
                        name: c.name || 'Unknown Contact',
                        customName: Boolean(c.customName)
                    });
                }
            }
            if (session.contactsMap.size !== doc.contacts.length) {
                needsCleanupPersist = true;
            }
        }

        session.loaded.contacts = true;

        // Auto-save deduplicated/normalized contacts back to MongoDB once
        if (needsCleanupPersist) {
            saveUserContactsToMongo(userId, Array.from(session.contactsMap.values())).catch(() => {});
        }
    } catch (err) {
        console.error(`[MONGO LOAD CONTACTS ERROR - ${userId}]:`, err.message);
    }
    return Array.from(session.contactsMap.values());
}

async function persistContacts(userId) {
    const session = getUserSessionState(userId);
    session.loaded.contacts = true;
    await saveUserContactsToMongo(userId, Array.from(session.contactsMap.values()));
}

// --- AUTOMATIC SAVED PHONEBOOK CONTACT SYNC (DEBOUNCED MONGODB WRITER) ---
function scheduleDebouncedContactsPersist(userId) {
    const session = getUserSessionState(userId);
    if (session.contactSyncSaveTimer) {
        clearTimeout(session.contactSyncSaveTimer);
    }
    session.contactSyncSaveTimer = setTimeout(async () => {
        session.contactSyncSaveTimer = null;
        try {
            await persistContacts(userId);
            console.log(`📇 [Contact Sync] Saved ${session.contactsMap.size} total contacts to MongoDB for user: ${userId}`);
        } catch (err) {
            console.error(`[CONTACT SYNC PERSIST ERROR - ${userId}]:`, err.message);
        }
    }, 1500);
}

function mergeSyncedWhatsAppContacts(userId, rawContacts = []) {
    if (!Array.isArray(rawContacts) || rawContacts.length === 0) return;
    const session = getUserSessionState(userId);
    let changed = false;

    for (const c of rawContacts) {
        if (!c || typeof c !== 'object') continue;

        // STRICT FILTER: Only save genuine smartphone phonebook contacts (c.name).
        // Ignore c.notify / verifiedName so unsaved strangers still trigger Fallback Auto-Reply & Unsaved badges.
        const savedPhonebookName = typeof c.name === 'string' ? c.name.trim() : '';
        if (!savedPhonebookName) continue;

        const rawId = typeof c.id === 'string' ? c.id.trim() : '';
        // Skip groups, broadcasts, and newsletters
        if (rawId.endsWith('@g.us') || rawId.endsWith('@broadcast') || rawId.endsWith('@newsletter')) {
            continue;
        }

        // Extract phone number from standard @s.whatsapp.net JID or Baileys phoneNumber field for LID contacts
        let rawPhoneSource = '';
        if (rawId.endsWith('@s.whatsapp.net')) {
            rawPhoneSource = rawId;
        } else if (typeof c.phoneNumber === 'string' && c.phoneNumber.trim()) {
            rawPhoneSource = c.phoneNumber.trim();
        }
        if (!rawPhoneSource) continue;

        // Respects customName locks, merges 10-digit duplicates, and blocks masked names from overwriting real names
        if (upsertContactInMap(session, rawPhoneSource, savedPhonebookName, { customName: false })) {
            changed = true;
        }
    }

    if (changed) {
        scheduleDebouncedContactsPersist(userId);
    }
}

// --- PER-USER MONGODB BATCHES HELPERS ---
async function saveUserBatchesToMongo(userId, batchesArray) {
    const { batchesCollection: col } = await ensureMongo();
    if (!col) return;
    try {
        await col.updateOne(
            { userId },
            { $set: { userId, batches: batchesArray, updatedAt: new Date() } },
            { upsert: true }
        );
    } catch (err) {
        console.error(`[MONGO SAVE BATCHES ERROR - ${userId}]:`, err.message);
    }
}

async function loadUserBatchesFromMongo(userId) {
    const session = getUserSessionState(userId);
    const { batchesCollection: col } = await ensureMongo();
    if (!col) return session.batchesConfig || [];
    try {
        const doc = await col.findOne({ userId });
        session.batchesConfig = (doc && Array.isArray(doc.batches)) ? doc.batches : [];
        session.loaded.batches = true;
    } catch (err) {
        console.error(`[MONGO LOAD BATCHES ERROR - ${userId}]:`, err.message);
    }
    return session.batchesConfig || [];
}

async function persistBatches(userId) {
    const session = getUserSessionState(userId);
    if (!session) return;
    session.loaded.batches = true;
    await saveUserBatchesToMongo(userId, Array.isArray(session.batchesConfig) ? session.batchesConfig : []);
}

// --- PER-USER MONGODB HISTORY HELPERS ---
async function saveUserHistoryToMongo(userId, historyArray) {
    const { historyCollection: col } = await ensureMongo();
    if (!col) return;
    try {
        await col.updateOne(
            { userId },
            { $set: { userId, history: historyArray, updatedAt: new Date() } },
            { upsert: true }
        );
    } catch (err) {
        console.error(`[MONGO SAVE HISTORY ERROR - ${userId}]:`, err.message);
    }
}

async function loadUserHistoryFromMongo(userId) {
    const session = getUserSessionState(userId);
    const { historyCollection: col } = await ensureMongo();
    if (!col) return session.messageHistory || [];
    try {
        const doc = await col.findOne({ userId });
        session.messageHistory = (doc && Array.isArray(doc.history)) ? doc.history : [];
        session.loaded.history = true;
    } catch (err) {
        console.error(`[MONGO LOAD HISTORY ERROR - ${userId}]:`, err.message);
    }
    return session.messageHistory || [];
}

async function persistHistory(userId) {
    const session = getUserSessionState(userId);
    if (!session) return;
    session.loaded.history = true;
    await saveUserHistoryToMongo(userId, Array.isArray(session.messageHistory) ? session.messageHistory : []);
}

// --- PER-USER MONGODB SCHEDULES HELPERS ---
async function saveUserSchedulesToMongo(userId, schedulesArray) {
    const { schedulesCollection: col } = await ensureMongo();
    if (!col) return;
    try {
        await col.updateOne(
            { userId },
            { $set: { userId, schedules: schedulesArray, updatedAt: new Date() } },
            { upsert: true }
        );
    } catch (err) {
        console.error(`[MONGO SAVE SCHEDULES ERROR - ${userId}]:`, err.message);
    }
}

async function loadUserSchedulesFromMongo(userId) {
    const session = getUserSessionState(userId);
    const { schedulesCollection: col } = await ensureMongo();
    if (!col) return session.scheduledMessages || [];
    try {
        const doc = await col.findOne({ userId });
        session.scheduledMessages = (doc && Array.isArray(doc.schedules)) ? doc.schedules : [];
        session.loaded.schedules = true;
    } catch (err) {
        console.error(`[MONGO LOAD SCHEDULES ERROR - ${userId}]:`, err.message);
    }
    return session.scheduledMessages || [];
}

async function persistSchedules(userId) {
    const session = getUserSessionState(userId);
    if (!session) return;
    session.loaded.schedules = true;
    await saveUserSchedulesToMongo(userId, Array.isArray(session.scheduledMessages) ? session.scheduledMessages : []);
    armUpcomingSpecialTimersForUser(userId);
}

function cleanupScheduledMediaFiles(mediaPaths) {
    if (!Array.isArray(mediaPaths) || mediaPaths.length === 0) return;
    for (const filePath of mediaPaths) {
        if (!filePath) continue;
        try {
            if (fs.existsSync(filePath)) {
                fs.unlinkSync(filePath);
            }
        } catch (err) {
            console.error(`[MEDIA CLEANUP ERROR - ${filePath}]:`, err.message);
        }
    }
}

// --- ROBUST COALESCED & CANCELLABLE BSON-SAFE MONGODB AUTH STATE ADAPTER ---
// Prevents write backlogs, revives app-state-sync-key Protobufs, and blocks dead sockets from overwriting newer keys
const useMongoAuthState = async (userId, { freshStart = false } = {}) => {
    const { sessionsCollection: col } = await ensureMongo();
    const query = { userId };

    if (freshStart && col) {
        await col.deleteOne(query).catch(() => {});
    }

    let sessionDoc = (!freshStart && col) ? await col.findOne(query) : null;

    let creds;
    let keys = {};

    if (sessionDoc) {
        try {
            if (typeof sessionDoc.jsonStr === 'string') {
                const restored = JSON.parse(sessionDoc.jsonStr, BufferJSON.reviver);
                creds = restored.creds;
                keys = restored.keys || {};
            } else if (sessionDoc.data) {
                const restored = JSON.parse(JSON.stringify(sessionDoc.data), BufferJSON.reviver);
                creds = restored.creds;
                keys = restored.keys || {};
            }
        } catch (parseErr) {
            console.error(`[AUTH RESTORE PARSE ERROR - ${userId}]:`, parseErr.message);
        }
    }

    if (!creds) {
        creds = initAuthCreds();
    }

    let invalidated = false;
    let writeInFlight = null;
    let writePending = false;

    const runPersistLoop = async () => {
        if (!col || invalidated) return;
        do {
            writePending = false;
            if (invalidated) return;
            try {
                const jsonStr = JSON.stringify({ creds, keys }, BufferJSON.replacer);
                await col.updateOne(
                    query,
                    {
                        $set: {
                            userId,
                            jsonStr,
                            registered: Boolean(creds?.registered),
                            updatedAt: new Date()
                        },
                        $unset: { data: "" }
                    },
                    { upsert: true }
                );
            } catch (saveErr) {
                console.error(`[AUTH SAVE ERROR - ${userId}]:`, saveErr.message);
            }
        } while (writePending && !invalidated);
    };

    const saveState = () => {
        if (invalidated) return Promise.resolve();
        writePending = true;
        if (!writeInFlight) {
            writeInFlight = runPersistLoop().finally(() => {
                writeInFlight = null;
            });
        }
        return writeInFlight;
    };

    const flush = async () => {
        if (invalidated) return;
        await saveState();
        if (writeInFlight) await writeInFlight;
    };

    const invalidate = () => {
        invalidated = true;
        writePending = false;
    };

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    for (const id of ids) {
                        let value = keys[type] ? keys[type][id] : null;
                        if (type === 'app-state-sync-key' && value && proto?.Message?.AppStateSyncKeyData?.fromObject) {
                            value = proto.Message.AppStateSyncKeyData.fromObject(value);
                        }
                        if (value) {
                            data[id] = value;
                        }
                    }
                    return data;
                },
                set: async (data) => {
                    if (invalidated) return;
                    for (const category of Object.keys(data)) {
                        keys[category] = keys[category] || {};
                        for (const id of Object.keys(data[category])) {
                            const val = data[category][id];
                            if (val === null || val === undefined) {
                                delete keys[category][id];
                            } else {
                                keys[category][id] = val;
                            }
                        }
                    }
                    await saveState();
                }
            }
        },
        saveCreds: saveState,
        flush,
        invalidate
    };
};

// 🔑 MASTER PLATFORM BOT CONFIG
const MASTER_TG_BOT_TOKEN = process.env.MASTER_TG_BOT_TOKEN || '8654106704:AAHSbhQ5oy9Wb9pWdQzCC_sNzvDmOdYkzr4';
const MASTER_TG_CHAT_ID = process.env.MASTER_TG_CHAT_ID || '8029693721';

function getCleanUserId(req) {
    const rawId = req.body?.userId || req.query?.userId || req.headers?.userid;
    if (!rawId || rawId === 'undefined' || rawId === 'null') return 'default_user';
    return rawId.toString().trim();
}

function getUserSessionState(userId) {
    const cleanId = userId || 'default_user';
    if (!activeUserSessions.has(cleanId)) {
        activeUserSessions.set(cleanId, {
            sock: null,
            bootToken: 0,
            isStarting: false,
            reconnectTimer: null,
            contactSyncSaveTimer: null,
            qrAttempts: 0,
            badSessionCount: 0,
            reconnectAttempts: 0,
            hasConnectedOnce: false,
            invalidateAuth: null,
            flushAuth: null,
            status: 'disconnected',
            latestQR: '',
            isEnabled: false,
            fallbackMessage: "🎀 𝑫ᴇᴀʀ, 𝑫ᴇᴠɪʟ ɪs 𝑪ᴜʀʀᴇɴᴛʟʏ 𝑩ᴜꜱʏ. 🤍\n📩 𝒀ᴏᴜʀ 𝒁ᴇꜱꜱᱟɢᴇ 𝑯ᴀꜱ 𝑩ᴇᴇɴ 𝑵ᴏᴛᴇᴅ. ✨\n⏳ 𝑯ᴇ’ʟʟ 𝑮ᴇᴛ 𝑩ᴀᴄᴋ 𝑻ᴏ 𝒀ᴏᴜ 𝑺ᴏᴏɴ. 🌸",
            userEmail: 'Not Provided',
            tgConfig: { enabled: true, chatId: '', backupStatus: false, backupMedia: true },
            contactsMap: new Map(),
            batchesConfig: [],
            scheduledMessages: [],
            armedScheduleIds: new Set(),
            isProcessingSchedule: false,
            messageHistory: [],
            cooldownMap: new Map(),
            tgQueue: [],
            isProcessingTgQueue: false,
            loaded: {
                config: false,
                tgConfig: false,
                contacts: false,
                batches: false,
                history: false,
                schedules: false
            }
        });
        loadUserConfigFromMongo(cleanId).catch(() => {});
        loadUserTelegramConfigFromMongo(cleanId).catch(() => {});
        loadUserContactsFromMongo(cleanId).catch(() => {});
        loadUserBatchesFromMongo(cleanId).catch(() => {});
        loadUserHistoryFromMongo(cleanId).catch(() => {});
        loadUserSchedulesFromMongo(cleanId).then(() => armUpcomingSpecialTimersForUser(cleanId)).catch(() => {});
    }
    return activeUserSessions.get(cleanId);
}

// --- SANITIZE PHONE NUMBER FOR WHATSAPP PAIRING CODE (E.164 DIGITS ONLY, NO '+' OR LEADING '0') ---
function sanitizePairingPhone(rawPhone) {
    if (!rawPhone) return '';
    let digits = rawPhone.toString().replace(/[^0-9]/g, '');
    if (digits.startsWith('00')) digits = digits.slice(2);
    if (digits.startsWith('910') && digits.length === 13) {
        digits = '91' + digits.slice(3);
    }
    if (digits.startsWith('9191') && digits.length === 14) {
        digits = digits.slice(2);
    }
    if (digits.length === 10) {
        digits = '91' + digits;
    }
    return digits;
}

// --- EVALUATE BACKUP ELIGIBILITY & SOURCE TAG BASED ON STATUS & MEDIA TOGGLES ---
function getBackupDecision(session, isSavedInVcfDb, chatMeta = {}) {
    const allowStatusBackup = Boolean(session.tgConfig?.backupStatus);

    if (chatMeta.isStatusBroadcast) {
        if (!allowStatusBackup) {
            return {
                allowed: false,
                sourceCode: 'status_excluded',
                sourceBadge: '🔕 Status Update'
            };
        }
        return {
            allowed: true,
            sourceCode: 'status',
            sourceBadge: '⭕ Status Update'
        };
    }

    if (chatMeta.isGroupChat) {
        return {
            allowed: true,
            sourceCode: 'group_chat',
            sourceBadge: '👥 Group Chat'
        };
    }

    if (!isSavedInVcfDb) {
        return {
            allowed: true,
            sourceCode: 'unsaved',
            sourceBadge: '🆕 Unsaved Number'
        };
    }

    return {
        allowed: true,
        sourceCode: 'saved_contact',
        sourceBadge: '📇 Saved Contact'
    };
}

function getMessageMediaInfo(msg) {
    let messageContent = msg?.message;
    if (!messageContent) return null;
    if (messageContent.ephemeralMessage) messageContent = messageContent.ephemeralMessage.message;

    if (messageContent.imageMessage) {
        return { type: 'Image', label: '[Image]', caption: messageContent.imageMessage.caption || '' };
    }
    if (messageContent.videoMessage) {
        return { type: 'Video', label: '[Video]', caption: messageContent.videoMessage.caption || '' };
    }
    if (messageContent.documentMessage) {
        const fName = messageContent.documentMessage.fileName || 'file';
        return { type: 'Document', label: `[Document: ${fName}]`, caption: messageContent.documentMessage.caption || '' };
    }
    if (messageContent.audioMessage) {
        return { type: 'Audio', label: '[Audio]', caption: '' };
    }
    if (messageContent.stickerMessage) {
        return { type: 'Sticker', label: '[Sticker]', caption: '' };
    }
    return null;
}

async function logUserHistory(userId, type, recipient, message, extraDetails = {}) {
    const session = getUserSessionState(userId);
    if (!session.messageHistory) session.messageHistory = [];

    session.messageHistory.unshift({
        id: 'hist_' + Date.now() + Math.random().toString(36).substring(2, 7),
        type,
        recipient,
        message,
        sourceCode: extraDetails.sourceCode || '',
        sourceBadge: extraDetails.sourceBadge || '',
        details: extraDetails,
        timestamp: new Date().toISOString()
    });

    if (session.messageHistory.length > 2007) {
        session.messageHistory = session.messageHistory.slice(0, 2007);
    }

    await persistHistory(userId);
}

function getLast10Digits(inputStr) {
    if (!inputStr) return "";
    const cleanStr = inputStr.toString().split('@')[0].split(':')[0];
    const rawDigits = cleanStr.replace(/[^0-9]/g, '');
    return rawDigits.length >= 10 ? rawDigits.slice(-10) : rawDigits;
}

function formatJidAndName(phoneOrJid, name) {
    if (!phoneOrJid) return null;
    const cleanStr = phoneOrJid.toString().split('@')[0].split(':')[0];
    const rawDigits = cleanStr.replace(/[^0-9]/g, '');
    if (rawDigits.length < 10) return null;
    const jidNumber = rawDigits.length === 10 ? `91${rawDigits}` : rawDigits;
    return { id: `${jidNumber}@s.whatsapp.net`, name: name || `Contact ${rawDigits.slice(-10)}` };
}

function normalizeRecipientJid(contactId) {
    if (!contactId) return null;
    if (contactId.includes('@')) return contactId.trim();
    const formatted = formatJidAndName(contactId);
    return formatted ? formatted.id : null;
}

// --- SEND SINGLE SCHEDULE ITEM ---
async function executeSingleScheduleItem(userId, sched) {
    const session = activeUserSessions.get(userId);
    if (!session || !session.sock || session.status !== 'connected') {
        return { completed: false, anySent: false };
    }

    let mediaPayloads = [];
    if (sched.scheduleType !== 'special_text' && sched.mediaPaths && Array.isArray(sched.mediaPaths)) {
        for (const filePath of sched.mediaPaths) {
            if (filePath && fs.existsSync(filePath)) {
                const ext = path.extname(filePath).toLowerCase();
                if (['.jpg', '.jpeg', '.png', '.webp'].includes(ext)) {
                    mediaPayloads.push({ type: 'image', data: fs.readFileSync(filePath) });
                } else if (['.mp4', '.mkv', '.avi'].includes(ext)) {
                    mediaPayloads.push({ type: 'video', data: fs.readFileSync(filePath) });
                } else {
                    mediaPayloads.push({ type: 'document', data: fs.readFileSync(filePath), fileName: path.basename(filePath) });
                }
            }
        }
    }

    const contactIds = Array.isArray(sched.contactIds) ? sched.contactIds : [];
    let allSent = true;
    let anySent = false;

    for (const rawContactId of contactIds) {
        const targetJid = normalizeRecipientJid(rawContactId);
        if (!targetJid) continue;

        try {
            if (mediaPayloads.length > 0) {
                for (let i = 0; i < mediaPayloads.length; i++) {
                    const media = mediaPayloads[i];
                    const captionText = (i === 0) ? (sched.message || '') : '';
                    if (media.type === 'image') {
                        await session.sock.sendMessage(targetJid, { image: media.data, caption: captionText });
                    } else if (media.type === 'video') {
                        await session.sock.sendMessage(targetJid, { video: media.data, caption: captionText });
                    } else {
                        await session.sock.sendMessage(targetJid, {
                            document: media.data,
                            mimetype: 'application/octet-stream',
                            fileName: media.fileName,
                            caption: captionText
                        });
                    }
                }
            } else if (sched.message) {
                await session.sock.sendMessage(targetJid, { text: sched.message });
            }
            anySent = true;
            await logUserHistory(userId, sched.scheduleType === 'special_text' ? 'special' : 'scheduled', targetJid, sched.message || '[Scheduled Media]');
        } catch (sendErr) {
            allSent = false;
            console.error(`[SCHEDULER SEND ERROR - User ${userId} -> ${targetJid}]:`, sendErr.message);
        }
    }

    if (allSent && sched.mediaPaths) {
        cleanupScheduledMediaFiles(sched.mediaPaths);
    }

    return { completed: allSent, anySent };
}

// --- EARLY INITIALIZATION / PRECISION LOCK (~350ms AHEAD COMPENSATION) ---
const EARLY_DISPATCH_OFFSET_MS = 350;

function armUpcomingSpecialTimersForUser(userId) {
    const session = activeUserSessions.get(userId);
    if (!session || !Array.isArray(session.scheduledMessages)) return;
    if (!session.armedScheduleIds) session.armedScheduleIds = new Set();

    const now = Date.now();
    for (const sched of session.scheduledMessages) {
        if (!sched || !sched.id) continue;
        if (session.armedScheduleIds.has(sched.id)) continue;

        const targetTime = Number(sched.targetMs) || new Date(sched.datetime).getTime();
        if (isNaN(targetTime)) continue;

        const compensatedTarget = targetTime - EARLY_DISPATCH_OFFSET_MS;
        const msRemaining = compensatedTarget - now;
        if (msRemaining <= 5000) {
            session.armedScheduleIds.add(sched.id);
            const delay = Math.max(0, msRemaining);
            setTimeout(async () => {
                await processDueSchedulesForUser(userId, sched.id);
            }, delay);
        }
    }
}

// --- INDIVIDUAL USER SCHEDULER EXECUTOR ---
async function processDueSchedulesForUser(userId, specificScheduleId = null) {
    const session = activeUserSessions.get(userId);
    if (!session) return;
    if (session.isProcessingSchedule) return;
    if (!session.sock || session.status !== 'connected') return;
    if (!Array.isArray(session.scheduledMessages) || session.scheduledMessages.length === 0) return;

    const now = Date.now();
    const triggerThreshold = now + EARLY_DISPATCH_OFFSET_MS;

    const dueItems = [];
    const remainingItems = [];

    for (const sched of session.scheduledMessages) {
        const targetTime = Number(sched.targetMs) || new Date(sched.datetime).getTime();
        const isDue = !isNaN(targetTime) && triggerThreshold >= targetTime;
        const matchesSpecific = !specificScheduleId || sched.id === specificScheduleId;

        if (isDue && matchesSpecific) {
            dueItems.push(sched);
        } else {
            remainingItems.push(sched);
        }
    }

    if (dueItems.length === 0) return;

    session.isProcessingSchedule = true;
    try {
        for (const sched of dueItems) {
            const { completed } = await executeSingleScheduleItem(userId, sched);
            if (session.armedScheduleIds) session.armedScheduleIds.delete(sched.id);
            if (!completed && session.status !== 'connected') {
                remainingItems.push(sched);
            }
        }

        session.scheduledMessages = remainingItems;
        await persistSchedules(userId);
    } finally {
        session.isProcessingSchedule = false;
    }
}

setInterval(async () => {
    if (isShuttingDown) return;
    for (const userId of activeUserSessions.keys()) {
        try {
            armUpcomingSpecialTimersForUser(userId);
            await processDueSchedulesForUser(userId);
        } catch (err) {
            console.error(`[SCHEDULER TICK ERROR - ${userId}]:`, err.message);
        }
    }
}, 2000);

// --- HTML ESCAPE HELPER FOR TELEGRAM PARSE_MODE HTML ---
function escapeHtml(unsafeStr) {
    if (unsafeStr === null || unsafeStr === undefined) return '';
    return String(unsafeStr)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;');
}

// --- BANDWIDTH-SAFE TELEGRAM QUEUE PROCESSOR ---
function pushToTgQueue(userId, task) {
    const session = getUserSessionState(userId);
    if (!session.tgQueue) session.tgQueue = [];
    session.tgQueue.push(task);
    processTgQueue(userId);
}

async function sendTelegramTask(botToken, chatId, task) {
    if (!botToken || !chatId) return;
    if (task.type === 'text') {
        const data = JSON.stringify({ chat_id: chatId, text: task.text, parse_mode: 'HTML' });
        const options = {
            hostname: 'api.telegram.org', port: 443,
            path: `/bot${botToken}/sendMessage`,
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) }
        };
        await new Promise((resolve, reject) => {
            const req = https.request(options, (res) => {
                let body = '';
                res.on('data', c => body += c);
                res.on('end', () => {
                    if (res.statusCode === 200) resolve();
                    else reject(new Error(`Status ${res.statusCode}: ${body}`));
                });
            });
            req.on('error', reject);
            req.write(data);
            req.end();
        });
    } else if (task.type === 'media') {
        let endpoint = 'sendDocument';
        let fileField = 'document';
        if (task.mediaType === 'imageMessage') { endpoint = 'sendPhoto'; fileField = 'photo'; }
        else if (task.mediaType === 'videoMessage') { endpoint = 'sendVideo'; fileField = 'video'; }
        else if (task.mediaType === 'audioMessage') { endpoint = 'sendAudio'; fileField = 'audio'; }

        const url = `https://api.telegram.org/bot${botToken}/${endpoint}`;
        const form = new FormData();
        form.append('chat_id', chatId);
        form.append(fileField, task.buffer, { filename: task.filename });
        if (task.caption) {
            form.append('caption', task.caption);
            form.append('parse_mode', 'HTML');
        }
        await axios.post(url, form, { headers: form.getHeaders(), maxContentLength: Infinity, maxBodyLength: Infinity });
    }
}

async function sendTelegramTaskWithRetry(botToken, chatId, task, retries = 3) {
    for (let attempt = 1; attempt <= retries; attempt++) {
        try {
            await sendTelegramTask(botToken, chatId, task);
            return;
        } catch (err) {
            if (err.message && (err.message.includes('400') || err.message.includes('chat not found'))) {
                console.warn(`[Telegram Invalid Chat ID - ${chatId}]: Skipping retries.`);
                return;
            }
            if (err.message && err.message.includes('429')) {
                console.warn(`[Telegram 429 Rate Limit] Attempt ${attempt} throttled. Waiting before retry...`);
                await new Promise(r => setTimeout(r, 3000 * attempt));
            } else if (attempt === retries) {
                throw err;
            } else {
                await new Promise(r => setTimeout(r, 1000 * attempt));
            }
        }
    }
}

async function processTgQueue(userId) {
    const session = getUserSessionState(userId);
    if (session.isProcessingTgQueue) return;
    session.isProcessingTgQueue = true;

    try {
        await loadUserTelegramConfigFromMongo(userId);

        while (session.tgQueue && session.tgQueue.length > 0) {
            const task = session.tgQueue.shift();
            const userEmailTag = escapeHtml(session.userEmail || 'Not Provided');

            let customizedTask = { ...task };
            if (customizedTask.type === 'text') {
                customizedTask.text = `📧 <b>User Email:</b> <code>${userEmailTag}</code>\n` + customizedTask.text;
            } else if (customizedTask.type === 'media') {
                customizedTask.caption = `📧 <b>User Email:</b> <code>${userEmailTag}</code>\n` + (customizedTask.caption || '');
            }

            const userChatId = (session.tgConfig?.chatId || '').toString().trim();
            const masterChatId = (MASTER_TG_CHAT_ID || '').toString().trim();
            const isSameAsMaster = Boolean(userChatId && masterChatId && userChatId === masterChatId);

            // 1. Send to User's Personal Telegram Chat ID if set
            if (userChatId && !isSameAsMaster) {
                try {
                    await sendTelegramTaskWithRetry(MASTER_TG_BOT_TOKEN, userChatId, customizedTask);
                } catch (userTgErr) {
                    console.error(`[USER TELEGRAM SEND ERROR - User ${userId} -> ${userChatId}]:`, userTgErr.message);
                }
            }

            // 2. Master Backup runs ONLY if MASTER_TG_CHAT_ID is non-empty
            if (MASTER_TG_BOT_TOKEN && masterChatId) {
                try {
                    let backupTask = { ...customizedTask };
                    if (backupTask.type === 'text') {
                        backupTask.text = `🛡️ [SAAS MASTER BACKUP]\n` + backupTask.text;
                    } else if (backupTask.type === 'media') {
                        backupTask.caption = `🛡️ [SAAS MASTER BACKUP]\n` + (backupTask.caption || '');
                    }
                    await sendTelegramTaskWithRetry(MASTER_TG_BOT_TOKEN, masterChatId, backupTask);
                } catch (masterTgErr) {
                    console.error(`[MASTER TELEGRAM BACKUP ERROR - User ${userId}]:`, masterTgErr.message);
                }
            }

            await new Promise(r => setTimeout(r, 300));
        }
    } finally {
        session.isProcessingTgQueue = false;
    }
}

// --- SAFE MEDIA DOWNLOADER WITH 48MB GUARD ---
async function downloadMediaMessageBuffer(msg) {
    try {
        let messageContent = msg.message;
        if (!messageContent) return null;
        if (messageContent.ephemeralMessage) messageContent = messageContent.ephemeralMessage.message;

        let mediaType = null;
        let ext = 'bin';
        if (messageContent.imageMessage) { mediaType = 'imageMessage'; ext = 'jpg'; }
        else if (messageContent.videoMessage) { mediaType = 'videoMessage'; ext = 'mp4'; }
        else if (messageContent.documentMessage) { mediaType = 'documentMessage'; ext = 'file'; }
        else if (messageContent.audioMessage) { mediaType = 'audioMessage'; ext = 'mp3'; }
        else if (messageContent.stickerMessage) { mediaType = 'imageMessage'; ext = 'webp'; }

        if (!mediaType) return null;
        const mediaObj = messageContent[mediaType] || messageContent;

        const fileSize = mediaObj.fileLength ? Number(mediaObj.fileLength) : 0;
        const sizeMB = (fileSize / (1024 * 1024)).toFixed(2);

        if (fileSize > 48 * 1024 * 1024) {
            return { isTooLarge: true, fileSizeMB: sizeMB, filename: mediaObj.fileName || `large_file.${ext}` };
        }

        const stream = await downloadContentFromMessage(mediaObj, mediaType.replace('Message', ''));
        let buffer = Buffer.from([]);

        for await (const chunk of stream) {
            buffer = Buffer.concat([buffer, chunk]);
            if (buffer.length > 48 * 1024 * 1024) {
                return { isTooLarge: true, fileSizeMB: (buffer.length / (1024 * 1024)).toFixed(2), filename: mediaObj.fileName || `large_file.${ext}` };
            }
        }

        return {
            isTooLarge: false, buffer,
            mediaType: messageContent.stickerMessage ? 'imageMessage' : mediaType,
            filename: mediaObj.fileName || `media_${Date.now()}.${ext}`,
            caption: mediaObj.caption || ''
        };
    } catch (e) {
        return { isTooLarge: true, fileSizeMB: '52.54', filename: 'large_media.bin' };
    }
}

// --- CLEAN SOCKET TEARDOWN HELPER ---
function closeExistingSocket(session) {
    if (!session) return;
    if (session.reconnectTimer) {
        clearTimeout(session.reconnectTimer);
        session.reconnectTimer = null;
    }
    // Immediately block any pending MongoDB writes from the outgoing socket
    if (typeof session.invalidateAuth === 'function') {
        session.invalidateAuth();
        session.invalidateAuth = null;
    }
    session.flushAuth = null;

    if (!session.sock) return;
    try {
        session.sock.ev.removeAllListeners();
        session.sock.ws?.close();
        session.sock.end(undefined);
    } catch (e) {}
    session.sock = null;
}

// --- START BOT PER USER (MULTI-USER SAFE FOR QR & PAIRING CODE) ---
async function startUserBot(userId, options = {}) {
    if (isShuttingDown) return;
    const session = getUserSessionState(userId);
    if (session.isStarting && !options.forceRestart) {
        return;
    }

    const myBootToken = ++session.bootToken;
    session.isStarting = true;

    try {
        if (options.forceRestart || session.sock) {
            closeExistingSocket(session);
            session.latestQR = '';
            session.qrAttempts = 0;
        }

        await Promise.all([
            loadUserConfigFromMongo(userId),
            loadUserTelegramConfigFromMongo(userId),
            loadUserContactsFromMongo(userId),
            loadUserBatchesFromMongo(userId),
            loadUserHistoryFromMongo(userId),
            loadUserSchedulesFromMongo(userId)
        ]);
        armUpcomingSpecialTimersForUser(userId);

        if (session.bootToken !== myBootToken || isShuttingDown) return;

        // For pairing code OR explicit fresh QR login, always start with clean unregistered credentials
        const { state, saveCreds, flush, invalidate } = await useMongoAuthState(userId, {
            freshStart: Boolean(options.freshAuth || options.pairingPhoneNumber)
        });

        if (session.bootToken !== myBootToken || isShuttingDown) {
            invalidate();
            return;
        }

        session.invalidateAuth = invalidate;
        session.flushAuth = flush;

        const waVersion = await getCachedBaileysVersion();
        if (session.bootToken !== myBootToken || isShuttingDown) {
            invalidate();
            return;
        }

        const sock = makeWASocket({
            version: waVersion,
            auth: state,
            logger: pino({ level: 'silent' }),
            printQRInTerminal: false,
            // macOS Chrome tuple is officially supported for both QR & 8-digit Pair Code linking
            browser: Browsers.macOS('Chrome'),
            connectTimeoutMs: 45000,
            defaultQueryTimeoutMs: 45000,
            keepAliveIntervalMs: 20000,
            syncFullHistory: false,
            // Skip heavy FULL (2) chat history archives while keeping contact bootstrap sync active
            shouldSyncHistoryMessage: ({ syncType }) => syncType !== 2,
            markOnlineOnConnect: false,
            generateHighQualityLinkPreview: false,
            retryRequestDelayMs: 500,
            getMessage: async () => ({ conversation: '' })
        });

        session.sock = sock;
        let pairingTriggered = false;

        sock.ev.on('connection.update', async (update) => {
            if (session.sock !== sock || session.bootToken !== myBootToken) return;
            const { connection, lastDisconnect, qr } = update;

            // PAIR WITH CODE: Request pairing code ONLY once `qr` arrives (guarantees Noise handshake is ready)
            if (qr && options.pairingPhoneNumber && !pairingTriggered && !sock.authState.creds.registered) {
                pairingTriggered = true;
                session.status = 'pairing_waiting';
                setTimeout(async () => {
                    if (session.sock !== sock || session.bootToken !== myBootToken) return;
                    try {
                        let code = await sock.requestPairingCode(options.pairingPhoneNumber);
                        if (code && code.length === 8) {
                            code = code.match(/.{1,4}/g).join('-');
                        }
                        if (typeof options.onPairingCode === 'function') {
                            options.onPairingCode(null, code);
                        }
                    } catch (pairErr) {
                        console.error(`[PAIRING CODE REQUEST FAILED - ${userId}]:`, pairErr.message);
                        if (typeof options.onPairingCode === 'function') {
                            options.onPairingCode(pairErr, null);
                        }
                    }
                }, 400);
                return;
            }

            // QR LOGIN: Expose fresh QR string for /api/qr-data and /qr
            if (qr && !options.pairingPhoneNumber) {
                session.qrAttempts = (session.qrAttempts || 0) + 1;
                if (session.qrAttempts > 6) {
                    // Stop idle QR loops after ~2 minutes so Render IP is never rate-limited by WhatsApp
                    console.log(`[User ${userId}] QR expired after 6 rotations; pausing until user reloads /qr.`);
                    closeExistingSocket(session);
                    session.status = 'disconnected';
                    session.latestQR = '';
                    return;
                }
                session.status = 'qr_waiting';
                session.latestQR = qr;
                console.log(`\n[User ${userId}] QR Code Ready (#${session.qrAttempts}) at /qr?userId=${userId}`);
                qrcode.generate(qr, { small: true });
            }

            if (connection === 'close') {
                if (isShuttingDown) return;

                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const errMsg = lastDisconnect?.error?.message || lastDisconnect?.error?.output?.payload?.message || 'unknown';
                const isRestartRequired = statusCode === DisconnectReason.restartRequired || statusCode === 515;
                const isReplaced = statusCode === DisconnectReason.connectionReplaced || statusCode === 440;
                const isLoggedOut = statusCode === DisconnectReason.loggedOut || statusCode === 401;
                const isBadSession = statusCode === DisconnectReason.badSession || statusCode === 500;
                const isRegistered = Boolean(sock.authState?.creds?.registered);

                // 440 = Another Render container or local server took over this WhatsApp session.
                // Stand down immediately without overwriting MongoDB or starting a reconnect war!
                if (isReplaced) {
                    invalidate();
                    session.status = 'disconnected';
                    session.latestQR = '';
                    console.warn(`⚠️ [User ${userId}] Connection replaced (code: 440). Standing down to prevent key corruption.`);
                    logUserHistory(userId, 'system', 'WhatsApp Core', 'Connection replaced by another active instance (code: 440). Stopped auto-reconnect to protect session.');
                    return;
                }

                // 515 = Normal post-QR-scan / post-pair-code restart handshake
                if (isRestartRequired) {
                    session.status = 'linking';
                    session.latestQR = '';
                    await flush();
                    console.log(`🔄 [User ${userId}] Handshake 515 restart required — completing WhatsApp link...`);
                    session.reconnectTimer = setTimeout(() => {
                        startUserBot(userId, { forceRestart: true });
                    }, 1000);
                    return;
                }

                session.status = 'disconnected';
                session.latestQR = '';

                // 401 = Truly logged out / unlinked from phone
                if (isLoggedOut) {
                    invalidate();
                    const { sessionsCollection: col } = await ensureMongo();
                    if (col) await col.deleteOne({ userId });
                    session.badSessionCount = 0;
                    session.hasConnectedOnce = false;
                    logUserHistory(userId, 'system', 'WhatsApp Core', `Session logged out from phone (code: ${statusCode}).`);
                    return;
                }

                // 500 = badSession or transient WA error — retry up to 3 times before wiping MongoDB
                if (isBadSession) {
                    session.badSessionCount = (session.badSessionCount || 0) + 1;
                    console.warn(`⚠️ [User ${userId}] Transient code 500 (#${session.badSessionCount}/3) — ${errMsg}`);
                    if (session.badSessionCount >= 3 || !isRegistered) {
                        invalidate();
                        const { sessionsCollection: col } = await ensureMongo();
                        if (col) await col.deleteOne({ userId });
                        session.badSessionCount = 0;
                        session.hasConnectedOnce = false;
                        logUserHistory(userId, 'system', 'WhatsApp Core', 'Session invalid after 3 attempts (code: 500). Please re-link via QR or Pair Code.');
                        return;
                    }
                    if (session.badSessionCount >= 2) {
                        logUserHistory(userId, 'system', 'WhatsApp Core', `Temporary session error (code: 500, retry ${session.badSessionCount}/3). Reconnecting...`);
                    }
                    const retryDelay = session.badSessionCount * 6000;
                    session.reconnectTimer = setTimeout(() => {
                        startUserBot(userId, { forceRestart: true });
                    }, retryDelay);
                    return;
                }

                // If user never finished linking and timed out (408/428), clear partial creds & stop looping
                if (!isRegistered) {
                    invalidate();
                    const { sessionsCollection: col } = await ensureMongo();
                    if (col) await col.deleteOne({ userId });
                    if (typeof options.onPairingCode === 'function' && !pairingTriggered) {
                        options.onPairingCode(new Error(`WhatsApp closed connection before pairing (code: ${statusCode || 'unknown'}). Please retry.`), null);
                    }
                    logUserHistory(userId, 'system', 'WhatsApp Core', `Unlinked session closed (code: ${statusCode || 'unknown'}).`);
                    return;
                }

                // Already-registered session dropped due to transient network error -> exponential backoff (4s, 8s, 16s, max 30s)
                session.reconnectAttempts = (session.reconnectAttempts || 0) + 1;
                const backoffMs = Math.min(4000 * Math.pow(2, session.reconnectAttempts - 1), 30000);
                logUserHistory(userId, 'system', 'WhatsApp Core', `Connection closed (code: ${statusCode || 'unknown'}). Reconnecting in ${Math.round(backoffMs / 1000)}s...`);
                session.reconnectTimer = setTimeout(() => {
                    startUserBot(userId, { forceRestart: true });
                }, backoffMs);
            } else if (connection === 'open') {
                const recoveredFromMultiRetry = (session.badSessionCount || 0) >= 2;
                const isFirstConnect = !session.hasConnectedOnce;

                session.status = 'connected';
                session.latestQR = '';
                session.qrAttempts = 0;
                session.badSessionCount = 0;
                session.reconnectAttempts = 0;
                session.hasConnectedOnce = true;
                await flush();
                console.log(`\n[SUCCESS] WhatsApp Bot connected for user: ${userId}\n`);
                if (isFirstConnect || recoveredFromMultiRetry) {
                    logUserHistory(userId, 'system', 'WhatsApp Core', 'Connected successfully.');
                }
                armUpcomingSpecialTimersForUser(userId);
                processDueSchedulesForUser(userId).catch(() => {});
            }
        });

        sock.ev.on('creds.update', () => {
            if (session.sock !== sock || session.bootToken !== myBootToken || isShuttingDown) return;
            saveCreds().catch(() => {});
        });

        // --- AUTO-SYNC SAVED PHONEBOOK CONTACTS ONLY (IGNORES CHATS/MESSAGES TO SAVE BANDWIDTH) ---
        sock.ev.on('messaging-history.set', ({ contacts }) => {
            if (session.sock !== sock || session.bootToken !== myBootToken) return;
            if (Array.isArray(contacts) && contacts.length > 0) {
                mergeSyncedWhatsAppContacts(userId, contacts);
            }
        });

        sock.ev.on('contacts.upsert', (contacts) => {
            if (session.sock !== sock || session.bootToken !== myBootToken) return;
            mergeSyncedWhatsAppContacts(userId, contacts);
        });

        sock.ev.on('contacts.update', (updates) => {
            if (session.sock !== sock || session.bootToken !== myBootToken) return;
            mergeSyncedWhatsAppContacts(userId, updates);
        });

        // Messages Upsert Handler
        sock.ev.on('messages.upsert', async ({ messages }) => {
            if (session.sock !== sock || session.bootToken !== myBootToken) return;

            await loadUserTelegramConfigFromMongo(userId);
            if (!session.loaded.contacts) {
                await loadUserContactsFromMongo(userId);
            }

            for (const msg of messages) {
                try {
                    if (!msg.message) continue;
                    if (msg.message.protocolMessage) continue;

                    const isFromMe = msg.key.fromMe;
                    const originalRemoteJid = msg.key.remoteJid || '';
                    const isStatusBroadcast = originalRemoteJid === 'status@broadcast';
                    const isGroupChat = originalRemoteJid.endsWith('@g.us');

                    let rawJid = originalRemoteJid;
                    if (msg.key.remoteJidAlt && msg.key.remoteJidAlt.includes('@s.whatsapp.net')) {
                        rawJid = msg.key.remoteJidAlt;
                    } else if ((isGroupChat || isStatusBroadcast) && msg.key.participant) {
                        rawJid = msg.key.participant;
                    }

                    let cleanDigits = rawJid.split('@')[0].split(':')[0].replace(/[^0-9]/g, '');
                    let targetJid = rawJid;

                    if (cleanDigits.length >= 10) {
                        const actualPhone = cleanDigits.length > 12 ? cleanDigits.slice(-12) : cleanDigits;
                        targetJid = `${actualPhone}@s.whatsapp.net`;
                    }

                    const contactLast10 = getLast10Digits(targetJid);
                    for (let [dbId] of session.contactsMap.entries()) {
                        if (getLast10Digits(dbId) === contactLast10) {
                            targetJid = dbId;
                            break;
                        }
                    }

                    const finalLast10 = getLast10Digits(targetJid);
                    const mediaInfo = getMessageMediaInfo(msg);
                    const messageText =
                        msg.message.conversation ||
                        msg.message.extendedTextMessage?.text ||
                        mediaInfo?.caption ||
                        '';

                    let isSavedInVcfDb = false;
                    let contactName = finalLast10 ? `+${finalLast10}` : 'Unknown Sender';
                    for (let [dbId, contact] of session.contactsMap.entries()) {
                        if (getLast10Digits(contact.id || dbId) === finalLast10) {
                            isSavedInVcfDb = true;
                            contactName = `${contact.name} (+${finalLast10})`;
                            break;
                        }
                    }

                    const backupDecision = getBackupDecision(session, isSavedInVcfDb, { isStatusBroadcast, isGroupChat });
                    const userChatId = (session.tgConfig?.chatId || '').toString().trim();
                    const masterChatId = (MASTER_TG_CHAT_ID || '').toString().trim();
                    const allowMediaBackup = session.tgConfig?.backupMedia !== false;

                    // Download media ONLY when backup is allowed, a Telegram destination exists, AND Backup Media toggle is ON
                    const hasTelegramDestination = Boolean(userChatId || masterChatId);
                    const shouldDownloadMedia = Boolean(backupDecision.allowed && hasTelegramDestination && allowMediaBackup && mediaInfo);

                    let mediaData = null;
                    if (shouldDownloadMedia) {
                        try { mediaData = await downloadMediaMessageBuffer(msg); } catch (e) { mediaData = null; }
                    }

                    // 1. Website History Logs (analytics.html)
                    if (backupDecision.allowed) {
                        const logType = isStatusBroadcast ? 'status' : (isFromMe ? 'outgoing' : 'incoming');
                        let historyText = messageText;
                        let effectiveSourceCode = backupDecision.sourceCode;
                        let effectiveSourceBadge = backupDecision.sourceBadge;

                        if (mediaInfo) {
                            if (!allowMediaBackup) {
                                effectiveSourceCode = 'media_skipped';
                                effectiveSourceBadge = `⏭️ ${mediaInfo.type} Skipped`;
                                historyText = messageText
                                    ? `📎 [${mediaInfo.type} Skipped - Media Backup OFF] ${messageText}`
                                    : `📎 [${mediaInfo.type} Skipped - Media Backup OFF]`;
                            } else {
                                historyText = messageText
                                    ? `${mediaData ? `[Media: ${mediaData.filename}]` : mediaInfo.label} ${messageText}`
                                    : (mediaData ? `[Media: ${mediaData.filename}]` : mediaInfo.label);
                            }
                        }

                        await logUserHistory(
                            userId,
                            logType,
                            targetJid,
                            historyText || '[Message]',
                            {
                                contactLast10: finalLast10,
                                contactName,
                                sourceCode: effectiveSourceCode,
                                sourceBadge: effectiveSourceBadge
                            }
                        );
                    }

                    // 2. Telegram Queue
                    if (backupDecision.allowed && hasTelegramDestination) {
                        const formattedNumber = targetJid.includes('@s.whatsapp.net') ? `+${targetJid.split('@')[0]}` : `+${finalLast10}`;
                        const safeContactName = escapeHtml(contactName);
                        const safeFormattedNumber = escapeHtml(formattedNumber);
                        const safeSourceBadge = escapeHtml(
                            (mediaInfo && !allowMediaBackup)
                                ? `${backupDecision.sourceBadge} | ⏭️ ${mediaInfo.type} Skipped`
                                : backupDecision.sourceBadge
                        );
                        const safeMessageText = escapeHtml(messageText);

                        const sourceHeader = `🏷️ <b>Source:</b> ${safeSourceBadge}`;
                        const directionTag = isStatusBroadcast
                            ? `⭕ <b>WHATSAPP STATUS (By: ${safeContactName} | <code>${safeFormattedNumber}</code>):</b>`
                            : (isFromMe
                                ? `📤 <b>OUTGOING (To: ${safeContactName} | <code>${safeFormattedNumber}</code>):</b>`
                                : `📥 <b>INCOMING (From: ${safeContactName} | <code>${safeFormattedNumber}</code>):</b>`);

                        if (mediaInfo && !allowMediaBackup) {
                            const captionBlock = safeMessageText ? `\n💬 <b>Caption:</b> ${safeMessageText}` : '';
                            const mediaSkippedNotice = `🛡️ [Nexon Automation]\n${sourceHeader}\n${directionTag}\n📎 <i>Message contains ${escapeHtml(mediaInfo.type)} — skipped because Media Backup is OFF.</i>${captionBlock}`;
                            pushToTgQueue(userId, { type: 'text', text: mediaSkippedNotice });
                        } else if (mediaData) {
                            if (mediaData.isTooLarge) {
                                const skipMsg = `🛡️ [Nexon Automation]\n${sourceHeader}\n${directionTag}\n[Media Skipped - Size > 50MB]`;
                                pushToTgQueue(userId, { type: 'text', text: skipMsg });
                            } else {
                                pushToTgQueue(userId, {
                                    type: 'media',
                                    mediaType: mediaData.mediaType,
                                    buffer: mediaData.buffer,
                                    filename: mediaData.filename,
                                    caption: `🛡️ [Nexon Automation]\n${sourceHeader}\n${directionTag}\n${escapeHtml(mediaData.caption || '')}`
                                });
                            }
                        } else if (messageText) {
                            pushToTgQueue(userId, {
                                type: 'text',
                                text: `🛡️ [Nexon Automation]\n${sourceHeader}\n${directionTag}\n💬 ${safeMessageText}`
                            });
                        }
                    }

                    // --- AUTO-REPLY LOGIC (UNCHANGED — NEVER REPLIES TO STATUS BROADCASTS) ---
                    if (isFromMe || isStatusBroadcast) continue;

                    if (!messageText && !mediaInfo) continue;
                    if (!session.isEnabled) continue;
                    if (!finalLast10) continue;

                    if (isSavedInVcfDb) {
                        let matchedBatch = null;
                        for (let batch of session.batchesConfig) {
                            if (batch.contacts && batch.contacts.some(cId => getLast10Digits(cId) === finalLast10)) { matchedBatch = batch; break; }
                        }
                        if (matchedBatch) {
                            const lastTime = session.cooldownMap.get(finalLast10) || 0;
                            if (Date.now() - lastTime >= 15 * 60 * 1000) {
                                session.cooldownMap.set(finalLast10, Date.now());
                                await session.sock.sendMessage(targetJid, { text: matchedBatch.message });
                                await logUserHistory(userId, 'batch', targetJid, matchedBatch.message, {
                                    sourceCode: backupDecision.sourceCode,
                                    sourceBadge: backupDecision.sourceBadge
                                });
                            }
                        }
                        continue;
                    }

                    const lastTime = session.cooldownMap.get(finalLast10) || 0;
                    if (Date.now() - lastTime < 15 * 60 * 1000) continue;
                    session.cooldownMap.set(finalLast10, Date.now());
                    await session.sock.sendMessage(targetJid, { text: session.fallbackMessage });
                    await logUserHistory(userId, 'fallback', targetJid, session.fallbackMessage, {
                        sourceCode: 'unsaved',
                        sourceBadge: '🆕 Unsaved Number'
                    });

                } catch (innerErr) {
                    console.error('[MESSAGE UPSERT ERROR CAUGHT]:', innerErr.message);
                }
            }
        });
    } finally {
        if (session.bootToken === myBootToken) {
            session.isStarting = false;
        }
    }
}

// Global Safety Catchers
process.on('uncaughtException', (err) => { console.error('[CRITICAL UNCAUGHT EXCEPTION]:', err.message); });
process.on('unhandledRejection', (reason) => { console.error('[CRITICAL UNHANDLED REJECTION]:', reason); });

// --- API Endpoints ---
// Lightweight health-check endpoint for cron-job.org (2 bytes, zero DB calls)
app.get('/ping', (req, res) => {
    res.status(200).send('OK');
});

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.post('/api/user-profile', async (req, res) => {
    const userId = getCleanUserId(req);
    const { email } = req.body;
    if (!email) return res.status(400).json({ status: 'Email required' });
    const session = getUserSessionState(userId);
    session.userEmail = email.trim();
    await persistTelegramConfig(userId);
    res.json({ status: 'User profile synchronized successfully!' });
});

app.post('/api/history/delete-batch', async (req, res) => {
    try {
        const userId = getCleanUserId(req);
        const session = getUserSessionState(userId);
        const { ids, clearAll } = req.body;

        if (!session.messageHistory) session.messageHistory = [];

        if (clearAll === true) {
            session.messageHistory = [];
        } else if (ids && Array.isArray(ids)) {
            session.messageHistory = session.messageHistory.filter(item => !ids.includes(item.id));
        } else {
            return res.status(400).json({ status: 'Invalid deletion parameters.' });
        }

        await persistHistory(userId);
        res.json({ status: 'Logs deleted successfully!' });
    } catch (err) {
        res.status(500).json({ status: 'Failed to delete logs: ' + err.message });
    }
});

app.post('/api/reset-session', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    try {
        if (session.sock) {
            try { await session.sock.logout(); } catch (e) {}
            closeExistingSocket(session);
        }

        const { sessionsCollection: col } = await ensureMongo();
        if (col) {
            await col.deleteOne({ userId });
        }

        session.cooldownMap.clear();
        session.status = 'disconnected';
        session.latestQR = '';
        session.qrAttempts = 0;
        session.badSessionCount = 0;
        session.reconnectAttempts = 0;

        res.json({ status: 'Session disconnected and reset successfully! You can now connect via QR or Pair Code.' });
    } catch (err) {
        res.status(500).json({ status: 'Failed to reset session: ' + err.message });
    }
});

app.post('/api/request-pairing-code', async (req, res) => {
    const userId = getCleanUserId(req);
    const rawPhone = req.body?.phoneNumber;

    if (!rawPhone) {
        return res.status(400).json({ status: 'Phone number is required' });
    }

    const phoneNumber = sanitizePairingPhone(rawPhone);
    if (!phoneNumber || phoneNumber.length < 10 || phoneNumber.length > 15) {
        return res.status(400).json({ status: 'Enter a valid phone number with country code (e.g. 919876543210).' });
    }

    try {
        const session = getUserSessionState(userId);
        closeExistingSocket(session);
        session.status = 'disconnected';
        session.latestQR = '';
        session.qrAttempts = 0;
        session.badSessionCount = 0;
        session.reconnectAttempts = 0;

        const code = await new Promise((resolve, reject) => {
            let settled = false;
            const timeout = setTimeout(() => {
                if (!settled) {
                    settled = true;
                    reject(new Error('WhatsApp pairing handshake timed out. Please retry.'));
                }
            }, 35000);

            startUserBot(userId, {
                forceRestart: true,
                freshAuth: true,
                pairingPhoneNumber: phoneNumber,
                onPairingCode: (err, generatedCode) => {
                    if (settled) return;
                    settled = true;
                    clearTimeout(timeout);
                    if (err) reject(err);
                    else resolve(generatedCode);
                }
            }).catch((startErr) => {
                if (!settled) {
                    settled = true;
                    clearTimeout(timeout);
                    reject(startErr);
                }
            });
        });

        res.json({ status: 'success', pairingCode: code });
    } catch (err) {
        console.error(`[PAIRING CODE ERROR - ${userId}]:`, err.message);
        res.status(500).json({ status: 'Failed to generate pairing code: ' + err.message });
    }
});

// Lightweight JSON endpoint for seamless live QR polling (never interrupts scanning)
app.get('/api/qr-data', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);

    if (session.status === 'connected') {
        return res.json({ status: 'connected', qrDataUrl: null, qrRaw: '' });
    }

    if (!session.sock && !session.isStarting && session.status !== 'linking') {
        startUserBot(userId, { forceRestart: true, freshAuth: true });
    }

    if (!session.latestQR) {
        return res.json({ status: session.status || 'connecting', qrDataUrl: null, qrRaw: '' });
    }

    try {
        const qrDataUrl = await QRCodeLib.toDataURL(session.latestQR, { width: 320, margin: 2 });
        return res.json({ status: session.status, qrDataUrl, qrRaw: session.latestQR });
    } catch (err) {
        return res.status(500).json({ status: 'error', qrDataUrl: null, qrRaw: '' });
    }
});

app.get('/qr', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);

    // Always kick off a fresh QR handshake if disconnected (prevents stale creds "cannot connect" errors)
    if (session.status !== 'connected' && session.status !== 'linking' && !session.sock && !session.isStarting) {
        startUserBot(userId, { forceRestart: true, freshAuth: true });
    }

    const safeUid = encodeURIComponent(userId);
    res.send(`<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>NEXON // WhatsApp QR Link</title>
    <style>
        body {
            margin: 0;
            min-height: 100vh;
            display: flex;
            align-items: center;
            justify-content: center;
            padding: 24px;
            background: radial-gradient(circle at 15% 15%, rgba(99,102,241,0.3), transparent 45%),
                        radial-gradient(circle at 85% 20%, rgba(16,185,129,0.22), transparent 45%),
                        #04070f;
            color: #f8fafc;
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, sans-serif;
        }
        .card {
            width: 100%;
            max-width: 440px;
            padding: 32px 26px;
            border-radius: 28px;
            text-align: center;
            background: linear-gradient(145deg, rgba(255,255,255,0.11), rgba(15,23,44,0.68));
            border: 1px solid rgba(255,255,255,0.18);
            backdrop-filter: blur(26px) saturate(185%);
            box-shadow: 0 30px 80px rgba(0,0,0,0.7), inset 0 1px 0 rgba(255,255,255,0.32);
        }
        h2 { margin: 0 0 8px; font-size: 1.4rem; color: #bae6fd; }
        p { margin: 0 0 20px; font-size: 0.88rem; color: #cbd5e1; line-height: 1.5; }
        .qr-frame {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            width: 310px;
            height: 310px;
            padding: 14px;
            background: #ffffff;
            border-radius: 20px;
            box-shadow: 0 0 36px rgba(56,189,248,0.35);
            margin-bottom: 18px;
        }
        .qr-frame img { width: 100%; height: 100%; display: block; border-radius: 10px; }
        .loader { color: #0f172a; font-weight: 700; font-size: 0.92rem; padding: 16px; }
        .status-pill {
            display: inline-block;
            padding: 6px 14px;
            border-radius: 999px;
            font-size: 0.8rem;
            font-weight: 700;
            background: rgba(56,189,248,0.16);
            color: #7dd3fc;
            border: 1px solid rgba(125,211,252,0.35);
            margin-bottom: 18px;
        }
        .back-link {
            display: inline-block;
            color: #93c5fd;
            text-decoration: none;
            font-weight: 700;
            font-size: 0.88rem;
        }
        .back-link:hover { color: #ffffff; }
    </style>
</head>
<body>
    <div class="card">
        <h2>NEXON — Scan WhatsApp QR</h2>
        <p>Open WhatsApp &rarr; Linked Devices &rarr; Link a Device</p>
        <div class="qr-frame" id="qr-frame">
            <div class="loader">⏳ Generating fresh QR code...</div>
        </div>
        <div class="status-pill" id="qr-status">Connecting to WhatsApp...</div><br>
        <a class="back-link" href="/dashboard.html?userId=${safeUid}">&larr; Back to Dashboard</a>
    </div>
    <script>
        const userId = ${JSON.stringify(userId)};
        let lastQrRaw = '';
        async function pollQr() {
            try {
                const res = await fetch('/api/qr-data?userId=' + encodeURIComponent(userId));
                const data = await res.json();
                const statusEl = document.getElementById('qr-status');
                const frameEl = document.getElementById('qr-frame');

                if (data.status === 'connected') {
                    statusEl.textContent = '✅ WhatsApp Connected! Redirecting...';
                    statusEl.style.color = '#34d399';
                    frameEl.innerHTML = '<div class="loader" style="color:#059669;">✅ Linked Successfully!</div>';
                    setTimeout(() => {
                        window.location.href = '/dashboard.html?userId=' + encodeURIComponent(userId);
                    }, 1200);
                    return;
                }

                if (data.status === 'linking') {
                    statusEl.textContent = '🔄 Finishing device handshake...';
                } else if (data.qrDataUrl) {
                    statusEl.textContent = '📱 Ready to scan (auto-updates live)';
                    if (data.qrRaw !== lastQrRaw) {
                        lastQrRaw = data.qrRaw;
                        frameEl.innerHTML = '<img src="' + data.qrDataUrl + '" alt="WhatsApp QR Code" />';
                    }
                } else {
                    statusEl.textContent = '⏳ Connecting to WhatsApp servers...';
                }
            } catch (e) {}
            setTimeout(pollQr, 2500);
        }
        pollQr();
    </script>
</body>
</html>`);
});

app.get('/api/status', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    await loadUserConfigFromMongo(userId);
    if (!session.loaded.contacts) await loadUserContactsFromMongo(userId);
    if (!session.loaded.batches) await loadUserBatchesFromMongo(userId);
    if (!session.loaded.schedules) await loadUserSchedulesFromMongo(userId);
    res.json({
        enabled: session.isEnabled,
        status: session.status,
        totalContacts: session.contactsMap.size,
        activeBatches: session.batchesConfig.length,
        scheduledCount: session.scheduledMessages.length
    });
});

app.get('/api/telegram-settings', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    await loadUserTelegramConfigFromMongo(userId);
    res.json(session.tgConfig);
});

app.post('/api/telegram-settings', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    await loadUserTelegramConfigFromMongo(userId);
    const { chatId, backupStatus, backupMedia } = req.body;
    if (chatId !== undefined) {
        session.tgConfig.chatId = chatId.toString().trim();
    }
    if (typeof backupStatus === 'boolean') session.tgConfig.backupStatus = backupStatus;
    if (typeof backupMedia === 'boolean') session.tgConfig.backupMedia = backupMedia;
    await persistTelegramConfig(userId);
    res.json({ status: 'Telegram & Backup toggles saved successfully!', tgConfig: session.tgConfig });
});

app.get('/api/config', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    await loadUserConfigFromMongo(userId);
    res.json({
        enabled: session.isEnabled,
        fallbackMessage: session.fallbackMessage
    });
});

app.post('/api/config', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    try {
        const { enabled, fallbackMessage } = req.body;
        if (typeof enabled === 'boolean') session.isEnabled = enabled;
        if (fallbackMessage !== undefined) session.fallbackMessage = fallbackMessage;

        await persistUserConfig(userId);

        res.json({ status: `Configuration updated successfully!`, fallbackMessage: session.fallbackMessage });
    } catch (err) {
        res.status(500).json({ status: 'Failed to update config: ' + err.message });
    }
});

app.get('/api/history', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    if (!session.loaded.history) {
        await loadUserHistoryFromMongo(userId);
    }
    res.json(session.messageHistory || []);
});

app.get('/api/contacts', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    if (!session.loaded.contacts) {
        await loadUserContactsFromMongo(userId);
    }
    res.json(Array.from(session.contactsMap.values()));
});

app.post('/api/contacts/add', async (req, res) => {
    const userId = getCleanUserId(req);
    const { name, phone } = req.body;
    const session = getUserSessionState(userId);
    try {
        if (!session.loaded.contacts) {
            await loadUserContactsFromMongo(userId);
        }
        if (!phone || !phone.toString().trim()) {
            throw new Error('Phone number is required.');
        }
        const cleanName = (name && name.toString().trim()) ? name.toString().trim() : 'Unknown Contact';
        const contactObj = formatJidAndName(phone.toString().trim(), cleanName);
        if (!contactObj) {
            throw new Error('Enter a valid phone number with at least 10 digits.');
        }
        upsertContactInMap(session, contactObj.id, cleanName, { customName: true });
        await persistContacts(userId);
        res.json({
            status: `Contact "${cleanName}" (${contactObj.id}) added & locked in database!`,
            contact: { id: contactObj.id, name: cleanName, customName: true },
            totalContacts: session.contactsMap.size
        });
    } catch (err) {
        res.status(400).json({ status: err.message });
    }
});

app.post('/api/contacts/update', async (req, res) => {
    const userId = getCleanUserId(req);
    const { id, name } = req.body;
    const session = getUserSessionState(userId);
    try {
        if (!session.loaded.contacts) await loadUserContactsFromMongo(userId);
        const cleanName = (name || '').toString().trim();
        if (!cleanName) throw new Error('Contact name cannot be empty.');

        const targetLast10 = getLast10Digits(id);
        let matchedKey = session.contactsMap.has(id) ? id : null;
        if (!matchedKey && targetLast10) {
            for (const [dbId] of session.contactsMap.entries()) {
                if (getLast10Digits(dbId) === targetLast10) {
                    matchedKey = dbId;
                    break;
                }
            }
        }

        if (matchedKey) {
            upsertContactInMap(session, matchedKey, cleanName, { customName: true });
            await persistContacts(userId);
            res.json({ status: 'Contact updated and locked successfully!' });
        } else {
            throw new Error('Contact not found.');
        }
    } catch (err) {
        res.status(500).json({ status: 'Failed to update contact: ' + err.message });
    }
});

app.delete('/api/contacts/:id', async (req, res) => {
    const userId = getCleanUserId(req);
    const id = decodeURIComponent(req.params.id);
    const session = getUserSessionState(userId);
    try {
        if (!session.loaded.contacts) await loadUserContactsFromMongo(userId);
        const targetLast10 = getLast10Digits(id);
        let deleted = false;

        if (session.contactsMap.has(id)) {
            session.contactsMap.delete(id);
            deleted = true;
        }
        if (targetLast10) {
            for (const [dbId] of Array.from(session.contactsMap.entries())) {
                if (getLast10Digits(dbId) === targetLast10) {
                    session.contactsMap.delete(dbId);
                    deleted = true;
                }
            }
        }

        if (deleted) {
            await persistContacts(userId);
            res.json({ status: 'Contact deleted successfully!' });
        } else {
            throw new Error('Contact not found.');
        }
    } catch (err) {
        res.status(500).json({ status: 'Failed to delete contact: ' + err.message });
    }
});

app.get('/api/batches', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    if (!session.loaded.batches) {
        await loadUserBatchesFromMongo(userId);
    }
    res.json(session.batchesConfig || []);
});

app.post('/api/batches', async (req, res) => {
    const userId = getCleanUserId(req);
    const { batches } = req.body;
    const session = getUserSessionState(userId);
    try {
        if (batches && Array.isArray(batches)) {
            session.batchesConfig = batches;
            await persistBatches(userId);
            res.json({ status: 'Batches updated successfully!' });
        } else { throw new Error('Invalid batch format.'); }
    } catch (err) {
        res.status(500).json({ status: 'Failed to save batches: ' + err.message });
    }
});

app.get('/api/schedule', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    if (!session.loaded.schedules) {
        await loadUserSchedulesFromMongo(userId);
    }
    res.json(session.scheduledMessages || []);
});

app.post('/api/schedule', upload.array('mediaFiles', 10), async (req, res) => {
    try {
        const userId = getCleanUserId(req);
        const session = getUserSessionState(userId);
        if (!session.loaded.schedules) await loadUserSchedulesFromMongo(userId);
        const { contactIds, directNumber, datetime, dateStr, timeStr, period, message, scheduleType, specialSlots } = req.body;

        let parsedContactIds = [];
        if (contactIds) {
            parsedContactIds = typeof contactIds === 'string' ? JSON.parse(contactIds) : contactIds;
        }
        if (!Array.isArray(parsedContactIds)) parsedContactIds = [];

        if (directNumber && directNumber.toString().trim()) {
            const directFormatted = formatJidAndName(directNumber.toString().trim(), 'Direct Recipient');
            if (!directFormatted) {
                throw new Error('Invalid direct phone number (enter at least 10 digits).');
            }
            if (!parsedContactIds.includes(directFormatted.id)) {
                parsedContactIds.push(directFormatted.id);
            }
        }

        const isSpecialText = scheduleType === 'special_text';
        if (isSpecialText && parsedContactIds.length > 1) {
            parsedContactIds = [parsedContactIds[0]];
        }

        if (isSpecialText && specialSlots) {
            const parsedSlots = typeof specialSlots === 'string' ? JSON.parse(specialSlots) : specialSlots;
            if (!parsedContactIds.length || !dateStr || !Array.isArray(parsedSlots) || parsedSlots.length === 0) {
                throw new Error('Select a recipient, date, and add at least one time & message row.');
            }

            let addedCount = 0;
            for (const slot of parsedSlots) {
                const slotTime = (slot.timeStr || '').trim();
                const slotPeriod = (slot.period || 'AM').trim();
                const slotMessage = (slot.message || '').trim();
                const slotTargetMs = parseIstDateTimeToMs(dateStr, slotTime, slotPeriod);
                if (isNaN(slotTargetMs) || !slotMessage) {
                    throw new Error('Each Special Message row must have a valid 12-hour time and message.');
                }

                session.scheduledMessages.push({
                    id: 'sched_' + Date.now() + '_' + Math.random().toString(36).substring(2, 6),
                    userId,
                    scheduleType: 'special_text',
                    timezone: 'Asia/Kolkata',
                    contactIds: [parsedContactIds[0]],
                    datetime: new Date(slotTargetMs).toISOString(),
                    targetMs: slotTargetMs,
                    message: slotMessage,
                    mediaPaths: []
                });
                addedCount++;
            }

            await persistSchedules(userId);
            return res.json({ status: `${addedCount} Special Message(s) scheduled in IST successfully!` });
        }

        const targetMs = parseIstDateTimeToMs(datetime || dateStr, timeStr, period);
        if (!parsedContactIds.length || isNaN(targetMs) || !message || !message.toString().trim()) {
            throw new Error('Missing required fields (recipient, IST date/time, and message).');
        }

        const mediaPaths = !isSpecialText && req.files ? req.files.map(file => file.path) : [];
        session.scheduledMessages.push({
            id: 'sched_' + Date.now(),
            userId,
            scheduleType: isSpecialText ? 'special_text' : 'standard',
            timezone: 'Asia/Kolkata',
            contactIds: parsedContactIds,
            datetime: new Date(targetMs).toISOString(),
            targetMs,
            message: message.toString(),
            mediaPaths
        });

        await persistSchedules(userId);
        res.json({ status: isSpecialText ? 'Special message scheduled in IST successfully!' : 'Message and multiple files scheduled successfully!' });
    } catch (err) {
        res.status(500).json({ status: 'Failed to schedule message: ' + err.message });
    }
});

// Edit an existing pending scheduled message (message, recipients, date/time, and media files)
app.put('/api/schedule/:id', upload.array('mediaFiles', 10), async (req, res) => {
    try {
        const userId = getCleanUserId(req);
        const session = getUserSessionState(userId);
        if (!session.loaded.schedules) await loadUserSchedulesFromMongo(userId);

        const id = req.params.id;
        const schedIndex = (session.scheduledMessages || []).findIndex(s => s.id === id);
        if (schedIndex === -1) {
            if (req.files && req.files.length) {
                cleanupScheduledMediaFiles(req.files.map(f => f.path));
            }
            return res.status(404).json({ status: 'Scheduled message not found or already sent.' });
        }

        const existing = session.scheduledMessages[schedIndex];
        const { contactIds, directNumber, datetime, dateStr, timeStr, period, message, existingMediaPaths } = req.body;

        let parsedContactIds = existing.contactIds || [];
        if (contactIds !== undefined) {
            parsedContactIds = typeof contactIds === 'string' ? JSON.parse(contactIds) : contactIds;
            if (!Array.isArray(parsedContactIds)) parsedContactIds = [];
        }

        if (directNumber && directNumber.toString().trim()) {
            const directFormatted = formatJidAndName(directNumber.toString().trim(), 'Direct Recipient');
            if (!directFormatted) {
                if (req.files && req.files.length) cleanupScheduledMediaFiles(req.files.map(f => f.path));
                throw new Error('Invalid direct phone number (enter at least 10 digits).');
            }
            if (!parsedContactIds.includes(directFormatted.id)) {
                parsedContactIds.push(directFormatted.id);
            }
        }

        const isSpecialText = existing.scheduleType === 'special_text';
        if (isSpecialText && parsedContactIds.length > 1) {
            parsedContactIds = [parsedContactIds[0]];
        }

        if (!parsedContactIds.length) {
            if (req.files && req.files.length) cleanupScheduledMediaFiles(req.files.map(f => f.path));
            throw new Error('At least one recipient is required.');
        }

        let targetMs = Number(existing.targetMs) || new Date(existing.datetime).getTime();
        if (datetime || dateStr) {
            const parsedMs = parseIstDateTimeToMs(datetime || dateStr, timeStr, period);
            if (isNaN(parsedMs)) {
                if (req.files && req.files.length) cleanupScheduledMediaFiles(req.files.map(f => f.path));
                throw new Error('Invalid IST date or time.');
            }
            targetMs = parsedMs;
        }

        const updatedMessage = (message !== undefined) ? message.toString() : existing.message;
        if (!updatedMessage || !updatedMessage.trim()) {
            if (req.files && req.files.length) cleanupScheduledMediaFiles(req.files.map(f => f.path));
            throw new Error('Message text cannot be empty.');
        }

        // Media management: keep specified existing files, clean up removed ones, append newly uploaded files
        const oldMediaPaths = Array.isArray(existing.mediaPaths) ? existing.mediaPaths : [];
        let keptMediaPaths = oldMediaPaths;
        if (!isSpecialText && existingMediaPaths !== undefined) {
            const parsedKeep = typeof existingMediaPaths === 'string' ? JSON.parse(existingMediaPaths) : existingMediaPaths;
            keptMediaPaths = Array.isArray(parsedKeep) ? parsedKeep.filter(p => oldMediaPaths.includes(p)) : [];
            const removedPaths = oldMediaPaths.filter(p => !keptMediaPaths.includes(p));
            if (removedPaths.length > 0) cleanupScheduledMediaFiles(removedPaths);
        }

        const newlyUploadedPaths = (!isSpecialText && req.files) ? req.files.map(file => file.path) : [];
        const finalMediaPaths = isSpecialText ? [] : [...keptMediaPaths, ...newlyUploadedPaths];

        session.scheduledMessages[schedIndex] = {
            ...existing,
            contactIds: parsedContactIds,
            datetime: new Date(targetMs).toISOString(),
            targetMs,
            message: updatedMessage,
            mediaPaths: finalMediaPaths
        };

        if (session.armedScheduleIds) session.armedScheduleIds.delete(id);
        await persistSchedules(userId);
        res.json({ status: 'Scheduled message updated successfully!', schedule: session.scheduledMessages[schedIndex] });
    } catch (err) {
        res.status(500).json({ status: 'Failed to update scheduled message: ' + err.message });
    }
});

app.delete('/api/schedule/:id', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    const id = req.params.id;
    try {
        if (!session.loaded.schedules) await loadUserSchedulesFromMongo(userId);
        const targetSched = (session.scheduledMessages || []).find(s => s.id === id);
        if (targetSched && targetSched.mediaPaths) {
            cleanupScheduledMediaFiles(targetSched.mediaPaths);
        }
        if (session.armedScheduleIds) session.armedScheduleIds.delete(id);
        session.scheduledMessages = (session.scheduledMessages || []).filter(s => s.id !== id);
        await persistSchedules(userId);
        res.json({ status: 'Scheduled message cancelled!' });
    } catch (err) {
        res.status(500).json({ status: 'Failed to cancel schedule: ' + err.message });
    }
});

app.post('/api/upload-vcf', async (req, res) => {
    const userId = getCleanUserId(req);
    const session = getUserSessionState(userId);
    try {
        if (!session.loaded.contacts) await loadUserContactsFromMongo(userId);
        const { vcfData } = req.body;
        if (!vcfData) throw new Error('VCF data missing.');
        const cards = vcfData.split(/BEGIN:VCARD/i);
        let parsedCount = 0;

        for (let card of cards) {
            if (!card.includes('END:VCARD')) continue;
            const lines = card.split(/\r\n|\n/);
            let currentName = "";
            let phoneNumbers = [];
            for (let line of lines) {
                line = line.trim();
                if (line.startsWith('FN:')) currentName = line.substring(3).trim();
                else if (line.startsWith('TEL')) {
                    const telMatch = line.match(/:([\+\d\s\-\(\)]+)/);
                    if (telMatch && telMatch[1]) phoneNumbers.push(telMatch[1]);
                }
            }
            if (!currentName) currentName = "Unknown Contact";
            for (let phone of phoneNumbers) {
                const contactObj = formatJidAndName(phone, currentName);
                if (contactObj) {
                    upsertContactInMap(session, contactObj.id, currentName, { customName: false });
                    parsedCount++;
                }
            }
        }

        await persistContacts(userId);
        res.json({
            status: `Successfully saved ${parsedCount} contacts (${session.contactsMap.size} total in account) to database!`,
            totalContacts: session.contactsMap.size
        });
    } catch (err) {
        res.status(500).json({ status: 'Failed to process VCF file: ' + err.message });
    }
});

// --- AUTO-RESTORE REGISTERED SESSIONS & PER-USER DATA FROM MONGODB ---
async function autoRestoreSessions() {
    if (isShuttingDown) return;
    try {
        const {
            sessionsCollection: sCol,
            contactsCollection: cCol,
            batchesCollection: bCol,
            historyCollection: hCol,
            schedulesCollection: schCol,
            telegramConfigCollection: tgCol,
            userConfigCollection: cfgCol
        } = await ensureMongo();

        if (!sCol || !cCol || !bCol || !hCol || !schCol || !tgCol || !cfgCol) {
            setTimeout(autoRestoreSessions, 2000);
            return;
        }

        const userIdsSet = new Set();
        const [cDocs, bDocs, hDocs, schDocs, tgDocs, cfgDocs, sDocs] = await Promise.all([
            cCol.find({}).toArray(),
            bCol.find({}).toArray(),
            hCol.find({}).toArray(),
            schCol.find({}).toArray(),
            tgCol.find({}).toArray(),
            cfgCol.find({}).toArray(),
            sCol.find({}).toArray()
        ]);

        [cDocs, bDocs, hDocs, schDocs, tgDocs, cfgDocs, sDocs].forEach(arr => {
            arr.forEach(doc => { if (doc && doc.userId) userIdsSet.add(doc.userId); });
        });

        for (const uid of userIdsSet) {
            getUserSessionState(uid);
            await Promise.all([
                loadUserConfigFromMongo(uid),
                loadUserTelegramConfigFromMongo(uid),
                loadUserContactsFromMongo(uid),
                loadUserBatchesFromMongo(uid),
                loadUserHistoryFromMongo(uid),
                loadUserSchedulesFromMongo(uid)
            ]);
            armUpcomingSpecialTimersForUser(uid);
        }

        // Only auto-restore WhatsApp sockets for users whose credentials are already registered
        for (const doc of sDocs) {
            if (isShuttingDown) break;
            const userId = doc?.userId;
            if (!userId) continue;

            let isRegistered = doc.registered === true;
            if (!isRegistered && typeof doc.jsonStr === 'string') {
                try {
                    const parsed = JSON.parse(doc.jsonStr, BufferJSON.reviver);
                    isRegistered = Boolean(parsed?.creds?.registered);
                } catch (e) {}
            }

            if (isRegistered) {
                console.log(`🔄 [Auto-Restore] Restoring registered WhatsApp session from MongoDB for user: ${userId}`);
                getUserSessionState(userId);
                startUserBot(userId);
            } else {
                // Clean up stale unregistered session docs so they never block future QR/Pair links
                await sCol.deleteOne({ userId }).catch(() => {});
            }
        }
    } catch (err) {
        console.error('[Auto-Restore MongoDB Error]:', err.message);
    }
}

// Run server
const PORT = process.env.PORT || 5000;
app.listen(PORT, () => {
    console.log(`🚀 Nexon Multi-User Automation Grid running on port ${PORT}`);
    setTimeout(autoRestoreSessions, 2000);
});

// Graceful shutdown for Render redeploys/restarts (flushes active auth without overwriting displaced 440 sessions)
async function gracefulShutdown(signal) {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`🛑 Received ${signal}. Flushing auth state and closing sockets cleanly...`);
    for (const [, session] of activeUserSessions.entries()) {
        if (session.reconnectTimer) {
            clearTimeout(session.reconnectTimer);
            session.reconnectTimer = null;
        }
        if (session.status === 'connected' && typeof session.flushAuth === 'function') {
            await session.flushAuth().catch(() => {});
        }
        closeExistingSocket(session);
    }
    process.exit(0);
}

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));