const { initAuthCreds, BufferJSON, proto } = require('@whiskeysockets/baileys');

const COLLECTION = 'wa_avatar_auth_state';

function safeDocId(name) {
  return Buffer.from(name, 'utf8').toString('base64url');
}

async function useFirestoreAuthState(db) {
  const col = db.collection(COLLECTION);

  const writeData = async (key, data) => {
    const serialized = JSON.stringify(data, BufferJSON.replacer);
    await col.doc(safeDocId(key)).set({ payload: serialized, updatedAt: Date.now() });
  };

  const readData = async (key) => {
    const snap = await col.doc(safeDocId(key)).get();
    if (!snap.exists) return null;
    const raw = snap.data()?.payload;
    if (!raw) return null;
    return JSON.parse(raw, BufferJSON.reviver);
  };

  const removeData = async (key) => {
    await col.doc(safeDocId(key)).delete();
  };

  const clearState = async () => {
    const snaps = await col.listDocuments();
    const batchSize = 400;
    for (let i = 0; i < snaps.length; i += batchSize) {
      const batch = db.batch();
      snaps.slice(i, i + batchSize).forEach((docRef) => batch.delete(docRef));
      await batch.commit();
    }
  };

  const creds = (await readData('creds')) || initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(
            ids.map(async (id) => {
              let value = await readData(`${type}-${id}`);
              if (type === 'app-state-sync-key' && value) {
                value = proto.Message.AppStateSyncKeyData.fromObject(value);
              }
              data[id] = value;
            })
          );
          return data;
        },
        set: async (data) => {
          const tasks = [];
          for (const category of Object.keys(data)) {
            for (const id of Object.keys(data[category])) {
              const value = data[category][id];
              const key = `${category}-${id}`;
              tasks.push(value ? writeData(key, value) : removeData(key));
            }
          }
          await Promise.all(tasks);
        }
      }
    },
    saveCreds: async () => {
      await writeData('creds', creds);
    },
    clearState
  };
}

module.exports = { useFirestoreAuthState };