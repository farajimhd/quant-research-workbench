const databaseName = "experiment-review-forecast";
const storeName = "chart";
const snapshotKey = "last-view";

// Keep one complete chart snapshot. Session blocks are too large for
// localStorage, and evaluation files can roll while the browser is closed.
function accessSnapshot<T>(
  mode: IDBTransactionMode,
  request: (store: IDBObjectStore) => IDBRequest<T>,
): Promise<T> {
  return new Promise((resolve, reject) => {
    const opening = indexedDB.open(databaseName, 1);
    opening.onupgradeneeded = () => opening.result.createObjectStore(storeName);
    opening.onerror = () => reject(opening.error);
    opening.onsuccess = () => {
      const db = opening.result;
      try {
        const transaction = db.transaction(storeName, mode);
        const result = request(transaction.objectStore(storeName));
        transaction.oncomplete = () => { db.close(); resolve(result.result); };
        transaction.onabort = () => { db.close(); reject(transaction.error); };
      } catch (error) {
        db.close();
        reject(error);
      }
    };
  });
}

export async function loadForecastSnapshot<T>(): Promise<T | undefined> {
  try { return await accessSnapshot("readonly", store => store.get(snapshotKey)); }
  catch { return undefined; }
}

export async function saveForecastSnapshot(snapshot: unknown): Promise<void> {
  try { await accessSnapshot("readwrite", store => store.put(snapshot, snapshotKey)); }
  catch { /* The chart remains usable if browser storage is blocked. */ }
}
