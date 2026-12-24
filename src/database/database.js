import {DB_VERSION} from './schema.js';
import {parseRecord} from '../import/json-parser.js';
const DB_NAME='horagai-bay-viewer';
let dbPromise;
function handleUpgrade(event){const db=event.target.result;const transaction=event.target.transaction;if(!db.objectStoreNames.contains('records')){const s=db.createObjectStore('records',{keyPath:'id'});s.createIndex('type','type');s.createIndex('playedAt','playedAt');s.createIndex('hash','hash',{unique:false});}if(!db.objectStoreNames.contains('staging'))db.createObjectStore('staging',{keyPath:'id'});if(!db.objectStoreNames.contains('imports'))db.createObjectStore('imports',{keyPath:'id'});if(!db.objectStoreNames.contains('importProgress'))db.createObjectStore('importProgress',{keyPath:'id'});if(!db.objectStoreNames.contains('trash'))db.createObjectStore('trash',{keyPath:'id'});if(!db.objectStoreNames.contains('images'))db.createObjectStore('images',{keyPath:'url'});if(!db.objectStoreNames.contains('meta'))db.createObjectStore('meta',{keyPath:'key'});if(!db.objectStoreNames.contains('backups'))db.createObjectStore('backups',{keyPath:'id'});
if(!db.objectStoreNames.contains('recordIndex')){
 const indexStore=db.createObjectStore('recordIndex',{keyPath:'id'});
 indexStore.createIndex('type','type');
 const records=transaction.objectStore('records');
 const cursor=records.openCursor();
 cursor.onsuccess=()=>{const item=cursor.result;if(!item)return;const r=item.value;indexStore.put({id:r.id,type:r.type,summary:r.summary,playedAt:r.playedAt,searchText:r.searchText||'',hash:r.hash,rawBytes:(r.raw?.length||0)*2});item.continue();};
}
if(event.oldVersion<5){
 const refreshSalmon=(storeName,updateIndex)=>{
  const store=transaction.objectStore(storeName),cursor=store.openCursor();
  cursor.onsuccess=()=>{
   const item=cursor.result;if(!item)return;
   const record=item.value;
   if(record.type==='salmon'&&typeof record.raw==='string'){
    try{
     const parsed=parseRecord(record.raw,record.sourcePath||'');
     if(parsed.type==='salmon'){
      record.summary=parsed.summary;
      record.searchText=parsed.searchText;
      item.update(record);
      if(updateIndex)transaction.objectStore('recordIndex').put({id:record.id,type:record.type,summary:record.summary,playedAt:record.playedAt,searchText:record.searchText||'',hash:record.hash,rawBytes:(record.raw?.length||0)*2});
     }
    }catch(error){console.warn('サーモンラン分析データの更新をスキップしました',error);}
   }
   item.continue();
  };
 };
 refreshSalmon('records',true);
 refreshSalmon('trash',false);
}}
function connectDB(resolve,reject,version=null){const req=version===null?indexedDB.open(DB_NAME):indexedDB.open(DB_NAME,version);req.onupgradeneeded=handleUpgrade;req.onsuccess=()=>{const db=req.result;db.onversionchange=()=>{db.close();dbPromise=null;};if(db.version<DB_VERSION){db.close();connectDB(resolve,reject,DB_VERSION);return;}resolve(db);};req.onerror=()=>{dbPromise=null;reject(req.error);};}
export function openDB(){if(dbPromise)return dbPromise;dbPromise=new Promise((resolve,reject)=>connectDB(resolve,reject));return dbPromise;}
export async function tx(storeNames,mode,fn){const db=await openDB();return new Promise((resolve,reject)=>{const t=db.transaction(storeNames,mode);let result;try{result=fn(t);}catch(e){t.abort();reject(e);return;}t.oncomplete=()=>resolve(result);t.onerror=()=>reject(t.error);t.onabort=()=>reject(t.error||new Error('transaction aborted'));});}
export async function put(store,value){return tx([store],'readwrite',t=>t.objectStore(store).put(value));}
export async function get(store,key){const db=await openDB();return new Promise((resolve,reject)=>{const r=db.transaction(store).objectStore(store).get(key);r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error);});}
export async function all(store){const db=await openDB();return new Promise((resolve,reject)=>{const r=db.transaction(store).objectStore(store).getAll();r.onsuccess=()=>resolve(r.result||[]);r.onerror=()=>reject(r.error);});}
export async function count(store){const db=await openDB();return new Promise((resolve,reject)=>{const r=db.transaction(store).objectStore(store).count();r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error);});}
export async function remove(store,key){return tx([store],'readwrite',t=>t.objectStore(store).delete(key));}
export async function commitStaging(batchId,replace=false,history=null,expectedCount=null,shouldCancel=()=>false,replaceTypes=null){const db=await openDB();if(expectedCount!==null&&(!Number.isSafeInteger(expectedCount)||expectedCount<0))throw new Error('確定予定件数が正しくありません');return new Promise((resolve,reject)=>{const t=db.transaction(['staging','records','recordIndex','imports','importProgress'],'readwrite'),s=t.objectStore('staging'),r=t.objectStore('records'),i=t.objectStore('imports'),p=t.objectStore('importProgress'),ix=t.objectStore('recordIndex');let moved=0,failure=null;if(replace){r.clear();ix.clear();}else if(Array.isArray(replaceTypes)&&replaceTypes.length){for(const type of replaceTypes){const oldCursor=r.index('type').openCursor(IDBKeyRange.only(type));oldCursor.onsuccess=()=>{const old=oldCursor.result;if(!old)return;ix.delete(old.value.id);old.delete();old.continue();};}}const cursor=s.openCursor();cursor.onsuccess=()=>{if(shouldCancel()){failure=new DOMException('キャンセルされました','AbortError');t.abort();return;}const c=cursor.result;if(!c){if(expectedCount!==null&&moved!==expectedCount){failure=new Error(`一時保存データの件数が一致しません（予定 ${expectedCount}件 / 実際 ${moved}件）`);t.abort();}return;}const v=c.value;if(v.batchId===batchId){const {batchId:_,...record}=v;record.id=v.hash;r.put(record);ix.put({id:record.id,type:record.type,summary:record.summary,playedAt:record.playedAt,searchText:record.searchText||'',hash:record.hash,rawBytes:(record.raw?.length||0)*2});c.delete();moved++;}c.continue();};t.oncomplete=()=>resolve(moved);t.onerror=()=>reject(failure||t.error||new Error('commit failed'));t.onabort=()=>reject(failure||t.error||new Error('commit aborted'));if(history)i.put(history);p.delete(batchId);});}
export async function clearStaging(batchId){const db=await openDB();return new Promise((resolve,reject)=>{const t=db.transaction('staging','readwrite'),s=t.objectStore('staging'),r=s.openCursor();r.onsuccess=()=>{const c=r.result;if(!c)return;if(!batchId||c.value.batchId===batchId)c.delete();c.continue();};t.oncomplete=resolve;t.onerror=()=>reject(t.error);});}
export async function saveImportHistory(item){return put('imports',item);}
export async function getTrashUsageBytes(){const db=await openDB();return new Promise((resolve,reject)=>{let bytes=0;const t=db.transaction('trash'),r=t.objectStore('trash').openCursor();r.onsuccess=()=>{const c=r.result;if(!c)return;bytes+=(c.value.raw?.length||0)*2;c.continue();};t.oncomplete=()=>resolve(bytes);t.onerror=()=>reject(t.error);});}
export async function moveToTrash(id){const record=await get('records',id);if(!record)return false;const limit=(Number(localStorage.getItem('hbv-trash-limit-mb'))||1024)*1024**2,usage=await getTrashUsageBytes(),size=(record.raw?.length||0)*2;if(usage+size>limit)return false;record.deletedAt=new Date().toISOString();await tx(['records','trash','recordIndex'],'readwrite',t=>{t.objectStore('trash').put(record);t.objectStore('records').delete(id);t.objectStore('recordIndex').delete(id);});const ratio=(usage+size)/limit;if(ratio>=.9)window.dispatchEvent(new CustomEvent('trash-capacity-warning',{detail:90}));else if(ratio>=.8)window.dispatchEvent(new CustomEvent('trash-capacity-warning',{detail:80}));return true;}
async function ensureRecordSizeIndex(db,onProgress,total){
 return new Promise((resolve,reject)=>{
  const t=db.transaction(['records','recordIndex','meta'],'readwrite'),meta=t.objectStore('meta'),check=meta.get('record-index-raw-bytes-v1');
  let migrated=0,needed=false;
  check.onsuccess=()=>{
   if(check.result){return;}
   needed=true;
   const records=t.objectStore('records'),index=t.objectStore('recordIndex'),cursor=records.openCursor();
   cursor.onsuccess=()=>{
    const c=cursor.result;
    if(!c){meta.put({key:'record-index-raw-bytes-v1',value:true});return;}
    const r=c.value;
    index.put({id:r.id,type:r.type,summary:r.summary,playedAt:r.playedAt,searchText:r.searchText||'',hash:r.hash,rawBytes:(r.raw?.length||0)*2});
    migrated++;
    if(migrated===total||migrated%50===0)onProgress({stage:'容量情報を準備中',done:migrated,total,percent:total?Math.round(migrated/total*10):10});
    c.continue();
   };
   cursor.onerror=()=>reject(cursor.error);
  };
  check.onerror=()=>reject(check.error);
  t.oncomplete=()=>resolve(needed);
  t.onerror=()=>reject(t.error);
  t.onabort=()=>reject(t.error||new Error('容量情報の準備に失敗しました'));
 });
}
export async function moveRecordsToTrash(type=null,onProgress=()=>{}){
 const db=await openDB(),limit=(Number(localStorage.getItem('hbv-trash-limit-mb'))||1024)*1024**2;
 const usage=await getTrashUsageBytes();
 const total=await new Promise((resolve,reject)=>{
  const t=db.transaction('records'),s=t.objectStore('records'),r=type?s.index('type').count(IDBKeyRange.only(type)):s.count();
  r.onsuccess=()=>resolve(r.result||0);r.onerror=()=>reject(r.error);
 });
 onProgress({stage:'容量情報を確認中',done:0,total,percent:0});
 await ensureRecordSizeIndex(db,p=>onProgress({...p,percent:total?Math.min(10,p.percent):100}),await new Promise((resolve,reject)=>{
  const t=db.transaction('records'),s=t.objectStore('records'),r=s.count();r.onsuccess=()=>resolve(r.result||0);r.onerror=()=>reject(r.error);
 }));
 let size=0,scanned=0;
 await new Promise((resolve,reject)=>{
  const t=db.transaction('recordIndex'),s=t.objectStore('recordIndex'),source=type?s.index('type').openCursor(IDBKeyRange.only(type)):s.openCursor();
  source.onsuccess=()=>{
   const c=source.result;if(!c){resolve();return;}
   size+=Number(c.value.rawBytes)||0;scanned++;
   if(scanned===total||scanned%100===0)onProgress({stage:'ゴミ箱の容量を確認中',done:scanned,total,percent:total?10+Math.round(scanned/total*20):100});
   c.continue();
  };
  source.onerror=()=>reject(source.error);t.onerror=()=>reject(t.error);
 });
 if(usage+size>limit)return {moved:0,blocked:true,usage,required:size,limit};
 const keys=await new Promise((resolve,reject)=>{
  const t=db.transaction('records'),s=t.objectStore('records'),r=type?s.index('type').getAllKeys(IDBKeyRange.only(type)):s.getAllKeys();
  r.onsuccess=()=>resolve(r.result||[]);r.onerror=()=>reject(r.error);
 });
 let moved=0;
 onProgress({stage:'記録をゴミ箱へ移動中',done:0,total,percent:total?30:100});
 const batchSize=100;
 for(let offset=0;offset<keys.length;offset+=batchSize){
  const batch=keys.slice(offset,offset+batchSize);
  await new Promise((resolve,reject)=>{
   const t=db.transaction(['records','trash','recordIndex'],'readwrite'),records=t.objectStore('records'),trash=t.objectStore('trash'),index=t.objectStore('recordIndex');
   for(const id of batch){
    const request=records.get(id);
    request.onsuccess=()=>{
     const record=request.result;if(!record)return;
     record.deletedAt=new Date().toISOString();
     trash.put(record);records.delete(id);index.delete(id);moved++;
    };
   }
   t.oncomplete=resolve;t.onerror=()=>reject(t.error);t.onabort=()=>reject(t.error||new Error('ゴミ箱への移動に失敗しました'));
  });
  onProgress({stage:'記録をゴミ箱へ移動中',done:moved,total,percent:total?30+Math.round(moved/total*70):100});
  await new Promise(resolve=>setTimeout(resolve,0));
 }
 const ratio=(usage+size)/limit;
 if(ratio>=.9)window.dispatchEvent(new CustomEvent('trash-capacity-warning',{detail:90}));
 else if(ratio>=.8)window.dispatchEvent(new CustomEvent('trash-capacity-warning',{detail:80}));
 onProgress({stage:'完了',done:moved,total,percent:100});
 return {moved,blocked:false,usage:usage+size,limit};
}

export async function moveRecordsToTrashByPeriod(type=null,from='',to='',onProgress=()=>{}){
 const database=await openDB(),limit=(Number(localStorage.getItem('hbv-trash-limit-mb'))||1024)*1024**2,usage=await getTrashUsageBytes();
 const totalRecords=await new Promise((resolve,reject)=>{const t=database.transaction('records'),r=t.objectStore('records').count();r.onsuccess=()=>resolve(r.result||0);r.onerror=()=>reject(r.error);});
 await ensureRecordSizeIndex(database,()=>{},totalRecords);
 const candidates=await new Promise((resolve,reject)=>{const out=[];const t=database.transaction('recordIndex'),store=t.objectStore('recordIndex'),source=type?store.index('type').openCursor(IDBKeyRange.only(type)):store.openCursor();source.onsuccess=()=>{const c=source.result;if(!c){resolve(out);return;}const r=c.value,date=String(r.playedAt||r.summary?.playedDate||'').slice(0,10);if((!from||date>=from)&&(!to||date<=to)&&date)out.push({id:r.id,size:Number(r.rawBytes)||0});c.continue();};source.onerror=()=>reject(source.error);t.onerror=()=>reject(t.error);});
 const required=candidates.reduce((n,x)=>n+x.size,0);if(usage+required>limit)return {moved:0,blocked:true,usage,required,limit,total:candidates.length};
 let moved=0;onProgress({stage:'期間内の記録をゴミ箱へ移動中',done:0,total:candidates.length,percent:0});
 for(let offset=0;offset<candidates.length;offset+=100){const batch=candidates.slice(offset,offset+100);await new Promise((resolve,reject)=>{const t=database.transaction(['records','trash','recordIndex'],'readwrite'),records=t.objectStore('records'),trash=t.objectStore('trash'),index=t.objectStore('recordIndex');for(const item of batch){const req=records.get(item.id);req.onsuccess=()=>{const record=req.result;if(!record)return;record.deletedAt=new Date().toISOString();trash.put(record);records.delete(item.id);index.delete(item.id);moved++;};}t.oncomplete=resolve;t.onerror=()=>reject(t.error);t.onabort=()=>reject(t.error||new Error('期間指定の削除に失敗しました'));});onProgress({stage:'期間内の記録をゴミ箱へ移動中',done:moved,total:candidates.length,percent:candidates.length?Math.round(moved/candidates.length*100):100});await new Promise(resolve=>setTimeout(resolve,0));}
 const ratio=(usage+required)/limit;if(ratio>=.9)window.dispatchEvent(new CustomEvent('trash-capacity-warning',{detail:90}));else if(ratio>=.8)window.dispatchEvent(new CustomEvent('trash-capacity-warning',{detail:80}));
 return {moved,blocked:false,usage:usage+required,limit,total:candidates.length};
}
export async function restoreTrash(id){const db=await openDB();return new Promise((resolve,reject)=>{const t=db.transaction(['records','trash','recordIndex'],'readwrite'),records=t.objectStore('records'),trash=t.objectStore('trash'),ix=t.objectStore('recordIndex');let result={restored:false,missing:true};const item=trash.get(id);item.onsuccess=()=>{const record=item.result;if(!record)return;const existing=records.get(id);existing.onsuccess=()=>{if(existing.result){result={restored:false,duplicate:true};return;}delete record.deletedAt;records.add(record);ix.put({id:record.id,type:record.type,summary:record.summary,playedAt:record.playedAt,searchText:record.searchText||'',hash:record.hash,rawBytes:(record.raw?.length||0)*2});trash.delete(id);result={restored:true};};};t.oncomplete=()=>resolve(result);t.onerror=()=>reject(t.error);t.onabort=()=>reject(t.error||new Error('trash restore aborted'));});}
export async function deleteTrash(id){return remove('trash',id);}
export async function allHashes(storeName='records'){const db=await openDB();return new Promise((resolve,reject)=>{const out=new Set(),s=db.transaction(storeName).objectStore(storeName),source=s.indexNames.contains('hash')?s.index('hash'):s,r=source.openKeyCursor();r.onsuccess=()=>{const c=r.result;if(!c)return;if(storeName==='records')out.add(c.key);else{const v=s.get(c.primaryKey);v.onsuccess=()=>{if(v.result?.hash)out.add(v.result.hash);};}c.continue();};r.onerror=()=>reject(r.error);const t=r.transaction;t.oncomplete=()=>resolve(out);t.onerror=()=>reject(t.error);});}
export async function getStagingInfo(batchId){const db=await openDB();return new Promise((resolve,reject)=>{const out={hashes:new Set(),count:0,bytes:0,byZip:{}},t=db.transaction('staging'),r=t.objectStore('staging').openCursor();r.onsuccess=()=>{const c=r.result;if(!c)return;const v=c.value;if(v.batchId===batchId){out.hashes.add(v.hash);out.count++;out.bytes+=v.raw?.length*2||0;const name=v.sourceZipKey||v.sourceZip||'不明';const stats=out.byZip[name]||(out.byZip[name]={battle:0,salmon:0,other:0});if(v.type==='battle')stats.battle++;else if(v.type==='salmon')stats.salmon++;else stats.other++;}c.continue();};t.oncomplete=()=>resolve(out);t.onerror=()=>reject(t.error);});}
export async function countByIndex(storeName,indexName,value){const db=await openDB();return new Promise((resolve,reject)=>{const r=db.transaction(storeName).objectStore(storeName).index(indexName).count(IDBKeyRange.only(value));r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error);});}

export async function requestPersistentStorage(){if(!navigator.storage?.persist)return false;try{return await navigator.storage.persist();}catch{return false;}}

export async function expireImport(batchId,expiredRecord){const database=await openDB();return new Promise((resolve,reject)=>{const t=database.transaction(['staging','imports','importProgress'],'readwrite'),staging=t.objectStore('staging'),imports=t.objectStore('imports'),progress=t.objectStore('importProgress'),cursor=staging.openCursor();cursor.onsuccess=()=>{const c=cursor.result;if(!c){imports.put(expiredRecord);progress.delete(batchId);return;}if(c.value.batchId===batchId)c.delete();c.continue();};t.oncomplete=()=>resolve(true);t.onerror=()=>reject(t.error||new Error('期限切れ一時データの削除に失敗しました'));t.onabort=()=>reject(t.error||new Error('期限切れ一時データの削除が中断されました'));});}

export async function discardImport(batchId){const database=await openDB();return new Promise((resolve,reject)=>{const t=database.transaction(['staging','imports','importProgress'],'readwrite'),staging=t.objectStore('staging'),imports=t.objectStore('imports'),progress=t.objectStore('importProgress'),cursor=staging.openCursor();cursor.onsuccess=()=>{const c=cursor.result;if(!c){imports.delete(batchId);progress.delete(batchId);return;}if(c.value.batchId===batchId)c.delete();c.continue();};t.oncomplete=()=>resolve(true);t.onerror=()=>reject(t.error||new Error('インポート一時データの破棄に失敗しました'));t.onabort=()=>reject(t.error||new Error('インポート一時データの破棄が中断されました'));});}
