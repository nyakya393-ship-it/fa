// Keep the local schema version at the highest deployed IndexedDB version.
export const DB_VERSION=9;
export const STORE_NAMES=Object.freeze(['records','staging','imports','importProgress','trash','images','recordIndex','meta','backups']);
export const RECORD_INDEXES=Object.freeze([{name:'type',keyPath:'type',unique:false},{name:'playedAt',keyPath:'playedAt',unique:false},{name:'hash',keyPath:'hash',unique:false}]);
