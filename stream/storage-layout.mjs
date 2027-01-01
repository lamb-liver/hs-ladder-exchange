// Filenames shared by the opt-in database, migration and the JSON adapter.
import {existsSync,readdirSync} from "node:fs";
import {resolve} from "node:path";
export const SQLITE_FILE="nagi-market-v1.sqlite";
export const SQLITE_FILES=[SQLITE_FILE,...["-journal","-wal","-shm"].map(s=>SQLITE_FILE+s)];
export const INCOMPLETE_FILE="nagi-storage-migration-v1.incomplete";
export function assertCompleteStorage(dir){if(existsSync(resolve(dir,INCOMPLETE_FILE)))throw Error("此資料目錄有未完成的移轉；請保留原資料並改用新目的目錄。")}
export const JSON_JOURNAL="nagi-market-transaction-v1.json";
export const INVERSE_FILE="nagi-inverse-quotes-v1.json",REGIONS_FILE="nagi-regional-quotes-v1.json";
export const isLedgerFile=name=>/^twitch-\d+-multi\.json$/.test(name);
export const isMarketJson=name=>isLedgerFile(name)||name===INVERSE_FILE||name===REGIONS_FILE;
export const jsonFiles=dir=>readdirSync(dir).filter(isMarketJson);
export const sqliteArtifacts=dir=>SQLITE_FILES.filter(name=>existsSync(resolve(dir,name)));
export function assertJsonStorage(dir){
 if(sqliteArtifacts(dir).length)throw Error("此資料目錄包含 SQLite 行情資料；請使用 sqlite 模式或先離線匯出到新目錄。");
}
export function assertSqliteStorage(dir){
 if(jsonFiles(dir).length||existsSync(resolve(dir,JSON_JOURNAL)))throw Error("SQLite 模式禁止混用 JSON 行情檔或未復原交易日誌；請離線移轉至新目錄。");
 if(!existsSync(resolve(dir,SQLITE_FILE)))throw Error("找不到已初始化的 SQLite 行情資料；請先執行離線移轉或明確初始化。");
 if(["-wal","-shm"].some(s=>existsSync(resolve(dir,SQLITE_FILE+s))))throw Error("SQLite WAL 殘留；請先使用相容版本 SQLite 安全復原。");
}
