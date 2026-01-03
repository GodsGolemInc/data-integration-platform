## Data Integration Platform - Raw Storage
##
## 生データの永続化レイヤー
## tiny_sqliteを使用してRawDataRecordを保存・検索

import std/[times, json, tables, strutils]
import tiny_sqlite
import ../core/models

type
  RawStorage* = ref object
    db: DbConn
    dbPath*: string

proc initRawStorage*(dbPath: string): RawStorage =
  ## ストレージの初期化
  result = RawStorage(dbPath: dbPath)
  result.db = openDatabase(dbPath)

  # テーブル作成
  result.db.exec("""
    CREATE TABLE IF NOT EXISTS raw_data_records (
      id TEXT PRIMARY KEY,
      source_id TEXT NOT NULL,
      stream TEXT NOT NULL,
      data TEXT NOT NULL,
      metadata TEXT,
      imported_at TEXT NOT NULL,
      checksum TEXT NOT NULL,
      created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
  """)

  result.db.exec("""
    CREATE INDEX IF NOT EXISTS idx_source_stream
    ON raw_data_records(source_id, stream)
  """)

  result.db.exec("""
    CREATE INDEX IF NOT EXISTS idx_imported_at
    ON raw_data_records(imported_at)
  """)

  result.db.exec("""
    CREATE INDEX IF NOT EXISTS idx_checksum
    ON raw_data_records(checksum)
  """)

  echo "✓ Storage initialized: ", dbPath

proc close*(self: RawStorage) =
  ## データベース接続を閉じる
  self.db.close()

proc save*(self: RawStorage, record: RawDataRecord): bool =
  ## レコードを保存
  try:
    var metadataJson = "{}"
    if record.metadata.len > 0:
      var pairs: seq[string] = @[]
      for key, val in record.metadata.pairs:
        pairs.add("\"" & key & "\":\"" & val & "\"")
      metadataJson = "{" & pairs.join(",") & "}"

    self.db.exec("""
      INSERT INTO raw_data_records
      (id, source_id, stream, data, metadata, imported_at, checksum)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    """,
      record.id,
      record.sourceId,
      record.stream,
      $record.data,
      metadataJson,
      record.importedAt.format("yyyy-MM-dd'T'HH:mm:ss"),
      record.checksum
    )

    return true
  except:
    echo "Error saving record: ", getCurrentExceptionMsg()
    return false

proc saveBatch*(self: RawStorage, records: seq[RawDataRecord]): tuple[success: int, failed: int] =
  ## バッチ保存
  var successCount = 0
  var failedCount = 0

  for record in records:
    if self.save(record):
      inc successCount
    else:
      inc failedCount

  return (successCount, failedCount)

proc exists*(self: RawStorage, checksum: string): bool =
  ## チェックサムで重複確認
  let queryResult = self.db.value("SELECT COUNT(*) FROM raw_data_records WHERE checksum = ?", checksum)
  if queryResult.isSome:
    return queryResult.get.intVal > 0
  else:
    return false

proc query*(
  self: RawStorage,
  sourceId: string = "",
  stream: string = "",
  options: QueryOptions = newQueryOptions()
): seq[RawDataRecord] =
  ## レコードをクエリ
  result = @[]

  # WHERE条件の構築
  var whereClauses: seq[string] = @[]
  var params: seq[DbValue] = @[]

  if sourceId != "":
    whereClauses.add("source_id = ?")
    params.add(toDbValue(sourceId))

  if stream != "":
    whereClauses.add("stream = ?")
    params.add(toDbValue(stream))

  # SQL構築
  var sql = "SELECT * FROM raw_data_records"
  if whereClauses.len > 0:
    sql &= " WHERE " & whereClauses.join(" AND ")
  sql &= " ORDER BY imported_at DESC LIMIT ? OFFSET ?"
  params.add(toDbValue(options.limit))
  params.add(toDbValue(options.offset))

  # クエリ実行
  for row in self.db.iterate(sql, params):
    var metadata = initTable[string, string]()
    let metaText = row[4].strVal
    if metaText != "":
      try:
        let metaJson = parseJson(metaText)
        for key, val in metaJson.pairs:
          metadata[key] = val.getStr()
      except:
        discard

    result.add(RawDataRecord(
      id: row[0].strVal,
      sourceId: row[1].strVal,
      stream: row[2].strVal,
      data: parseJson(row[3].strVal),
      metadata: metadata,
      importedAt: parse(row[5].strVal, "yyyy-MM-dd'T'HH:mm:ss"),
      checksum: row[6].strVal
    ))

proc count*(
  self: RawStorage,
  sourceId: string = "",
  stream: string = ""
): int =
  ## レコード数をカウント
  var whereClauses: seq[string] = @[]
  var params: seq[DbValue] = @[]

  if sourceId != "":
    whereClauses.add("source_id = ?")
    params.add(toDbValue(sourceId))

  if stream != "":
    whereClauses.add("stream = ?")
    params.add(toDbValue(stream))

  var sql = "SELECT COUNT(*) FROM raw_data_records"
  if whereClauses.len > 0:
    sql &= " WHERE " & whereClauses.join(" AND ")

  let queryResult = self.db.value(sql, params)
  if queryResult.isSome:
    return queryResult.get.intVal.int
  else:
    return 0

proc deleteOlderThan*(self: RawStorage, cutoffDate: DateTime): int =
  ## 指定日時より古いレコードを削除
  let cutoffStr = cutoffDate.format("yyyy-MM-dd'T'HH:mm:ss")

  # 削除前にカウント
  let countResult = self.db.value("SELECT COUNT(*) FROM raw_data_records WHERE imported_at < ?", cutoffStr)
  var count = 0
  if countResult.isSome:
    count = countResult.get.intVal.int

  # 削除実行
  self.db.exec("DELETE FROM raw_data_records WHERE imported_at < ?", cutoffStr)

  echo "✓ Deleted ", count, " records older than ", cutoffStr
  return count
