## Data Integration Platform - BDD Tests for RawStorage
##
## t-wadaスタイルのBDD（振る舞い駆動開発）テスト
## Given-When-Then形式で振る舞いを記述

import std/[times, json, tables, os]
import ../src/core/models
import ../src/storage/raw_storage

# ===== BDD テストフレームワーク =====

var testCount = 0
var passedCount = 0
var failedCount = 0

template scenario*(description: string, body: untyped) =
  ## BDD シナリオの定義
  echo ""
  echo "Scenario: ", description
  echo "----------------------------------------"
  inc testCount
  try:
    body
    inc passedCount
    echo "✓ PASSED"
  except AssertionDefect as e:
    inc failedCount
    echo "✗ FAILED: ", e.msg
  except Exception as e:
    inc failedCount
    echo "✗ ERROR: ", e.msg

template given*(description: string, body: untyped) =
  ## Given: 前提条件の設定
  echo "  Given: ", description
  body

template when_do*(description: string, body: untyped) =
  ## When: アクションの実行
  echo "  When: ", description
  body

template then_expect*(description: string, body: untyped) =
  ## Then: 結果の検証
  echo "  Then: ", description
  body

proc assertEqual*[T](actual, expected: T, message: string = "") =
  if actual != expected:
    let msg = if message != "": message else: "Expected " & $expected & " but got " & $actual
    raise newException(AssertionDefect, msg)

proc assertTrue*(condition: bool, message: string = "") =
  if not condition:
    let msg = if message != "": message else: "Expected true but got false"
    raise newException(AssertionDefect, msg)

proc assertFalse*(condition: bool, message: string = "") =
  if condition:
    let msg = if message != "": message else: "Expected false but got true"
    raise newException(AssertionDefect, msg)

# ===== テスト用ヘルパー =====

proc createTestDatabase(): RawStorage =
  ## テスト用の一時データベースを作成
  let testDbPath = "test_" & $epochTime() & ".db"
  result = initRawStorage(testDbPath)

proc cleanupTestDatabase(storage: RawStorage) =
  ## テストデータベースをクリーンアップ
  storage.close()
  if fileExists(storage.dbPath):
    removeFile(storage.dbPath)

proc createSampleRecord*(sourceId: string = "test-source", stream: string = "test-stream"): RawDataRecord =
  ## サンプルレコードを作成
  result = RawDataRecord(
    id: "rec_001",
    sourceId: sourceId,
    stream: stream,
    data: %* {"key": "value", "number": 42},
    metadata: {"test": "metadata"}.toTable,
    importedAt: now(),
    checksum: "abc123"
  )

# ===== BDD Tests =====

echo """
╔════════════════════════════════════════════════╗
║  Data Integration Platform - BDD Tests         ║
║  RawStorage振る舞いテスト (Given-When-Then)     ║
╚════════════════════════════════════════════════╝
"""

# Feature: ストレージの初期化
scenario "ストレージを初期化すると、データベースファイルが作成される":
  var storage: RawStorage
  var dbPath: string

  given "データベースパスが指定されている":
    dbPath = "test_init.db"

  when_do "ストレージを初期化する":
    storage = initRawStorage(dbPath)

  then_expect "データベースファイルが存在する":
    assertTrue(fileExists(dbPath), "Database file should exist")

  # Cleanup
  storage.close()
  removeFile(dbPath)

# Feature: レコードの保存
scenario "新しいレコードを保存すると、データベースに格納される":
  var storage: RawStorage
  var record: RawDataRecord
  var saved: bool

  given "空のデータベースとサンプルレコードがある":
    storage = createTestDatabase()
    record = createSampleRecord()

  when_do "レコードを保存する":
    saved = storage.save(record)

  then_expect "保存が成功する":
    assertTrue(saved, "Save should succeed")

  then_expect "レコード数が1になる":
    assertEqual(storage.count(), 1, "Count should be 1")

  # Cleanup
  cleanupTestDatabase(storage)

# Feature: 重複チェック
scenario "同じチェックサムのレコードを保存しようとすると、重複が検出される":
  var storage: RawStorage
  var record: RawDataRecord

  given "既に保存されたレコードがある":
    storage = createTestDatabase()
    record = createSampleRecord()
    discard storage.save(record)

  when_do "同じチェックサムのレコードを確認する":
    discard

  then_expect "重複が検出される":
    assertTrue(storage.exists(record.checksum), "Duplicate should be detected")

  # Cleanup
  cleanupTestDatabase(storage)

# Feature: レコードのクエリ
scenario "保存されたレコードをクエリすると、正しいレコードが取得できる":
  var storage: RawStorage
  var record: RawDataRecord
  var results: seq[RawDataRecord]

  given "複数のレコードが保存されている":
    storage = createTestDatabase()
    # レコード1
    record = createSampleRecord("source1", "stream1")
    discard storage.save(record)
    # レコード2
    record = createSampleRecord("source1", "stream2")
    record.id = "rec_002"
    record.checksum = "def456"
    discard storage.save(record)
    # レコード3
    record = createSampleRecord("source2", "stream1")
    record.id = "rec_003"
    record.checksum = "ghi789"
    discard storage.save(record)

  when_do "特定のsourceIdとstreamでクエリする":
    results = storage.query("source1", "stream1")

  then_expect "該当するレコードのみが取得できる":
    assertEqual(results.len, 1, "Should get 1 record")
    assertEqual(results[0].sourceId, "source1", "SourceId should match")
    assertEqual(results[0].stream, "stream1", "Stream should match")

  # Cleanup
  cleanupTestDatabase(storage)

# Feature: バッチ保存
scenario "複数のレコードをバッチ保存すると、すべて保存される":
  var storage: RawStorage
  var records: seq[RawDataRecord]
  var result: tuple[success: int, failed: int]

  given "複数のサンプルレコードがある":
    storage = createTestDatabase()
    for i in 1..5:
      var rec = createSampleRecord()
      rec.id = "rec_" & $i
      rec.checksum = "check_" & $i
      records.add(rec)

  when_do "バッチ保存を実行する":
    result = storage.saveBatch(records)

  then_expect "すべてのレコードが成功する":
    assertEqual(result.success, 5, "All records should succeed")
    assertEqual(result.failed, 0, "No records should fail")

  then_expect "レコード数が5になる":
    assertEqual(storage.count(), 5, "Count should be 5")

  # Cleanup
  cleanupTestDatabase(storage)

# Feature: 古いデータの削除
scenario "指定日時より古いレコードを削除すると、該当レコードのみ削除される":
  var storage: RawStorage
  var cutoffDate: DateTime
  var deletedCount: int

  given "異なる日時のレコードが保存されている":
    storage = createTestDatabase()
    # 古いレコード
    var oldRecord = createSampleRecord()
    oldRecord.id = "rec_old"
    oldRecord.checksum = "old_check"
    oldRecord.importedAt = now() - initDuration(days = 100)
    discard storage.save(oldRecord)

    # 新しいレコード
    var newRecord = createSampleRecord()
    newRecord.id = "rec_new"
    newRecord.checksum = "new_check"
    newRecord.importedAt = now()
    discard storage.save(newRecord)

  when_do "90日前より古いレコードを削除する":
    cutoffDate = now() - initDuration(days = 90)
    deletedCount = storage.deleteOlderThan(cutoffDate)

  then_expect "1件のレコードが削除される":
    assertEqual(deletedCount, 1, "Should delete 1 record")

  then_expect "新しいレコードは残っている":
    assertEqual(storage.count(), 1, "1 record should remain")

  # Cleanup
  cleanupTestDatabase(storage)

# Feature: ページネーション
scenario "limitとoffsetを指定してクエリすると、指定範囲のレコードが取得できる":
  var storage: RawStorage
  var options: QueryOptions
  var results: seq[RawDataRecord]

  given "10件のレコードが保存されている":
    storage = createTestDatabase()
    for i in 1..10:
      var rec = createSampleRecord()
      rec.id = "rec_" & $i
      rec.checksum = "check_" & $i
      discard storage.save(rec)

  when_do "offset=5, limit=3でクエリする":
    options = newQueryOptions(limit = 3, offset = 5)
    results = storage.query("", "", options)

  then_expect "3件のレコードが取得できる":
    assertEqual(results.len, 3, "Should get 3 records")

  # Cleanup
  cleanupTestDatabase(storage)

# ===== テスト結果サマリー =====

echo ""
echo "========================================"
echo "Test Summary:"
echo "  Total:  ", testCount
echo "  Passed: ", passedCount, " ✓"
echo "  Failed: ", failedCount, if failedCount > 0: " ✗" else: ""
echo "========================================"

if failedCount > 0:
  quit(1)
else:
  echo ""
  echo "All tests passed! 🎉"
  quit(0)
