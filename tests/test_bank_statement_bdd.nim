## Data Integration Platform - Bank Statement Adapter BDD Tests
##
## 銀行明細アダプターのBDDテスト
## Given-When-Then形式で振る舞いを記述

import std/[times, json, tables, os, options, hashes, md5]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/adapters/finance/bank_statement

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

# ===== テスト用ヘルパー =====

proc createTestDatabase(): RawStorage =
  ## テスト用の一時データベースを作成
  let testDbPath = "test_bank_" & $epochTime() & ".db"
  result = initRawStorage(testDbPath)

proc cleanupTestDatabase(storage: RawStorage) =
  ## テストデータベースをクリーンアップ
  storage.close()
  if fileExists(storage.dbPath):
    removeFile(storage.dbPath)

# ===== Bank Statement BDD Tests =====

echo """
╔════════════════════════════════════════════════╗
║  Data Integration Platform - Bank Tests        ║
║  銀行明細アダプター BDD テスト                    ║
╚════════════════════════════════════════════════╝
"""

# Feature: 銀行明細アダプターの初期化
scenario "銀行明細アダプターを初期化できる":
  var adapter: BankStatementAdapter

  given "銀行名を指定":
    discard

  when_do "アダプターを作成する":
    adapter = newBankStatementAdapter("テスト銀行", "普通預金")

  then_expect "アダプターのsourceIdが正しい":
    assertEqual(adapter.sourceId(), "bank-statement")

  then_expect "アダプターのsourceNameが正しい":
    assertEqual(adapter.sourceName(), "銀行明細")

  then_expect "利用可能なストリームが3つある":
    let streams = adapter.availableStreams()
    assertEqual(streams.len, 3, "Should have 3 streams")
    assertTrue("transactions" in streams)
    assertTrue("deposits" in streams)
    assertTrue("withdrawals" in streams)

# Feature: 実際のCSVファイルからのデータ読み込み
scenario "実際の銀行明細CSVファイルから取引データを読み込める":
  var adapter: BankStatementAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/202511入金消込/transactions_20251122_1763801770.csv"

  given "銀行明細アダプターがある":
    adapter = newBankStatementAdapter()

  given "実際のCSVファイルが存在する":
    assertTrue(fileExists(csvPath), "CSV file should exist")

  when_do "CSVファイルからデータをインポートする":
    records = adapter.importFromCsv(csvPath, "transactions")

  then_expect "データが読み込まれる":
    assertTrue(records.len > 0, "Should have records")

  then_expect "レコード構造が正しい":
    let firstRecord = records[0]
    assertEqual(firstRecord.sourceId, "bank-statement")
    assertEqual(firstRecord.stream, "transactions")
    assertTrue(firstRecord.data.hasKey("日付"), "Should have '日付' field")
    assertTrue(firstRecord.data.hasKey("金融機関"), "Should have '金融機関' field")

# Feature: ストリーム別フィルタリング
scenario "入金データのみをフィルタリングできる":
  var adapter: BankStatementAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/202511入金消込/transactions_20251122_1763801770.csv"

  given "銀行明細アダプターがある":
    adapter = newBankStatementAdapter()

  when_do "depositsストリームでインポートする":
    records = adapter.importFromCsv(csvPath, "deposits")

  then_expect "入金データのみが含まれる":
    assertTrue(records.len > 0, "Should have deposit records")
    # 全てのレコードで入金フィールドが0より大きい
    for record in records:
      if record.data.hasKey("入金"):
        let depositAmount = record.data["入金"].getFloat(0.0)
        assertTrue(depositAmount > 0.0, "Deposit amount should be positive")

# Feature: ストレージとの統合
scenario "銀行明細データをストレージに保存できる":
  var storage: RawStorage
  var adapter: BankStatementAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/202511入金消込/transactions_20251122_1763801770.csv"

  given "ストレージと銀行明細アダプターが初期化されている":
    storage = createTestDatabase()
    adapter = newBankStatementAdapter()

  when_do "CSVファイルからデータをインポートし、ストレージに保存する":
    records = adapter.importFromCsv(csvPath, "transactions")
    var savedCount = 0
    for record in records:
      if storage.save(record):
        inc savedCount

  then_expect "全てのデータが保存される":
    assertTrue(records.len > 0, "Should have records")
    let dbCount = storage.count("bank-statement", "transactions")
    assertTrue(dbCount > 0, "Should have saved records in database")

  # Cleanup
  cleanupTestDatabase(storage)

# ===== テスト結果サマリー =====

echo ""
echo "========================================"
echo "Bank Statement Test Summary:"
echo "  Total:  ", testCount
echo "  Passed: ", passedCount, " ✓"
echo "  Failed: ", failedCount, if failedCount > 0: " ✗" else: ""
echo "========================================"

if failedCount > 0:
  quit(1)
else:
  echo ""
  echo "All bank statement tests passed! 🎉"
  quit(0)
