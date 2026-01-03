## Data Integration Platform - Amazon Monthly Report Adapter BDD Tests
##
## Amazon月次レポートアダプターのBDDテスト
## Given-When-Then形式で振る舞いを記述

import std/[times, json, tables, os, options, hashes, md5]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/adapters/e_commerce/amazon_monthly_report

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
  let testDbPath = "test_amazon_" & $epochTime() & ".db"
  result = initRawStorage(testDbPath)

proc cleanupTestDatabase(storage: RawStorage) =
  ## テストデータベースをクリーンアップ
  storage.close()
  if fileExists(storage.dbPath):
    removeFile(storage.dbPath)

# ===== Amazon Monthly Report BDD Tests =====

echo """
╔════════════════════════════════════════════════╗
║  Data Integration Platform - Amazon Tests      ║
║  Amazon月次レポートアダプター BDD テスト          ║
╚════════════════════════════════════════════════╝
"""

# Feature: Amazon月次レポートアダプターの初期化
scenario "Amazon月次レポートアダプターを初期化できる":
  var adapter: AmazonMonthlyReportAdapter

  given "セラーIDを指定":
    discard

  when_do "アダプターを作成する":
    adapter = newAmazonMonthlyReportAdapter("test-seller-id")

  then_expect "アダプターのsourceIdが正しい":
    assertEqual(adapter.sourceId(), "amazon-monthly-report")

  then_expect "アダプターのsourceNameが正しい":
    assertEqual(adapter.sourceName(), "Amazon月次レポート")

  then_expect "利用可能なストリームが5つある":
    let streams = adapter.availableStreams()
    assertEqual(streams.len, 5, "Should have 5 streams")
    assertTrue("transactions" in streams)
    assertTrue("orders" in streams)
    assertTrue("sales" in streams)
    assertTrue("fees" in streams)
    assertTrue("refunds" in streams)

# Feature: 実際のCSVファイルからのデータ読み込み
scenario "実際のAmazon月次レポートCSVファイルからデータを読み込める":
  var adapter: AmazonMonthlyReportAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/アマゾンデータ/レポート/20235月MonthlyTransaction.csv"

  given "Amazon月次レポートアダプターがある":
    adapter = newAmazonMonthlyReportAdapter()

  given "実際のCSVファイルが存在する":
    assertTrue(fileExists(csvPath), "CSV file should exist")

  when_do "CSVファイルからデータをインポートする":
    records = adapter.importFromCsv(csvPath, "transactions")

  then_expect "データが読み込まれる":
    assertTrue(records.len > 0, "Should have records")
    echo "    Loaded ", records.len, " records"

  then_expect "レコード構造が正しい":
    let firstRecord = records[0]
    assertEqual(firstRecord.sourceId, "amazon-monthly-report")
    assertEqual(firstRecord.stream, "transactions")
    assertTrue(firstRecord.data.hasKey("日付/時間"), "Should have '日付/時間' field")
    assertTrue(firstRecord.data.hasKey("決済番号"), "Should have '決済番号' field")

# Feature: ストリーム別フィルタリング（注文のみ）
scenario "注文データのみをフィルタリングできる":
  var adapter: AmazonMonthlyReportAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/アマゾンデータ/レポート/20235月MonthlyTransaction.csv"

  given "Amazon月次レポートアダプターがある":
    adapter = newAmazonMonthlyReportAdapter()

  when_do "ordersストリームでインポートする":
    records = adapter.importFromCsv(csvPath, "orders")

  then_expect "注文データのみが含まれる":
    assertTrue(records.len > 0, "Should have order records")
    # 全てのレコードでトランザクションの種類が「注文」
    for record in records:
      if record.data.hasKey("トランザクションの種類"):
        let txType = record.data["トランザクションの種類"].getStr()
        assertEqual(txType, "注文", "Transaction type should be '注文'")

# Feature: 売上データのフィルタリング
scenario "売上データのみをフィルタリングできる":
  var adapter: AmazonMonthlyReportAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/アマゾンデータ/レポート/20235月MonthlyTransaction.csv"

  given "Amazon月次レポートアダプターがある":
    adapter = newAmazonMonthlyReportAdapter()

  when_do "salesストリームでインポートする":
    records = adapter.importFromCsv(csvPath, "sales")

  then_expect "売上データのみが含まれる":
    assertTrue(records.len > 0, "Should have sales records")
    # 全てのレコードで合計が正の値
    for record in records:
      if record.data.hasKey("合計"):
        let total = record.data["合計"].getFloat(0.0)
        assertTrue(total > 0.0, "Total should be positive for sales")

# Feature: ストレージとの統合
scenario "Amazon月次データをストレージに保存できる":
  var storage: RawStorage
  var adapter: AmazonMonthlyReportAdapter
  var records: seq[RawDataRecord]
  let csvPath = "/Users/jasagiri/Downloads/アマゾンデータ/レポート/20235月MonthlyTransaction.csv"

  given "ストレージとアダプターが初期化されている":
    storage = createTestDatabase()
    adapter = newAmazonMonthlyReportAdapter()

  when_do "CSVファイルからデータをインポートし、ストレージに保存する":
    # 最初の10件のみ保存（テスト高速化）
    records = adapter.importFromCsv(csvPath, "transactions")
    var savedCount = 0
    for i in 0 ..< min(10, records.len):
      if storage.save(records[i]):
        inc savedCount

  then_expect "データが保存される":
    assertTrue(savedCount > 0, "Should have saved records")
    let dbCount = storage.count("amazon-monthly-report", "transactions")
    assertTrue(dbCount > 0, "Should have records in database")

  # Cleanup
  cleanupTestDatabase(storage)

# ===== テスト結果サマリー =====

echo ""
echo "========================================"
echo "Amazon Monthly Report Test Summary:"
echo "  Total:  ", testCount
echo "  Passed: ", passedCount, " ✓"
echo "  Failed: ", failedCount, if failedCount > 0: " ✗" else: ""
echo "========================================"

if failedCount > 0:
  quit(1)
else:
  echo ""
  echo "All Amazon monthly report tests passed! 🎉"
  quit(0)
