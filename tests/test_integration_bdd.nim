## Data Integration Platform - Integration BDD Tests
##
## ストレージ + アダプター の統合テスト
## Given-When-Then形式で振る舞いを記述

import std/[times, json, tables, os, options, hashes, md5]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/adapters/e_commerce/amazon_seller_central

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
  let testDbPath = "test_integration_" & $epochTime() & ".db"
  result = initRawStorage(testDbPath)

proc cleanupTestDatabase(storage: RawStorage) =
  ## テストデータベースをクリーンアップ
  storage.close()
  if fileExists(storage.dbPath):
    removeFile(storage.dbPath)

# ===== Integration BDD Tests =====

echo """
╔════════════════════════════════════════════════╗
║  Data Integration Platform - Integration Tests ║
║  統合テスト (Storage + Adapter)                 ║
╚════════════════════════════════════════════════╝
"""

# Feature: アダプター登録
scenario "アダプターを登録すると、利用可能なソース一覧に表示される":
  var adapter: AmazonSellerCentralAdapter

  given "Amazon Seller Central アダプターがある":
    adapter = newAmazonSellerCentralAdapter("test-api-key", "test-seller-id")

  when_do "アダプターをレジストリに登録する":
    clearRegistry()  # テスト用にクリア
    registerAdapter(adapter)

  then_expect "レジストリにアダプターが登録される":
    assertEqual(adapterCount(), 1, "Adapter count should be 1")

  then_expect "ソースIDで検索できる":
    let foundAdapter = getAdapter("amazon-seller-central")
    assertTrue(isSome(foundAdapter), "Adapter should be found")
    let adapterObj = get(foundAdapter)
    assertEqual(adapterObj.sourceId(), "amazon-seller-central")

# Feature: ストレージとアダプターの統合
scenario "アダプターのデータをストレージに保存できる":
  var storage: RawStorage
  var adapter: AmazonSellerCentralAdapter
  var sampleData: seq[JsonNode]

  given "ストレージとアダプターが初期化されている":
    storage = createTestDatabase()
    adapter = newAmazonSellerCentralAdapter()

  given "サンプルデータがある":
    sampleData = @[
      %* {"order_id": "001", "product": "テスト商品A", "amount": 1000},
      %* {"order_id": "002", "product": "テスト商品B", "amount": 2000}
    ]

  when_do "データをストレージに保存する":
    for item in sampleData:
      let checksum = $toMD5($item)

      var metadata = initTable[string, string]()
      metadata["source"] = adapter.sourceId()
      metadata["stream"] = "orders"

      let record = RawDataRecord(
        id: $hash(checksum & $now()),
        sourceId: adapter.sourceId(),
        stream: "orders",
        data: item,
        metadata: metadata,
        importedAt: now(),
        checksum: checksum
      )

      discard storage.save(record)

  then_expect "保存されたデータを取得できる":
    let records = storage.query(adapter.sourceId(), "orders")
    assertEqual(records.len, 2, "Should have 2 records")

  then_expect "データ内容が正しい":
    assertEqual(records[0].sourceId, "amazon-seller-central")
    assertEqual(records[0].stream, "orders")

  # Cleanup
  cleanupTestDatabase(storage)

# Feature: アダプター情報の取得
scenario "登録されたアダプターの情報を一覧表示できる":
  var adapter: AmazonSellerCentralAdapter
  var sources: seq[DataSource]

  given "Amazon Seller Central アダプターが登録されている":
    clearRegistry()
    adapter = newAmazonSellerCentralAdapter("test-key", "test-seller")
    registerAdapter(adapter)

  when_do "利用可能なアダプター一覧を取得する":
    sources = listAvailableAdapters()

  then_expect "アダプター情報が取得できる":
    assertEqual(sources.len, 1, "Should have 1 adapter")
    assertEqual(sources[0].sourceId, "amazon-seller-central")
    assertEqual(sources[0].name, "Amazon Seller Central")

  then_expect "利用可能なストリーム一覧が含まれる":
    assertTrue(sources[0].availableStreams.len > 0, "Should have available streams")
    assertTrue("orders" in sources[0].availableStreams, "Should have 'orders' stream")

# ===== テスト結果サマリー =====

echo ""
echo "========================================"
echo "Integration Test Summary:"
echo "  Total:  ", testCount
echo "  Passed: ", passedCount, " ✓"
echo "  Failed: ", failedCount, if failedCount > 0: " ✗" else: ""
echo "========================================"

if failedCount > 0:
  quit(1)
else:
  echo ""
  echo "All integration tests passed! 🎉"
  quit(0)
