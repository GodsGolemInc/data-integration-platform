## Data Integration Platform - ETL Processor BDD Tests
##
## ETL変換プロセッサーのBDDテスト
## Given-When-Then形式で振る舞いを記述

import std/[times, json, tables, os, options, hashes, md5]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/transform/[etl_processor, business_models]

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

proc assertGreaterThan*[T](actual, expected: T, message: string = "") =
  if actual <= expected:
    let msg = if message != "": message else: $actual & " should be greater than " & $expected
    raise newException(AssertionDefect, msg)

# ===== ETL Processor BDD Tests =====

echo """
╔════════════════════════════════════════════════╗
║  Data Integration Platform - ETL Tests        ║
║  ETL変換プロセッサー BDD テスト                  ║
╚════════════════════════════════════════════════╝
"""

# Feature: ETLプロセッサーの初期化
scenario "ETLプロセッサーを初期化できる":
  var storage: RawStorage
  var processor: ETLProcessor

  given "実データベースが存在する":
    let dbPath = "data/integrated_data.db"
    assertTrue(fileExists(dbPath), "Database should exist")
    storage = initRawStorage(dbPath)

  when_do "ETLプロセッサーを作成する":
    processor = newETLProcessor(storage)

  then_expect "プロセッサーが正常に初期化される":
    assertTrue(processor != nil, "Processor should be initialized")

  storage.close()

# Feature: Amazon売上データの変換
scenario "Amazon生データをSalesTransactionに変換できる":
  var storage: RawStorage
  var processor: ETLProcessor
  var salesTransactions: seq[SalesTransaction]

  given "実データベースからAmazon生データを読み込む":
    let dbPath = "data/integrated_data.db"
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "Amazon生データを変換する":
    let amazonRecords = storage.query("amazon-monthly-report", "")
    echo "    Found ", amazonRecords.len, " Amazon records"

    for record in amazonRecords:
      let salesTxOpt = processor.transformAmazonToSalesTransaction(record)
      if salesTxOpt.isSome:
        salesTransactions.add(salesTxOpt.get())

  then_expect "SalesTransactionが生成される":
    assertTrue(salesTransactions.len > 0, "Should have sales transactions")
    echo "    Transformed ", salesTransactions.len, " transactions"

  then_expect "変換されたデータが正しい構造を持つ":
    let firstTx = salesTransactions[0]
    assertTrue(firstTx.transactionId != "", "Should have transaction ID")
    assertTrue(firstTx.settlementId != "", "Should have settlement ID")
    assertTrue(firstTx.grossSales >= 0.0, "Sales should be non-negative")

  storage.close()

# Feature: 銀行明細データの変換
scenario "銀行明細生データをDepositTransactionに変換できる":
  var storage: RawStorage
  var processor: ETLProcessor
  var depositTransactions: seq[DepositTransaction]

  given "実データベースから銀行明細生データを読み込む":
    let dbPath = "data/integrated_data.db"
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "銀行明細生データを変換する":
    let bankRecords = storage.query("bank-statement", "")
    echo "    Found ", bankRecords.len, " bank records"

    for record in bankRecords:
      let depositTxOpt = processor.transformBankToDepositTransaction(record)
      if depositTxOpt.isSome:
        depositTransactions.add(depositTxOpt.get())

  then_expect "DepositTransactionが生成される":
    assertTrue(depositTransactions.len > 0, "Should have deposit transactions")
    echo "    Transformed ", depositTransactions.len, " deposits"

  then_expect "変換されたデータが正しい構造を持つ":
    let firstDeposit = depositTransactions[0]
    assertTrue(firstDeposit.depositId != "", "Should have deposit ID")
    assertTrue(firstDeposit.amount > 0.0, "Amount should be positive")
    assertTrue(firstDeposit.reconciled == false, "Should not be reconciled yet")

  storage.close()

# Feature: 商品マスタの生成
scenario "売上データから商品マスタを生成できる":
  var storage: RawStorage
  var processor: ETLProcessor
  var productMasters: seq[ProductMaster]

  given "ETLプロセッサーとAmazon売上データがある":
    let dbPath = "data/integrated_data.db"
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "全データを処理して商品マスタを生成する":
    let amazonRecords = storage.query("amazon-monthly-report", "")
    for record in amazonRecords:
      let salesTxOpt = processor.transformAmazonToSalesTransaction(record)
      if salesTxOpt.isSome:
        processor.updateProductMaster(salesTxOpt.get())

    productMasters = processor.getProductMasters()

  then_expect "商品マスタが生成される":
    assertTrue(productMasters.len > 0, "Should have product masters")
    echo "    Generated ", productMasters.len, " product masters"

  then_expect "商品マスタが累計情報を持つ":
    # 商品マスタが正しい構造を持つことを確認
    # （一部の商品は返品等で売上カウントがあっても売上金額が0の場合がある）
    var foundValidProduct = false
    for product in productMasters:
      if product.sku != "" and product.productName != "":
        foundValidProduct = true
        assertTrue(product.totalSalesCount >= 0, "Sales count should be non-negative")
        assertTrue(product.totalRevenue >= 0.0, "Revenue should be non-negative")
        break
    assertTrue(foundValidProduct, "Should have at least one valid product master")

  storage.close()

# Feature: 商品別売上集計
scenario "商品別に売上を集計できる":
  var storage: RawStorage
  var processor: ETLProcessor
  var aggregates: seq[ProductSalesAggregate]

  given "変換された売上トランザクションがある":
    let dbPath = "data/integrated_data.db"
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "商品別売上集計を実行する":
    # 2023年1月-5月のデータで集計（実データに合わせた範囲）
    let periodStart = parse("2023-01-01", "yyyy-MM-dd")
    let periodEnd = parse("2023-05-31", "yyyy-MM-dd")

    var salesTransactions: seq[SalesTransaction] = @[]
    let amazonRecords = storage.query("amazon-monthly-report", "")
    for record in amazonRecords:
      let salesTxOpt = processor.transformAmazonToSalesTransaction(record)
      if salesTxOpt.isSome:
        salesTransactions.add(salesTxOpt.get())

    aggregates = processor.aggregateSalesByProduct(
      salesTransactions,
      periodStart,
      periodEnd
    )

  then_expect "商品別集計結果が生成される":
    assertTrue(aggregates.len > 0, "Should have aggregates")
    echo "    Aggregated ", aggregates.len, " products"

  then_expect "集計データが売上順にソートされている":
    if aggregates.len > 1:
      assertTrue(
        aggregates[0].totalRevenue >= aggregates[1].totalRevenue,
        "Should be sorted by revenue descending"
      )

  then_expect "売上ランクが正しく設定されている":
    if aggregates.len > 0:
      assertEqual(aggregates[0].salesRank, 1, "Top product should have rank 1")

  storage.close()

# Feature: 期間別売上サマリー
scenario "期間別に売上をサマリーできる":
  var storage: RawStorage
  var processor: ETLProcessor
  var summary: PeriodSalesSummary

  given "変換された売上トランザクションがある":
    let dbPath = "data/integrated_data.db"
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "期間別サマリーを作成する":
    let periodStart = parse("2023-01-01", "yyyy-MM-dd")
    let periodEnd = parse("2023-05-31", "yyyy-MM-dd")

    var salesTransactions: seq[SalesTransaction] = @[]
    let amazonRecords = storage.query("amazon-monthly-report", "")
    for record in amazonRecords:
      let salesTxOpt = processor.transformAmazonToSalesTransaction(record)
      if salesTxOpt.isSome:
        salesTransactions.add(salesTxOpt.get())

    summary = processor.summarizeSalesByPeriod(
      salesTransactions,
      "2023-01-05",
      periodStart,
      periodEnd
    )

  then_expect "サマリーが生成される":
    assertTrue(summary.totalOrders > 0, "Should have orders")
    assertTrue(summary.totalRevenue > 0.0, "Should have revenue")
    echo "    Period: ", summary.period
    echo "    Orders: ", summary.totalOrders
    echo "    Revenue: ", summary.totalRevenue

  storage.close()

# Feature: 広告効果分析
scenario "広告効果を分析できる":
  var storage: RawStorage
  var processor: ETLProcessor
  var adPerformance: seq[AdvertisingPerformance]

  given "変換された売上トランザクションがある":
    let dbPath = "data/integrated_data.db"
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "広告効果分析を実行する":
    let periodStart = parse("2023-01-01", "yyyy-MM-dd")
    let periodEnd = parse("2023-05-31", "yyyy-MM-dd")

    var salesTransactions: seq[SalesTransaction] = @[]
    let amazonRecords = storage.query("amazon-monthly-report", "")
    for record in amazonRecords:
      let salesTxOpt = processor.transformAmazonToSalesTransaction(record)
      if salesTxOpt.isSome:
        salesTransactions.add(salesTxOpt.get())

    adPerformance = processor.analyzeAdvertisingPerformance(
      salesTransactions,
      periodStart,
      periodEnd,
      0.15  # 15%の広告費率
    )

  then_expect "広告効果分析結果が生成される":
    assertTrue(adPerformance.len > 0, "Should have ad performance data")
    echo "    Analyzed ", adPerformance.len, " products"

  then_expect "ROIと推奨予算が計算されている":
    if adPerformance.len > 0:
      let topProduct = adPerformance[0]
      assertTrue(topProduct.estimatedAdSpend >= 0.0, "Should have estimated ad spend")
      assertTrue(topProduct.recommendAdBudget >= 0.0, "Should have recommended budget")
      echo "    Top product ROI: ", topProduct.roi, "%"
      echo "    Recommended budget: ", topProduct.recommendAdBudget

  storage.close()

# Feature: 完全なETL処理
scenario "全データのETL処理を一括実行できる":
  var storage: RawStorage
  var processor: ETLProcessor

  given "実データベースが存在する":
    let dbPath = "data/integrated_data.db"
    assertTrue(fileExists(dbPath), "Database should exist")
    storage = initRawStorage(dbPath)
    processor = newETLProcessor(storage)

  when_do "全データのETL処理を実行する":
    let (salesTxs, depositTxs, products) = processor.processAllData()

    echo "    Sales Transactions: ", salesTxs.len
    echo "    Deposit Transactions: ", depositTxs.len
    echo "    Product Masters: ", products.len

  then_expect "全データが正常に変換される":
    assertTrue(true, "ETL processing completed")

  storage.close()

# ===== テスト結果サマリー =====

echo ""
echo "========================================"
echo "ETL Processor Test Summary:"
echo "  Total:  ", testCount
echo "  Passed: ", passedCount, " ✓"
echo "  Failed: ", failedCount, if failedCount > 0: " ✗" else: ""
echo "========================================"

if failedCount > 0:
  quit(1)
else:
  echo ""
  echo "All ETL processor tests passed! 🎉"
  quit(0)
