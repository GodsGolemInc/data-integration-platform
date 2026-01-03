## Data Integration Platform - ETL Processor (Kamishiro DBMS Edition)
##
## 神代DBMS統合ETLプロセッサー
## 生データをビジネスデータモデルに変換し、神代DBMSに保存、CDCイベントを発行

import std/[times, json, tables, strutils, sequtils, options, algorithm, hashes, asyncdispatch]
import ../core/models
import ../storage/[raw_storage, kamishiro_storage]
import ../cdc/event_publisher
import ../reconciliation/reconciliation_processor
import business_models

type
  ETLProcessorKamishiro* = ref object
    ## 神代DBMS統合ETLプロセッサー
    rawStorage: RawStorage
    kamishiroStorage: KamishiroStorage
    cdcPublisher: CDCEventPublisher
    productCache: Table[string, ProductMaster]  # SKU -> ProductMaster

proc newETLProcessorKamishiro*(
  rawStorage: RawStorage,
  kamishiroStorage: KamishiroStorage,
  cdcPublisher: CDCEventPublisher
): ETLProcessorKamishiro =
  ## 神代DBMS統合ETLプロセッサーの初期化
  result = ETLProcessorKamishiro(
    rawStorage: rawStorage,
    kamishiroStorage: kamishiroStorage,
    cdcPublisher: cdcPublisher,
    productCache: initTable[string, ProductMaster]()
  )

# ===== Amazon Sales Transaction Transformation =====

proc transformAmazonToSalesTransaction*(
  self: ETLProcessorKamishiro,
  rawData: RawDataRecord
): Option[SalesTransaction] =
  ## Amazon生データをSalesTransactionに変換
  ##
  ## Args:
  ##   rawData: Amazon月次レポートの生データ
  ##
  ## Returns:
  ##   変換されたSalesTransaction（変換失敗時はnone）

  try:
    let data = rawData.data

    # 必須フィールドの存在チェック
    if not data.hasKey("日付/時間") or not data.hasKey("決済番号"):
      return none(SalesTransaction)

    # 日付パース（"2023/05/01 8:48:12 JST" 形式）
    let dateTimeStr = data["日付/時間"].getStr()
    let dateParts = dateTimeStr.split(" ")
    var soldAt: DateTime
    if dateParts.len > 0:
      try:
        soldAt = parse(dateParts[0], "yyyy/M/d")
      except:
        soldAt = now()
    else:
      soldAt = now()

    # SKUと商品名
    let sku = if data.hasKey("SKU"): data["SKU"].getStr() else: ""
    let productName = if data.hasKey("説明"): data["説明"].getStr() else: ""

    # 数量（floatで格納されているのでintに変換）
    let quantity = if data.hasKey("数量"):
                      int(data["数量"].getFloat(0.0))
                    else: 0

    # 金額フィールド
    let grossSales = if data.hasKey("商品売上"): data["商品売上"].getFloat(0.0) else: 0.0
    let commission = if data.hasKey("手数料"): abs(data["手数料"].getFloat(0.0)) else: 0.0
    let fbaFee = if data.hasKey("FBA 手数料"): abs(data["FBA 手数料"].getFloat(0.0)) else: 0.0
    let otherFees = if data.hasKey("トランザクションに関するその他の手数料"):
                      abs(data["トランザクションに関するその他の手数料"].getFloat(0.0))
                    else: 0.0
    let total = if data.hasKey("合計"): data["合計"].getFloat(0.0) else: 0.0

    # 純利益の計算
    let netProfit = total

    # 配送先都道府県
    let shippingPrefecture = if data.hasKey("都道府県"): data["都道府県"].getStr() else: ""

    # マーケットプレイス
    let marketplace = if data.hasKey("Amazon 出品サービス"):
                        data["Amazon 出品サービス"].getStr()
                      else: "Amazon.co.jp"

    # トランザクションID生成
    let settlementId = data["決済番号"].getStr()
    let orderNumber = if data.hasKey("注文番号"): data["注文番号"].getStr() else: ""
    let transactionId = settlementId & "_" & sku

    # 単価計算
    let unitPrice = if quantity > 0: grossSales / float(quantity) else: grossSales

    return some(SalesTransaction(
      transactionId: transactionId,
      orderNumber: orderNumber,
      settlementId: settlementId,
      sku: sku,
      productName: productName,
      soldAt: soldAt,
      quantity: quantity,
      unitPrice: unitPrice,
      grossSales: grossSales,
      commission: commission,
      fbaFee: fbaFee,
      otherFees: otherFees,
      netProfit: netProfit,
      shippingPrefecture: shippingPrefecture,
      marketplace: marketplace,
      createdAt: now()
    ))
  except:
    echo "Error transforming Amazon data: ", getCurrentExceptionMsg()
    return none(SalesTransaction)

# ===== Bank Deposit Transaction Transformation =====

proc transformBankToDepositTransaction*(
  self: ETLProcessorKamishiro,
  rawData: RawDataRecord
): Option[DepositTransaction] =
  ## 銀行明細生データをDepositTransactionに変換
  ##
  ## Args:
  ##   rawData: 銀行明細の生データ
  ##
  ## Returns:
  ##   変換されたDepositTransaction（変換失敗時はnone）

  try:
    let data = rawData.data

    # 必須フィールドの存在チェック
    if not data.hasKey("日付") or not data.hasKey("入金"):
      return none(DepositTransaction)

    # 入金額チェック（入金のみ処理）
    let depositAmount = data["入金"].getFloat(0.0)
    if depositAmount <= 0.0:
      return none(DepositTransaction)

    # 日付パース
    let dateStr = data["日付"].getStr()
    var depositDate: DateTime
    try:
      depositDate = parse(dateStr, "yyyy/M/d")
    except:
      depositDate = now()

    # 銀行情報
    let bankName = if data.hasKey("金融機関"): data["金融機関"].getStr() else: ""
    let branch = if data.hasKey("支店"): data["支店"].getStr() else: ""
    let accountNumber = if data.hasKey("口座番号"): data["口座番号"].getStr() else: ""

    # 摘要（入金元情報）
    let source = if data.hasKey("摘要"): data["摘要"].getStr() else: ""

    # デポジットID生成
    let depositId = $hash(dateStr & source & $depositAmount)

    return some(DepositTransaction(
      depositId: depositId,
      depositDate: depositDate,
      amount: depositAmount,
      source: source,
      bankName: bankName,
      branch: branch,
      accountNumber: accountNumber,
      reconciled: false,
      reconciledSalesIds: @[],
      createdAt: now()
    ))
  except:
    echo "Error transforming bank data: ", getCurrentExceptionMsg()
    return none(DepositTransaction)

# ===== Product Master Generation =====

proc updateProductMaster*(
  self: var ETLProcessorKamishiro,
  salesTx: SalesTransaction
) =
  ## 売上トランザクションから商品マスタを更新
  ##
  ## Args:
  ##   salesTx: 売上トランザクション

  let sku = salesTx.sku
  if sku == "":
    return

  if self.productCache.hasKey(sku):
    # 既存商品の更新
    var product = self.productCache[sku]
    product.totalSalesCount += salesTx.quantity
    product.totalRevenue += salesTx.grossSales
    if salesTx.soldAt > product.lastSoldDate:
      product.lastSoldDate = salesTx.soldAt
    product.updatedAt = now()
    self.productCache[sku] = product
  else:
    # 新規商品の作成
    let asin = ""  # ASINは別途取得が必要
    let category = ""  # カテゴリも別途取得が必要

    self.productCache[sku] = ProductMaster(
      sku: sku,
      asin: asin,
      productName: salesTx.productName,
      category: category,
      price: salesTx.unitPrice,
      lastSoldDate: salesTx.soldAt,
      totalSalesCount: salesTx.quantity,
      totalRevenue: salesTx.grossSales,
      createdAt: now(),
      updatedAt: now()
    )

proc getProductMasters*(self: ETLProcessorKamishiro): seq[ProductMaster] =
  ## 全商品マスタを取得
  result = @[]
  for sku, product in self.productCache:
    result.add(product)

# ===== Sales Aggregation =====

proc aggregateSalesByProduct*(
  self: ETLProcessorKamishiro,
  transactions: seq[SalesTransaction],
  periodStart: DateTime,
  periodEnd: DateTime
): seq[ProductSalesAggregate] =
  ## 商品別売上集計
  ##
  ## Args:
  ##   transactions: 売上トランザクションのシーケンス
  ##   periodStart: 集計期間開始
  ##   periodEnd: 集計期間終了
  ##
  ## Returns:
  ##   商品別集計結果

  # SKU別にグループ化
  var grouped = initTable[string, seq[SalesTransaction]]()
  for tx in transactions:
    if tx.soldAt >= periodStart and tx.soldAt <= periodEnd:
      if not grouped.hasKey(tx.sku):
        grouped[tx.sku] = @[]
      grouped[tx.sku].add(tx)

  # 集計
  result = @[]
  for sku, txs in grouped:
    if txs.len == 0:
      continue

    var totalRevenue = 0.0
    var totalCost = 0.0
    var salesCount = 0
    var prefectureCounts = initTable[string, int]()

    for tx in txs:
      salesCount += tx.quantity
      totalRevenue += tx.grossSales
      totalCost += (tx.commission + tx.fbaFee + tx.otherFees)

      if tx.shippingPrefecture != "":
        if not prefectureCounts.hasKey(tx.shippingPrefecture):
          prefectureCounts[tx.shippingPrefecture] = 0
        prefectureCounts[tx.shippingPrefecture] += tx.quantity

    # 最多販売都道府県
    var topPrefecture = ""
    var maxCount = 0
    for prefecture, count in prefectureCounts:
      if count > maxCount:
        maxCount = count
        topPrefecture = prefecture

    let netProfit = totalRevenue - totalCost
    let avgUnitPrice = if salesCount > 0: totalRevenue / float(salesCount) else: 0.0

    result.add(ProductSalesAggregate(
      sku: sku,
      productName: txs[0].productName,
      periodStart: periodStart,
      periodEnd: periodEnd,
      salesCount: salesCount,
      totalRevenue: totalRevenue,
      totalCost: totalCost,
      netProfit: netProfit,
      averageUnitPrice: avgUnitPrice,
      topPrefecture: topPrefecture,
      salesRank: 0  # ランクは後で設定
    ))

  # 売上順にソート
  result.sort do (a, b: ProductSalesAggregate) -> int:
    cmp(b.totalRevenue, a.totalRevenue)

  # ランク設定
  for i in 0 ..< result.len:
    result[i].salesRank = i + 1

# ===== Period Sales Summary =====

proc summarizeSalesByPeriod*(
  self: ETLProcessorKamishiro,
  transactions: seq[SalesTransaction],
  period: string,
  periodStart: DateTime,
  periodEnd: DateTime
): PeriodSalesSummary =
  ## 期間別売上サマリー
  ##
  ## Args:
  ##   transactions: 売上トランザクション
  ##   period: 期間文字列（YYYY-MM形式）
  ##   periodStart: 期間開始
  ##   periodEnd: 期間終了
  ##
  ## Returns:
  ##   期間別サマリー

  var totalOrders = 0
  var totalRevenue = 0.0
  var totalCosts = 0.0
  var skuRevenue = initTable[string, float]()

  for tx in transactions:
    if tx.soldAt >= periodStart and tx.soldAt <= periodEnd:
      inc totalOrders
      totalRevenue += tx.grossSales
      totalCosts += (tx.commission + tx.fbaFee + tx.otherFees)

      if not skuRevenue.hasKey(tx.sku):
        skuRevenue[tx.sku] = 0.0
      skuRevenue[tx.sku] += tx.grossSales

  # 最売れ筋商品
  var topSellingProduct = ""
  var maxRevenue = 0.0
  for sku, revenue in skuRevenue:
    if revenue > maxRevenue:
      maxRevenue = revenue
      topSellingProduct = sku

  let netProfit = totalRevenue - totalCosts
  let avgOrderValue = if totalOrders > 0: totalRevenue / float(totalOrders) else: 0.0

  return PeriodSalesSummary(
    period: period,
    periodStart: periodStart,
    periodEnd: periodEnd,
    totalOrders: totalOrders,
    totalRevenue: totalRevenue,
    totalCosts: totalCosts,
    netProfit: netProfit,
    topSellingProduct: topSellingProduct,
    averageOrderValue: avgOrderValue
  )

# ===== Advertising Performance Analysis =====

proc analyzeAdvertisingPerformance*(
  self: ETLProcessorKamishiro,
  transactions: seq[SalesTransaction],
  periodStart: DateTime,
  periodEnd: DateTime,
  estimatedAdSpendRatio: float = 0.15  # デフォルト15%の広告費率
): seq[AdvertisingPerformance] =
  ## 広告効果分析
  ##
  ## Args:
  ##   transactions: 売上トランザクション
  ##   periodStart: 分析期間開始
  ##   periodEnd: 分析期間終了
  ##   estimatedAdSpendRatio: 推定広告費率（売上の何%を広告費と仮定するか）
  ##
  ## Returns:
  ##   商品別広告効果分析結果

  # 商品別集計
  let aggregates = self.aggregateSalesByProduct(transactions, periodStart, periodEnd)

  result = @[]
  for agg in aggregates:
    # 広告費推定
    let estimatedAdSpend = agg.totalRevenue * estimatedAdSpendRatio

    # ROI計算（投資収益率）
    let roi = if estimatedAdSpend > 0:
                ((agg.netProfit - estimatedAdSpend) / estimatedAdSpend) * 100.0
              else: 0.0

    # コンバージョン率推定（簡易計算）
    let conversionRate = if agg.salesCount > 0:
                          (float(agg.salesCount) / (float(agg.salesCount) * 10.0)) * 100.0
                        else: 0.0

    # 獲得単価計算
    let costPerAcquisition = if agg.salesCount > 0:
                               estimatedAdSpend / float(agg.salesCount)
                             else: 0.0

    # 推奨広告予算（ROIが正なら増額、負なら減額）
    var recommendAdBudget = estimatedAdSpend
    if roi > 100.0:
      recommendAdBudget *= 1.5  # 50%増額
    elif roi > 50.0:
      recommendAdBudget *= 1.2  # 20%増額
    elif roi < 0:
      recommendAdBudget *= 0.5  # 50%減額

    result.add(AdvertisingPerformance(
      sku: agg.sku,
      productName: agg.productName,
      periodStart: periodStart,
      periodEnd: periodEnd,
      salesCount: agg.salesCount,
      totalRevenue: agg.totalRevenue,
      estimatedAdSpend: estimatedAdSpend,
      roi: roi,
      conversionRate: conversionRate,
      costPerAcquisition: costPerAcquisition,
      recommendAdBudget: recommendAdBudget
    ))

# ===== Full ETL Processing with Kamishiro DBMS & CDC =====

proc processAllData*(self: var ETLProcessorKamishiro): tuple[
  salesTransactions: seq[SalesTransaction],
  depositTransactions: seq[DepositTransaction],
  productMasters: seq[ProductMaster]
] {.async.} =
  ## 全生データを処理してビジネスモデルに変換し、神代DBMSに保存、CDCイベント発行
  ##
  ## Returns:
  ##   変換された全データ

  echo "\n========================================="
  echo "ETL Processing Started (Kamishiro DBMS Edition)"
  echo "========================================="

  var salesTransactions: seq[SalesTransaction] = @[]
  var depositTransactions: seq[DepositTransaction] = @[]

  # Amazon売上データの変換
  echo "\n[1/4] Processing Amazon sales data..."
  let amazonRecords = self.rawStorage.query("amazon-monthly-report", "")
  var amazonCount = 0
  for record in amazonRecords:
    let salesTxOpt = self.transformAmazonToSalesTransaction(record)
    if salesTxOpt.isSome:
      let salesTx = salesTxOpt.get()
      salesTransactions.add(salesTx)
      self.updateProductMaster(salesTx)
      inc amazonCount
  echo "  ✓ Transformed ", amazonCount, " Amazon records"

  # 神代DBMSに保存 & CDCイベント発行
  echo "\n[2/4] Saving to Kamishiro DBMS and publishing CDC events..."
  let vectorIds = self.kamishiroStorage.saveSalesTransactionBatch(salesTransactions)
  echo "  ✓ Saved ", vectorIds.len, " sales transactions to Kamishiro DBMS"

  # CDCイベントバッチ発行
  await self.cdcPublisher.publishSalesTransactionBatch(salesTransactions)
  echo "  ✓ Published ", salesTransactions.len, " CDC events"

  # 銀行明細データの変換
  echo "\n[3/4] Processing bank deposit data..."
  let bankRecords = self.rawStorage.query("bank-statement", "")
  var bankCount = 0
  for record in bankRecords:
    let depositTxOpt = self.transformBankToDepositTransaction(record)
    if depositTxOpt.isSome:
      let depositTx = depositTxOpt.get()
      depositTransactions.add(depositTx)
      inc bankCount
  echo "  ✓ Transformed ", bankCount, " bank records"

  # 神代DBMSに保存 & CDCイベント発行
  let depositVectorIds = self.kamishiroStorage.saveDepositTransactionBatch(depositTransactions)
  echo "  ✓ Saved ", depositVectorIds.len, " deposit transactions to Kamishiro DBMS"

  await self.cdcPublisher.publishDepositTransactionBatch(depositTransactions)
  echo "  ✓ Published ", depositTransactions.len, " CDC deposit events"

  # 商品マスタ保存 & CDCイベント発行
  echo "\n[4/4] Saving product masters..."
  let productMasters = self.getProductMasters()
  let productVectorIds = self.kamishiroStorage.saveProductMasterBatch(productMasters)
  echo "  ✓ Saved ", productVectorIds.len, " product masters to Kamishiro DBMS"

  await self.cdcPublisher.publishProductMasterBatch(productMasters)
  echo "  ✓ Published ", productMasters.len, " CDC product events"

  echo "\n========================================="
  echo "ETL Processing Completed (Kamishiro DBMS + CDC)"
  echo "  Sales Transactions: ", salesTransactions.len
  echo "  Deposit Transactions: ", depositTransactions.len
  echo "  Product Masters: ", productMasters.len
  echo "  Total CDC Events: ", salesTransactions.len + depositTransactions.len + productMasters.len
  echo "========================================="

  return (salesTransactions, depositTransactions, productMasters)

# ===== Full ETL Processing with Reconciliation =====

proc processAllDataWithReconciliation*(self: var ETLProcessorKamishiro): tuple[
  salesTransactions: seq[SalesTransaction],
  depositTransactions: seq[DepositTransaction],
  productMasters: seq[ProductMaster],
  reconciliationMatches: seq[ReconciliationMatch]
] {.async.} =
  ## 全生データを処理してビジネスモデルに変換し、神代DBMSに保存、CDCイベント発行、入金消込処理も実行
  ##
  ## Returns:
  ##   変換された全データと消込マッチング結果

  # 基本的なETL処理を実行
  let (salesTxs, var depositTxs, products) = await self.processAllData()

  # 入金消込処理の実行
  echo "\n========================================="
  echo "Starting Reconciliation Processing"
  echo "========================================="

  var reconciliationProcessor = newReconciliationProcessor(
    self.kamishiroStorage,
    self.cdcPublisher,
    dateToleranceDays = 14,
    amountTolerancePercent = 0.05,
    minMatchScore = 0.7
  )

  # 消込処理実行
  let matches = await reconciliationProcessor.reconcileDeposits(depositTxs, salesTxs)

  # 消込結果を入金トランザクションに適用
  reconciliationProcessor.applyReconciliationResults(depositTxs, matches)

  # 消込済みの入金を神代DBMSに再保存（更新）
  let updatedDepositIds = self.kamishiroStorage.saveDepositTransactionBatch(depositTxs)
  echo "\n✓ Updated ", updatedDepositIds.len, " deposit transactions with reconciliation results"

  return (salesTxs, depositTxs, products, matches)
