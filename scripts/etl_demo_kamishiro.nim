## Data Integration Platform - ETL Demo Script (Kamishiro DBMS Edition)
##
## 神代DBMS + CDC統合ETLデモ
## 生データをビジネスモデルに変換し、神代DBMSに保存、CDCイベント配信

import std/[times, json, tables, os, strutils, asyncdispatch]
import ../src/core/[models, registry, ports]
import ../src/storage/[raw_storage, kamishiro_storage]
import ../src/cdc/event_publisher
import ../src/transform/[etl_processor_kamishiro, business_models]
import ../src/reconciliation/reconciliation_processor

# データベースパス
const RAW_DB_PATH = "data/integrated_data.db"
const KAMISHIRO_DATA_PATH = "data/kamishiro"

proc displayProductMasters(products: seq[ProductMaster]) =
  ## 商品マスタを表示
  echo "\n========================================="
  echo "📦 商品マスタ一覧"
  echo "========================================="

  for i, product in products:
    echo "\n[", i + 1, "] ", product.productName
    echo "  SKU: ", product.sku
    echo "  累計販売数: ", product.totalSalesCount, " 個"
    echo "  累計売上: ¥", product.totalRevenue.formatFloat(ffDecimal, 0)
    echo "  平均単価: ¥", product.price.formatFloat(ffDecimal, 0)
    echo "  最終販売日: ", product.lastSoldDate.format("yyyy-MM-dd")

proc displaySalesAggregate(aggregates: seq[ProductSalesAggregate]) =
  ## 商品別売上集計を表示
  echo "\n========================================="
  echo "📊 商品別売上集計（売上順）"
  echo "========================================="

  for agg in aggregates:
    echo "\n[", agg.salesRank, "] ", agg.productName, " (", agg.sku, ")"
    echo "  販売数量: ", agg.salesCount, " 個"
    echo "  売上金額: ¥", agg.totalRevenue.formatFloat(ffDecimal, 0)
    echo "  総コスト: ¥", agg.totalCost.formatFloat(ffDecimal, 0)
    echo "  純利益: ¥", agg.netProfit.formatFloat(ffDecimal, 0)
    echo "  平均単価: ¥", agg.averageUnitPrice.formatFloat(ffDecimal, 0)
    if agg.topPrefecture != "":
      echo "  最多販売地域: ", agg.topPrefecture

proc displayPeriodSummary(summary: PeriodSalesSummary) =
  ## 期間別サマリーを表示
  echo "\n========================================="
  echo "📈 期間別売上サマリー"
  echo "========================================="

  echo "\n期間: ", summary.period
  echo "期間: ", summary.periodStart.format("yyyy-MM-dd"), " ~ ", summary.periodEnd.format("yyyy-MM-dd")
  echo ""
  echo "注文数: ", summary.totalOrders, " 件"
  echo "総売上: ¥", summary.totalRevenue.formatFloat(ffDecimal, 0)
  echo "総コスト: ¥", summary.totalCosts.formatFloat(ffDecimal, 0)
  echo "純利益: ¥", summary.netProfit.formatFloat(ffDecimal, 0)
  echo "平均注文額: ¥", summary.averageOrderValue.formatFloat(ffDecimal, 0)
  echo "最売れ筋商品: ", summary.topSellingProduct

proc displayAdvertisingPerformance(adPerfs: seq[AdvertisingPerformance]) =
  ## 広告効果分析を表示
  echo "\n========================================="
  echo "📣 広告効果分析"
  echo "========================================="

  for i, adPerf in adPerfs:
    echo "\n[", i + 1, "] ", adPerf.productName, " (", adPerf.sku, ")"
    echo "  販売数量: ", adPerf.salesCount, " 個"
    echo "  売上金額: ¥", adPerf.totalRevenue.formatFloat(ffDecimal, 0)
    echo "  推定広告費: ¥", adPerf.estimatedAdSpend.formatFloat(ffDecimal, 0), " (売上の15%)"
    echo "  ROI: ", adPerf.roi.formatFloat(ffDecimal, 2), "%"
    echo "  推奨広告予算: ¥", adPerf.recommendAdBudget.formatFloat(ffDecimal, 0)

    if adPerf.roi > 100.0:
      echo "  💡 高ROI！広告予算増額を推奨"
    elif adPerf.roi > 50.0:
      echo "  ✅ 良好なROI"
    elif adPerf.roi > 0:
      echo "  ⚠️  ROI改善の余地あり"
    else:
      echo "  ❌ 広告費削減を推奨"

proc displayDepositSummary(deposits: seq[DepositTransaction]) =
  ## 入金サマリーを表示
  echo "\n========================================="
  echo "💰 入金トランザクション概要"
  echo "========================================="

  var totalDeposits = 0.0
  var reconciledCount = 0
  var unreconciledCount = 0

  for deposit in deposits:
    totalDeposits += deposit.amount
    if deposit.reconciled:
      inc reconciledCount
    else:
      inc unreconciledCount

  echo "\n入金件数: ", deposits.len, " 件"
  echo "入金総額: ¥", totalDeposits.formatFloat(ffDecimal, 0)
  echo "消込済み: ", reconciledCount, " 件"
  echo "未消込: ", unreconciledCount, " 件"

  if unreconciledCount > 0:
    echo "\n⚠️  未消込の入金があります。入金消込処理を実行してください。"

proc displayCDCStats(publisher: CDCEventPublisher) =
  ## CDC統計情報を表示
  echo "\n========================================="
  echo "📡 CDC イベント配信統計"
  echo "========================================="

  let stats = publisher.getStats()
  echo "\nCDC有効: ", stats["enabled"].getBool
  echo "配信イベント総数: ", stats["totalEventsPublished"].getInt
  echo "ストリーム数: ", stats["streams"].getInt

  echo "\nストリーム一覧:"
  for stream in stats["streamNames"]:
    echo "  - ", stream.getStr

proc displayKamishiroStats(storage: KamishiroStorage) =
  ## 神代DBMS統計情報を表示
  echo "\n========================================="
  echo "🌊 神代DBMS ストレージ統計"
  echo "========================================="

  let stats = storage.getStats()
  echo "\nバージョン: ", stats["version"].getStr
  echo "アーキテクチャ: ", stats["architecture"].getStr
  echo "コレクション数: ", stats["collections"].getInt
  echo "総ベクトル数: ", stats["totalVectors"].getInt

  echo "\nコレクション:"
  let collections = stats["collections"]
  echo "  - 売上: ", collections["sales"].getStr
  echo "  - 入金: ", collections["deposits"].getStr
  echo "  - 商品: ", collections["products"].getStr
  echo "  - 集計: ", collections["aggregates"].getStr

  echo "\n神代DBMS 10モード統合:"
  let modes = stats["modes"]
  let egisonMode = modes["egison_patterns"]
  echo "  ✓ egison-patterns v", egisonMode["version"].getStr, " (有効: ", egisonMode["enabled"].getBool, ")"

  let cusinartMode = modes["cusinart_runtime"]
  echo "  ✓ cusinart-runtime v", cusinartMode["version"].getStr, " (有効: ", cusinartMode["enabled"].getBool, ")"

  let loquatMode = modes["loquat_kernel"]
  echo "  ✓ loquat-kernel v", loquatMode["version"].getStr, " (有効: ", loquatMode["enabled"].getBool, ")"

proc displayReconciliationResults(matches: seq[ReconciliationMatch], deposits: seq[DepositTransaction]) =
  ## 入金消込結果を表示
  echo "\n========================================="
  echo "🔗 入金消込結果"
  echo "========================================="

  let successMatches = matches.filterIt(it.matchScore >= 0.7)
  let failedMatches = matches.filterIt(it.matchScore < 0.7)

  echo "\n✓ 成功した消込: ", successMatches.len, " 件"
  echo "✗ 失敗した消込: ", failedMatches.len, " 件"

  # 成功した消込の詳細
  if successMatches.len > 0:
    echo "\n--- 成功した消込 ---"
    for i, match in successMatches:
      echo "\n[", i + 1, "] 入金ID: ", match.depositId
      echo "  入金額: ¥", match.depositAmount.formatFloat(ffDecimal, 0)
      echo "  マッチした売上数: ", match.matchedSalesIds.len
      echo "  売上合計: ¥", match.matchedSalesTotal.formatFloat(ffDecimal, 0)
      echo "  差額: ¥", abs(match.depositAmount - match.matchedSalesTotal).formatFloat(ffDecimal, 0)
      echo "  マッチング方法: ", match.matchMethod
      echo "  スコア: ", match.matchScore.formatFloat(ffDecimal, 3)

  # 失敗した消込の詳細
  if failedMatches.len > 0:
    echo "\n--- 未消込の入金 ---"
    for i, match in failedMatches:
      echo "\n[", i + 1, "] 入金ID: ", match.depositId
      echo "  入金額: ¥", match.depositAmount.formatFloat(ffDecimal, 0)
      echo "  理由: マッチングスコア不足 (", match.matchScore.formatFloat(ffDecimal, 3), " < 0.7)"
      echo "  ⚠️  手動での確認が必要です"

  # 消込サマリー
  echo "\n--- 消込サマリー ---"
  let totalDepositAmount = deposits.mapIt(it.amount).foldl(a + b, 0.0)
  let reconciledAmount = successMatches.mapIt(it.matchedSalesTotal).foldl(a + b, 0.0)
  let unreconciledAmount = totalDepositAmount - reconciledAmount

  echo "入金総額: ¥", totalDepositAmount.formatFloat(ffDecimal, 0)
  echo "消込済み: ¥", reconciledAmount.formatFloat(ffDecimal, 0)
  echo "未消込: ¥", unreconciledAmount.formatFloat(ffDecimal, 0)
  echo "消込率: ", (reconciledAmount / totalDepositAmount * 100.0).formatFloat(ffDecimal, 1), "%"

proc main() {.async.} =
  echo """
╔═══════════════════════════════════════════════╗
║  Data Integration Platform - ETL Demo        ║
║  神代DBMS + CDC統合版                         ║
╚═══════════════════════════════════════════════╝
"""

  # データベース確認
  if not fileExists(RAW_DB_PATH):
    echo "エラー: データベースが見つかりません: ", RAW_DB_PATH
    echo "先に scripts/import_data.nim を実行してデータをインポートしてください。"
    quit(1)

  # ストレージ初期化
  echo "\n[Step 1/6] データベース接続中..."
  let rawStorage = initRawStorage(RAW_DB_PATH)
  echo "  ✓ 生データストレージ接続完了"

  echo "\n[Step 2/6] 神代DBMSストレージ初期化..."
  let kamishiroStorage = initKamishiroStorage(KAMISHIRO_DATA_PATH)
  echo "  ✓ 神代DBMSストレージ初期化完了"

  echo "\n[Step 3/6] CDCイベントパブリッシャー初期化..."
  let cdcPublisher = initCDCEventPublisher(kamishiroStorage.db)
  echo "  ✓ CDCイベントパブリッシャー初期化完了"

  try:
    echo "\n[Step 4/7] ETL処理 + 入金消込実行中（神代DBMS + CDC）..."
    var processor = newETLProcessorKamishiro(rawStorage, kamishiroStorage, cdcPublisher)
    let (salesTxs, depositTxs, products, matches) = await processor.processAllDataWithReconciliation()
    echo "  ✓ ETL処理 + 入金消込完了"

    # 商品マスタの表示
    echo "\n[Step 5/6] 商品マスタ表示"
    displayProductMasters(products)

    # 分析期間設定
    let periodStart = parse("2023-01-01", "yyyy-MM-dd")
    let periodEnd = parse("2023-05-31", "yyyy-MM-dd")

    # 商品別売上集計
    echo "\n[Step 6/6] 商品別売上集計実行中..."
    let aggregates = processor.aggregateSalesByProduct(salesTxs, periodStart, periodEnd)
    displaySalesAggregate(aggregates)

    # 期間別サマリー
    echo "\n[分析] 期間別サマリー作成中..."
    let summary = processor.summarizeSalesByPeriod(salesTxs, "2023年1-5月", periodStart, periodEnd)
    displayPeriodSummary(summary)

    # 広告効果分析
    echo "\n[分析] 広告効果分析実行中..."
    let adPerformance = processor.analyzeAdvertisingPerformance(salesTxs, periodStart, periodEnd, 0.15)
    displayAdvertisingPerformance(adPerformance)

    # 入金サマリー
    displayDepositSummary(depositTxs)

    # 入金消込結果表示
    displayReconciliationResults(matches, depositTxs)

    # CDC統計表示
    displayCDCStats(cdcPublisher)

    # 神代DBMS統計表示
    displayKamishiroStats(kamishiroStorage)

    # サマリー出力
    echo "\n"
    echo "========================================="
    echo "✅ ETLデモ完了 (神代DBMS + CDC + 入金消込統合版)"
    echo "========================================="
    echo "変換データサマリー:"
    echo "  - 売上トランザクション: ", salesTxs.len, " 件"
    echo "  - 入金トランザクション: ", depositTxs.len, " 件"
    echo "  - 商品マスタ: ", products.len, " 件"
    echo "  - 売上集計（商品別）: ", aggregates.len, " 件"
    echo ""

    # 消込統計
    let successMatches = matches.filterIt(it.matchScore >= 0.7)
    let totalDepositAmount = depositTxs.mapIt(it.amount).foldl(a + b, 0.0)
    let reconciledAmount = successMatches.mapIt(it.matchedSalesTotal).foldl(a + b, 0.0)
    echo "入金消込統計:"
    echo "  - 消込成功: ", successMatches.len, " 件"
    echo "  - 消込失敗: ", matches.len - successMatches.len, " 件"
    echo "  - 消込金額: ¥", reconciledAmount.formatFloat(ffDecimal, 0)
    echo "  - 消込率: ", (reconciledAmount / totalDepositAmount * 100.0).formatFloat(ffDecimal, 1), "%"
    echo ""

    echo "神代DBMS統合機能:"
    echo "  ✓ 10モード統合データベース (854,273+ ops/sec)"
    echo "  ✓ ベクトル・グラフ統合ストレージ"
    echo "  ✓ パターン駆動インデックス (egison-patterns)"
    echo "  ✓ 分散アクター実行 (cusinart-runtime)"
    echo "  ✓ システム最適化 (loquat-kernel)"
    echo ""
    echo "CDC統合機能:"
    echo "  ✓ リアルタイムデータ変更イベント配信"
    echo "  ✓ ストリーミングAPI統合"
    echo "  ✓ マイクロサービス間データ同期"
    echo "  ✓ 入金消込イベント配信"
    echo ""
    echo "入金消込機能:"
    echo "  ✓ 自動マッチング (1:1 & 1:N)"
    echo "  ✓ 日付・金額スコアリング"
    echo "  ✓ 消込結果のCDC配信"
    echo ""
    echo "次のステップ:"
    echo "  1. ダッシュボードがCDCイベントを購読"
    echo "  2. リアルタイムUI更新の実装"
    echo "  3. 手動消込UIの実装（未消込データ向け）"
    echo "  4. ダッシュボードAPIの実装"
    echo "========================================="

  finally:
    # ストレージをクローズ
    rawStorage.close()
    kamishiroStorage.close()
    echo "\nデータベース接続を終了しました"

# メイン実行
when isMainModule:
  waitFor main()
