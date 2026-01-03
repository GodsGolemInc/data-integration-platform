## Data Integration Platform - ETL Demo Script
##
## ETL変換処理のデモンストレーション
## 生データをビジネスモデルに変換し、各種分析を実行

import std/[times, json, tables, os, strutils]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/transform/[etl_processor, business_models]

# データベースパス
const DB_PATH = "data/integrated_data.db"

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

proc main() =
  echo """
╔═══════════════════════════════════════════════╗
║  Data Integration Platform - ETL Demo        ║
║  ETL変換・分析デモンストレーション              ║
╚═══════════════════════════════════════════════╝
"""

  # データベース確認
  if not fileExists(DB_PATH):
    echo "エラー: データベースが見つかりません: ", DB_PATH
    echo "先に scripts/import_data.nim を実行してデータをインポートしてください。"
    quit(1)

  # ストレージとETLプロセッサーの初期化
  echo "\n[Step 1/5] データベース接続中..."
  let storage = initRawStorage(DB_PATH)
  var processor = newETLProcessor(storage)

  try:
    # 全データのETL処理
    echo "\n[Step 2/5] ETL処理実行中..."
    let (salesTxs, depositTxs, products) = processor.processAllData()

    # 商品マスタの表示
    echo "\n[Step 3/5] 商品マスタ表示"
    displayProductMasters(products)

    # 分析期間設定
    let periodStart = parse("2023-01-01", "yyyy-MM-dd")
    let periodEnd = parse("2023-05-31", "yyyy-MM-dd")

    # 商品別売上集計
    echo "\n[Step 4/5] 商品別売上集計実行中..."
    let aggregates = processor.aggregateSalesByProduct(salesTxs, periodStart, periodEnd)
    displaySalesAggregate(aggregates)

    # 期間別サマリー
    echo "\n[Step 4/5] 期間別サマリー作成中..."
    let summary = processor.summarizeSalesByPeriod(salesTxs, "2023年1-5月", periodStart, periodEnd)
    displayPeriodSummary(summary)

    # 広告効果分析
    echo "\n[Step 5/5] 広告効果分析実行中..."
    let adPerformance = processor.analyzeAdvertisingPerformance(salesTxs, periodStart, periodEnd, 0.15)
    displayAdvertisingPerformance(adPerformance)

    # 入金サマリー
    displayDepositSummary(depositTxs)

    # サマリー出力
    echo "\n"
    echo "========================================="
    echo "✅ ETLデモ完了"
    echo "========================================="
    echo "変換データサマリー:"
    echo "  - 売上トランザクション: ", salesTxs.len, " 件"
    echo "  - 入金トランザクション: ", depositTxs.len, " 件"
    echo "  - 商品マスタ: ", products.len, " 件"
    echo "  - 売上集計（商品別）: ", aggregates.len, " 件"
    echo ""
    echo "次のステップ:"
    echo "  1. 入金消込処理の実装"
    echo "  2. ダッシュボードAPI開発"
    echo "  3. フロントエンドUI開発"
    echo "========================================="

  finally:
    # ストレージをクローズ
    storage.close()
    echo "\nデータベース接続を終了しました"

# メイン実行
when isMainModule:
  main()
