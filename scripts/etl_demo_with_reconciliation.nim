## Data Integration Platform - ETL Demo with Reconciliation
##
## ETLデモ + 入金消込処理
## 生データをビジネスモデルに変換し、入金消込を実行

import std/[times, json, tables, os, strutils]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/transform/[etl_processor, business_models]
import ../src/reconciliation/reconciliation_processor_standalone

# データベースパス
const RAW_DB_PATH = "data/integrated_data.db"

proc displayProductMasters(products: seq[ProductMaster]) =
  ## 商品マスタを表示
  echo "\n========================================="
  echo "📦 商品マスタ一覧"
  echo "========================================="

  for i, product in products:
    echo "\n[\", i + 1, \"] \", product.productName
    echo \"  SKU: \", product.sku
    echo \"  累計販売数: \", product.totalSalesCount, \" 個\"
    echo \"  累計売上: ¥\", product.totalRevenue.formatFloat(ffDecimal, 0)
    echo \"  平均単価: ¥\", product.price.formatFloat(ffDecimal, 0)
    echo \"  最終販売日: \", product.lastSoldDate.format(\"yyyy-MM-dd\")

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

proc main() =
  echo """
╔═══════════════════════════════════════════════╗
║  Data Integration Platform - ETL Demo        ║
║  入金消込処理統合版                          ║
╚═══════════════════════════════════════════════╝
"""

  # データベース確認
  if not fileExists(RAW_DB_PATH):
    echo "エラー: データベースが見つかりません: ", RAW_DB_PATH
    echo "先に scripts/import_data.nim を実行してデータをインポートしてください。"
    quit(1)

  # ストレージ初期化
  echo "\n[Step 1/5] データベース接続中..."
  let rawStorage = initRawStorage(RAW_DB_PATH)
  echo "  ✓ 生データストレージ接続完了"

  try:
    echo "\n[Step 2/5] ETL処理実行中..."
    var processor = newETLProcessor(rawStorage)
    let (salesTxs, depositTxs, products) = processor.processAllData()
    echo "  ✓ ETL処理完了"
    echo "    売上: ", salesTxs.len, " 件"
    echo "    入金: ", depositTxs.len, " 件"
    echo "    商品: ", products.len, " 件"

    # 商品マスタの表示
    echo "\n[Step 3/5] 商品マスタ表示"
    displayProductMasters(products)

    # 入金消込処理
    echo "\n[Step 4/5] 入金消込処理実行中..."
    var reconProcessor = newReconciliationProcessor(
      dateToleranceDays = 14,
      amountTolerancePercent = 0.05,
      minMatchScore = 0.7
    )

    var depositTxsMut = depositTxs  # mutableコピー
    let matches = reconProcessor.reconcileDeposits(depositTxsMut, salesTxs)

    # 消込結果を適用
    reconProcessor.applyReconciliationResults(depositTxsMut, matches)
    echo "  ✓ 入金消込処理完了"

    # 消込結果表示
    echo "\n[Step 5/5] 入金消込結果表示"
    displayReconciliationResults(matches, depositTxsMut)

    # サマリー出力
    echo "\n"
    echo "========================================="
    echo "✅ ETLデモ完了 (入金消込統合版)"
    echo "========================================="
    echo "変換データサマリー:"
    echo "  - 売上トランザクション: ", salesTxs.len, " 件"
    echo "  - 入金トランザクション: ", depositTxsMut.len, " 件"
    echo "  - 商品マスタ: ", products.len, " 件"
    echo ""

    # 消込統計
    let successMatches = matches.filterIt(it.matchScore >= 0.7)
    let totalDepositAmount = depositTxsMut.mapIt(it.amount).foldl(a + b, 0.0)
    let reconciledAmount = successMatches.mapIt(it.matchedSalesTotal).foldl(a + b, 0.0)
    echo "入金消込統計:"
    echo "  - 消込成功: ", successMatches.len, " 件"
    echo "  - 消込失敗: ", matches.len - successMatches.len, " 件"
    echo "  - 消込金額: ¥", reconciledAmount.formatFloat(ffDecimal, 0)
    echo "  - 消込率: ", (reconciledAmount / totalDepositAmount * 100.0).formatFloat(ffDecimal, 1), "%"
    echo ""
    echo "入金消込機能:"
    echo "  ✓ 自動マッチング (1:1 & 1:N)"
    echo "  ✓ 日付・金額スコアリング"
    echo "  ✓ 消込結果の適用"
    echo ""
    echo "次のステップ:"
    echo "  1. ダッシュボードUI実装"
    echo "  2. 手動消込機能（未消込データ向け）"
    echo "  3. ダッシュボードAPIの実装"
    echo "========================================="

  finally:
    # ストレージをクローズ
    rawStorage.close()
    echo "\nデータベース接続を終了しました"

# メイン実行
when isMainModule:
  main()
