## Data Integration Platform - Import Existing Data Script
##
## 既存の銀行明細とAmazonデータをインポートするスクリプト

import std/[times, json, tables, os]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/adapters/finance/bank_statement
import ../src/adapters/e_commerce/amazon_monthly_report

# データベースパス
const DB_PATH = "data/integrated_data.db"

proc importBankStatements(storage: RawStorage) =
  ## 銀行明細データをインポート
  echo "\n========================================="
  echo "銀行明細データのインポート開始"
  echo "========================================="

  let adapter = newBankStatementAdapter()
  let basePath = "/Users/jasagiri/Downloads/202511入金消込"

  # ディレクトリ内の全CSVファイルを検索
  if dirExists(basePath):
    for file in walkFiles(basePath / "*.csv"):
      echo "\n処理中: ", file
      try:
        let records = adapter.importFromCsv(file, "transactions")
        var savedCount = 0
        var skippedCount = 0

        for record in records:
          # 重複チェック
          if not storage.exists(record.checksum):
            if storage.save(record):
              inc savedCount
            else:
              echo "  保存エラー: ", record.id
          else:
            inc skippedCount

        echo "  保存: ", savedCount, " 件"
        echo "  スキップ（重複）: ", skippedCount, " 件"
      except:
        echo "  エラー: ", getCurrentExceptionMsg()
  else:
    echo "ディレクトリが見つかりません: ", basePath

proc importAmazonReports(storage: RawStorage) =
  ## Amazonレポートデータをインポート
  echo "\n========================================="
  echo "Amazonレポートデータのインポート開始"
  echo "========================================="

  let adapter = newAmazonMonthlyReportAdapter()
  let basePath = "/Users/jasagiri/Downloads/アマゾンデータ/レポート"

  # ディレクトリ内の全CSVファイルを検索
  if dirExists(basePath):
    for file in walkFiles(basePath / "*.csv"):
      echo "\n処理中: ", file
      try:
        let records = adapter.importFromCsv(file, "transactions")
        var savedCount = 0
        var skippedCount = 0

        for record in records:
          # 重複チェック
          if not storage.exists(record.checksum):
            if storage.save(record):
              inc savedCount
            else:
              echo "  保存エラー: ", record.id
          else:
            inc skippedCount

        echo "  保存: ", savedCount, " 件"
        echo "  スキップ（重複）: ", skippedCount, " 件"
      except:
        echo "  エラー: ", getCurrentExceptionMsg()
  else:
    echo "ディレクトリが見つかりません: ", basePath

proc printStatistics(storage: RawStorage) =
  ## 統計情報を表示
  echo "\n========================================="
  echo "インポート統計"
  echo "========================================="

  let bankCount = storage.count("bank-statement", "")
  let amazonCount = storage.count("amazon-monthly-report", "")
  let totalCount = storage.count("", "")

  echo "銀行明細レコード: ", bankCount, " 件"
  echo "Amazonレポート: ", amazonCount, " 件"
  echo "合計: ", totalCount, " 件"

  echo "\n========================================="
  echo "インポート完了"
  echo "========================================="

proc main() =
  echo """
╔═══════════════════════════════════════════════╗
║  Data Integration Platform - Data Importer    ║
║  既存データインポートツール                     ║
╚═══════════════════════════════════════════════╝
"""

  # データディレクトリを作成
  if not dirExists("data"):
    createDir("data")

  # ストレージを初期化
  echo "データベースを初期化中: ", DB_PATH
  let storage = initRawStorage(DB_PATH)

  try:
    # 銀行明細データをインポート
    importBankStatements(storage)

    # Amazonデータをインポート
    importAmazonReports(storage)

    # 統計情報を表示
    printStatistics(storage)

  finally:
    # ストレージをクローズ
    storage.close()
    echo "\nデータベースをクローズしました"

# メイン実行
when isMainModule:
  main()
