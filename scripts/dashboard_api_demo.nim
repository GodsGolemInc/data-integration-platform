## Data Integration Platform - Dashboard API Demo
##
## Dashboard API Server起動デモ

import std/[times, json, tables, os]
import ../src/core/[models, registry, ports]
import ../src/storage/raw_storage
import ../src/api/dashboard_api_server

# データベースパス
const RAW_DB_PATH = "data/integrated_data.db"

proc main() =
  echo """
╔═══════════════════════════════════════════════╗
║  Data Integration Platform                    ║
║  Dashboard API Server Demo                   ║
╚═══════════════════════════════════════════════╝
"""

  # データベース確認
  if not fileExists(RAW_DB_PATH):
    echo "エラー: データベースが見つかりません: ", RAW_DB_PATH
    echo "先に scripts/import_data.nim を実行してデータをインポートしてください。"
    quit(1)

  echo "\n[Step 1/2] データベース接続中..."
  let rawStorage = initRawStorage(RAW_DB_PATH)
  echo "  ✓ 生データストレージ接続完了"

  echo "\n[Step 2/2] Dashboard APIサーバー起動中..."
  let apiServer = newDashboardApiServer(rawStorage, 8080)
  echo "  ✓ Dashboard APIサーバー初期化完了"

  echo "\n========================================="
  echo "✅ Dashboard API Server 起動完了"
  echo "========================================="
  echo "Base URL: http://localhost:8080/api/v1"
  echo ""
  echo "利用可能なエンドポイント:"
  echo "  1. GET  /api/v1/sales/transactions      - 売上データ取得"
  echo "  2. GET  /api/v1/deposits/transactions   - 入金データ取得"
  echo "  3. GET  /api/v1/products/masters        - 商品マスタ取得"
  echo "  4. GET  /api/v1/sales/aggregates        - 売上集計データ取得"
  echo "  5. GET  /api/v1/sales/summary           - 期間別サマリー取得"
  echo "  6. GET  /api/v1/advertising/performance - 広告効果分析取得"
  echo "  7. POST /api/v1/reconciliation/execute  - 入金消込実行"
  echo "  8. GET  /api/v1/reconciliation/results  - 入金消込結果取得"
  echo "  9. GET  /api/v1/statistics/overview     - 統計情報取得"
  echo ""
  echo "サンプルリクエスト:"
  echo "  curl http://localhost:8080/api/v1/statistics/overview"
  echo "  curl \"http://localhost:8080/api/v1/sales/transactions?limit=10\""
  echo "  curl \"http://localhost:8080/api/v1/sales/aggregates?start_date=2023-01-01&end_date=2023-05-31\""
  echo ""
  echo "========================================="
  echo "サーバー起動中... (Ctrl+Cで停止)"
  echo "========================================="

  # サーバー起動
  apiServer.start()

# メイン実行
when isMainModule:
  main()
