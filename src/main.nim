## Data Integration Platform - Main Entry Point
##
## データ統合プラットフォームのメインエントリーポイント
## ストレージ初期化、アダプター登録、APIサーバー起動

import std/[os, strutils]
import core/registry
import storage/raw_storage
import adapters/e_commerce/amazon_seller_central
import api/server

proc printBanner() =
  echo """
╔═══════════════════════════════════════════════════════════╗
║                                                           ║
║   Data Integration Platform                               ║
║   データ統合プラットフォーム                                   ║
║                                                           ║
║   Version: 1.0.0                                          ║
║   GodsGolemInc Enterprise Tools                           ║
║                                                           ║
╚═══════════════════════════════════════════════════════════╝
"""

proc main() =
  printBanner()

  # 環境変数から設定取得
  let dbPath = getEnv("DIP_DB_PATH", "./data/raw_data.db")
  let apiPort = parseInt(getEnv("DIP_API_PORT", "8100"))

  echo "Configuration:"
  echo "  Database Path: ", dbPath
  echo "  API Port: ", apiPort
  echo ""

  # データディレクトリの作成
  let dbDir = parentDir(dbPath)
  if not dirExists(dbDir):
    echo "Creating database directory: ", dbDir
    createDir(dbDir)

  # ストレージ初期化
  echo "Step 1: Initializing storage..."
  let storage = initRawStorage(dbPath)
  echo ""

  # アダプター登録
  echo "Step 2: Registering adapters..."

  # Amazon Seller Central アダプター
  let amazonAdapter = newAmazonSellerCentralAdapter(
    apiKey = getEnv("AMAZON_API_KEY", ""),
    sellerId = getEnv("AMAZON_SELLER_ID", "")
  )
  registerAdapter(amazonAdapter)

  # 将来的に他のアダプターを追加可能
  # let bankAdapter = newBankStatementAdapter(...)
  # registerAdapter(bankAdapter)

  echo ""
  echo "Total adapters registered: ", adapterCount()
  echo ""

  # APIサーバー起動
  echo "Step 3: Starting API server..."
  let apiServer = newApiServer(storage, apiPort)

  echo ""
  echo "✓ Data Integration Platform is ready!"
  echo ""
  echo "API Endpoints:"
  echo "  - Health Check: http://localhost:", apiPort, "/health"
  echo "  - List Sources: http://localhost:", apiPort, "/api/sources"
  echo "  - Import Data:  http://localhost:", apiPort, "/api/import (POST)"
  echo "  - Query Data:   http://localhost:", apiPort, "/api/data/{sourceId}/{stream}"
  echo "  - Statistics:   http://localhost:", apiPort, "/api/stats"
  echo ""
  echo "Press Ctrl+C to stop the server"
  echo ""

  # サーバー起動（ブロッキング）
  apiServer.start()

when isMainModule:
  try:
    main()
  except:
    echo "Fatal error: ", getCurrentExceptionMsg()
    quit(1)
