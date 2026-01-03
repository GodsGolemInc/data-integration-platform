## Data Integration Platform - REST API Server
##
## データ統合プラットフォームのREST APIサーバー
## Jesterを使用してHTTP APIを提供

import std/[json, times, tables, options, strutils]
import jester
import ../core/[models, ports, registry]
import ../storage/raw_storage

type
  ApiServer* = ref object
    storage: RawStorage
    port: int

proc newApiServer*(storage: RawStorage, port: int = 8100): ApiServer =
  ## APIサーバーの初期化
  ##
  ## Args:
  ##   storage: ストレージインスタンス
  ##   port: サーバーポート
  ##
  ## Returns:
  ##   初期化されたApiServer
  result = ApiServer(
    storage: storage,
    port: port
  )

proc enableCors(req: Request) =
  ## CORS設定
  resp Http200, [
    ("Access-Control-Allow-Origin", "*"),
    ("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"),
    ("Access-Control-Allow-Headers", "Content-Type, Authorization")
  ], ""

proc start*(self: ApiServer) =
  ## APIサーバーを起動
  echo "✓ Starting Data Integration API Server on port ", self.port

  settings:
    port = Port(self.port)

  routes:
    # ===== ヘルスチェック =====
    get "/health":
      resp Http200, [("Content-Type", "application/json")], $ %* {
        "status": "healthy",
        "timestamp": $now(),
        "version": "1.0.0"
      }

    # ===== OPTIONS (CORS Preflight) =====
    options re".*":
      enableCors(request)

    # ===== データソース一覧 =====
    get "/api/sources":
      let sources = listAvailableAdapters()
      var sourcesJson = newJArray()

      for source in sources:
        sourcesJson.add(%* {
          "sourceId": source.sourceId,
          "name": source.name,
          "description": source.description,
          "availableStreams": source.availableStreams,
          "adapterVersion": source.adapterVersion
        })

      resp Http200, [
        ("Content-Type", "application/json"),
        ("Access-Control-Allow-Origin", "*")
      ], $ %* {
        "sources": sourcesJson,
        "count": sources.len
      }

    # ===== データインポート（CSVアップロード） =====
    post "/api/import":
      try:
        let body = parseJson(request.body)

        # 必須パラメータチェック
        if not body.hasKey("sourceId"):
          resp Http400, [("Content-Type", "application/json")], $ %* {
            "error": "Missing sourceId"
          }

        if not body.hasKey("stream"):
          resp Http400, [("Content-Type", "application/json")], $ %* {
            "error": "Missing stream"
          }

        if not body.hasKey("csvPath"):
          resp Http400, [("Content-Type", "application/json")], $ %* {
            "error": "Missing csvPath"
          }

        let sourceId = body["sourceId"].getStr()
        let stream = body["stream"].getStr()
        let csvPath = body["csvPath"].getStr()

        # アダプター取得
        let adapterOpt = getAdapter(sourceId)
        if adapterOpt.isNone:
          resp Http404, [("Content-Type", "application/json")], $ %* {
            "error": "Adapter not found: " & sourceId
          }

        let adapter = adapterOpt.get()

        # データ取込
        let options = QueryOptions(
          startDate: none(DateTime),
          endDate: none(DateTime),
          limit: 100000,
          offset: 0,
          filters: {"csv_path": csvPath}.toTable
        )

        let jsonData = adapter.fetchRawData(stream, options)
        var successCount = 0
        var failedCount = 0

        # ストレージに保存
        for item in jsonData:
          import std/[hashes, md5]
          let checksum = $toMD5($item)

          # 重複チェック
          if self.storage.exists(checksum):
            inc failedCount
            continue

          var metadata = initTable[string, string]()
          metadata["csv_path"] = csvPath
          metadata["stream"] = stream

          let record = RawDataRecord(
            id: $hash(checksum & $now()),
            sourceId: sourceId,
            stream: stream,
            data: item,
            metadata: metadata,
            importedAt: now(),
            checksum: checksum
          )

          if self.storage.save(record):
            inc successCount
          else:
            inc failedCount

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "jobId": $hash($now()),
          "status": "completed",
          "recordsImported": successCount,
          "recordsFailed": failedCount,
          "startedAt": $now(),
          "completedAt": $now()
        }

      except JsonParsingError:
        resp Http400, [("Content-Type", "application/json")], $ %* {
          "error": "Invalid JSON in request body"
        }
      except:
        resp Http500, [("Content-Type", "application/json")], $ %* {
          "error": getCurrentExceptionMsg()
        }

    # ===== データクエリ =====
    get "/api/data/@sourceId/@stream":
      try:
        let sourceId = @"sourceId"
        let stream = @"stream"

        # クエリパラメータ
        let limitStr = request.params.getOrDefault("limit", "100")
        let offsetStr = request.params.getOrDefault("offset", "0")

        let limit = parseInt(limitStr)
        let offset = parseInt(offsetStr)

        let options = newQueryOptions(limit, offset)

        # データ取得
        let records = self.storage.query(sourceId, stream, options)
        let total = self.storage.count(sourceId, stream)

        var recordsJson = newJArray()
        for record in records:
          recordsJson.add(%* {
            "id": record.id,
            "sourceId": record.sourceId,
            "stream": record.stream,
            "data": record.data,
            "metadata": record.metadata,
            "importedAt": record.importedAt.format("yyyy-MM-dd'T'HH:mm:ss"),
            "checksum": record.checksum
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "records": recordsJson,
          "count": records.len,
          "total": total,
          "limit": limit,
          "offset": offset
        }

      except ValueError:
        resp Http400, [("Content-Type", "application/json")], $ %* {
          "error": "Invalid query parameters"
        }
      except:
        resp Http500, [("Content-Type", "application/json")], $ %* {
          "error": getCurrentExceptionMsg()
        }

    # ===== データカウント =====
    get "/api/count/@sourceId/@stream":
      let sourceId = @"sourceId"
      let stream = @"stream"

      let count = self.storage.count(sourceId, stream)

      resp Http200, [
        ("Content-Type", "application/json"),
        ("Access-Control-Allow-Origin", "*")
      ], $ %* {
        "sourceId": sourceId,
        "stream": stream,
        "count": count
      }

    # ===== 全データソースのカウント =====
    get "/api/stats":
      var stats = newJArray()

      for adapter in listAvailableAdapters():
        for stream in adapter.availableStreams:
          let count = self.storage.count(adapter.sourceId, stream)
          stats.add(%* {
            "sourceId": adapter.sourceId,
            "sourceName": adapter.name,
            "stream": stream,
            "count": count
          })

      resp Http200, [
        ("Content-Type", "application/json"),
        ("Access-Control-Allow-Origin", "*")
      ], $ %* {
        "stats": stats,
        "timestamp": $now()
      }

    # ===== 古いデータの削除 =====
    delete "/api/cleanup":
      try:
        let body = parseJson(request.body)

        if not body.hasKey("daysOld"):
          resp Http400, [("Content-Type", "application/json")], $ %* {
            "error": "Missing daysOld parameter"
          }

        let daysOld = body["daysOld"].getInt()
        let cutoffDate = now() - initDuration(days = daysOld)

        let deletedCount = self.storage.deleteOlderThan(cutoffDate)

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "deleted": deletedCount,
          "cutoffDate": cutoffDate.format("yyyy-MM-dd'T'HH:mm:ss")
        }

      except JsonParsingError:
        resp Http400, [("Content-Type", "application/json")], $ %* {
          "error": "Invalid JSON in request body"
        }
      except:
        resp Http500, [("Content-Type", "application/json")], $ %* {
          "error": getCurrentExceptionMsg()
        }

  runForever()
