## Data Integration Platform - Dashboard API Server
##
## Web Dashboard用のRESTful APIサーバー
## ビジネスデータモデルを提供

import std/[json, times, tables, options, strutils, sequtils, algorithm]
import jester
import ../core/[models, ports, registry]
import ../storage/raw_storage
import ../transform/[etl_processor, business_models]
import ../reconciliation/reconciliation_processor_standalone

type
  DashboardApiServer* = ref object
    rawStorage: RawStorage
    processor: ETLProcessor
    reconProcessor: ReconciliationProcessor
    port: int
    # キャッシュ
    salesTxCache: seq[SalesTransaction]
    depositTxCache: seq[DepositTransaction]
    productCache: seq[ProductMaster]
    lastCacheUpdate: DateTime

proc newDashboardApiServer*(rawStorage: RawStorage, port: int = 8080): DashboardApiServer =
  ## Dashboard APIサーバーの初期化
  result = DashboardApiServer(
    rawStorage: rawStorage,
    processor: newETLProcessor(rawStorage),
    reconProcessor: newReconciliationProcessor(
      dateToleranceDays = 14,
      amountTolerancePercent = 0.05,
      minMatchScore = 0.7
    ),
    port: port,
    salesTxCache: @[],
    depositTxCache: @[],
    productCache: @[],
    lastCacheUpdate: now() - initDuration(hours = 24) # 初回は必ずキャッシュ更新
  )

proc updateCache(self: DashboardApiServer) =
  ## キャッシュを更新（1時間に1回のみ）
  let timeSinceUpdate = now() - self.lastCacheUpdate
  if timeSinceUpdate.inHours < 1:
    return

  echo "Updating dashboard data cache..."
  let (salesTxs, depositTxs, products) = self.processor.processAllData()
  self.salesTxCache = salesTxs
  self.depositTxCache = depositTxs
  self.productCache = products
  self.lastCacheUpdate = now()
  echo "Cache updated: ", salesTxs.len, " sales, ", depositTxs.len, " deposits, ", products.len, " products"

proc errorResponse(code: HttpCode, errorCode: string, message: string, details = ""): string =
  ## エラーレスポンス生成
  var response = %* {
    "success": false,
    "error": {
      "code": errorCode,
      "message": message
    }
  }
  if details != "":
    response["error"]["details"] = %details
  return $response

proc start*(self: DashboardApiServer) =
  ## Dashboard APIサーバーを起動
  echo "✓ Starting Dashboard API Server on port ", self.port
  echo "  Base URL: http://localhost:", self.port, "/api/v1"

  # 初回キャッシュ更新
  self.updateCache()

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
    options "/?@path":
      resp Http200, [
        ("Access-Control-Allow-Origin", "*"),
        ("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"),
        ("Access-Control-Allow-Headers", "Content-Type, Authorization")
      ], ""

    # ===== 1. 売上データ取得 =====
    get "/api/v1/sales/transactions":
      try:
        self.updateCache()

        # クエリパラメータ
        let limitStr = request.params.getOrDefault("limit", "100")
        let offsetStr = request.params.getOrDefault("offset", "0")
        let startDateStr = request.params.getOrDefault("start_date", "")
        let endDateStr = request.params.getOrDefault("end_date", "")
        let sku = request.params.getOrDefault("sku", "")

        let limit = parseInt(limitStr)
        let offset = parseInt(offsetStr)

        var filtered = self.salesTxCache

        # フィルタ適用
        if startDateStr != "":
          let startDate = parse(startDateStr, "yyyy-MM-dd")
          filtered = filtered.filterIt(it.soldAt >= startDate)

        if endDateStr != "":
          let endDate = parse(endDateStr, "yyyy-MM-dd")
          filtered = filtered.filterIt(it.soldAt <= endDate)

        if sku != "":
          filtered = filtered.filterIt(it.sku == sku)

        # ページネーション
        let total = filtered.len
        let start = min(offset, total)
        let endIdx = min(offset + limit, total)
        let paginated = if start < total: filtered[start..<endIdx] else: @[]

        # JSON変換
        var dataJson = newJArray()
        for tx in paginated:
          dataJson.add(%* {
            "transactionId": tx.transactionId,
            "orderNumber": tx.orderNumber,
            "settlementId": tx.settlementId,
            "sku": tx.sku,
            "productName": tx.productName,
            "soldAt": tx.soldAt.format("yyyy-MM-dd'T'HH:mm:ss'Z'"),
            "quantity": tx.quantity,
            "unitPrice": tx.unitPrice,
            "grossSales": tx.grossSales,
            "commission": tx.commission,
            "fbaFee": tx.fbaFee,
            "otherFees": tx.otherFees,
            "netProfit": tx.netProfit,
            "shippingPrefecture": tx.shippingPrefecture,
            "marketplace": tx.marketplace
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": dataJson,
          "total": total,
          "limit": limit,
          "offset": offset
        }

      except ValueError as e:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid parameter value", e.msg)
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 2. 入金データ取得 =====
    get "/api/v1/deposits/transactions":
      try:
        self.updateCache()

        let limitStr = request.params.getOrDefault("limit", "100")
        let offsetStr = request.params.getOrDefault("offset", "0")
        let startDateStr = request.params.getOrDefault("start_date", "")
        let endDateStr = request.params.getOrDefault("end_date", "")
        let reconciledStr = request.params.getOrDefault("reconciled", "")

        let limit = parseInt(limitStr)
        let offset = parseInt(offsetStr)

        var filtered = self.depositTxCache

        # フィルタ適用
        if startDateStr != "":
          let startDate = parse(startDateStr, "yyyy-MM-dd")
          filtered = filtered.filterIt(it.depositDate >= startDate)

        if endDateStr != "":
          let endDate = parse(endDateStr, "yyyy-MM-dd")
          filtered = filtered.filterIt(it.depositDate <= endDate)

        if reconciledStr != "":
          let reconciledFlag = reconciledStr == "true"
          filtered = filtered.filterIt(it.reconciled == reconciledFlag)

        # ページネーション
        let total = filtered.len
        let start = min(offset, total)
        let endIdx = min(offset + limit, total)
        let paginated = if start < total: filtered[start..<endIdx] else: @[]

        # JSON変換
        var dataJson = newJArray()
        for tx in paginated:
          dataJson.add(%* {
            "depositId": tx.depositId,
            "depositDate": tx.depositDate.format("yyyy-MM-dd"),
            "amount": tx.amount,
            "source": tx.source,
            "bankName": tx.bankName,
            "branch": tx.branch,
            "accountNumber": tx.accountNumber,
            "reconciled": tx.reconciled,
            "reconciledSalesIds": tx.reconciledSalesIds
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": dataJson,
          "total": total,
          "limit": limit,
          "offset": offset
        }

      except ValueError as e:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid parameter value", e.msg)
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 3. 商品マスタ取得 =====
    get "/api/v1/products/masters":
      try:
        self.updateCache()

        let limitStr = request.params.getOrDefault("limit", "100")
        let offsetStr = request.params.getOrDefault("offset", "0")
        let sku = request.params.getOrDefault("sku", "")

        let limit = parseInt(limitStr)
        let offset = parseInt(offsetStr)

        var filtered = self.productCache

        # SKUフィルタ
        if sku != "":
          filtered = filtered.filterIt(it.sku == sku)

        # ページネーション
        let total = filtered.len
        let start = min(offset, total)
        let endIdx = min(offset + limit, total)
        let paginated = if start < total: filtered[start..<endIdx] else: @[]

        # JSON変換
        var dataJson = newJArray()
        for product in paginated:
          dataJson.add(%* {
            "sku": product.sku,
            "asin": product.asin,
            "productName": product.productName,
            "category": product.category,
            "price": product.price,
            "lastSoldDate": product.lastSoldDate.format("yyyy-MM-dd"),
            "totalSalesCount": product.totalSalesCount,
            "totalRevenue": product.totalRevenue
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": dataJson,
          "total": total,
          "limit": limit,
          "offset": offset
        }

      except ValueError as e:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid parameter value", e.msg)
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 4. 売上集計データ取得 =====
    get "/api/v1/sales/aggregates":
      try:
        self.updateCache()

        let startDateStr = request.params.getOrDefault("start_date", "")
        let endDateStr = request.params.getOrDefault("end_date", "")
        let sortBy = request.params.getOrDefault("sort_by", "revenue")
        let order = request.params.getOrDefault("order", "desc")
        let limitStr = request.params.getOrDefault("limit", "100")

        if startDateStr == "" or endDateStr == "":
          resp Http400, [("Content-Type", "application/json")],
            errorResponse(Http400, "MISSING_REQUIRED_PARAMETER", "start_date and end_date are required")
          return

        let startDate = parse(startDateStr, "yyyy-MM-dd")
        let endDate = parse(endDateStr, "yyyy-MM-dd")
        let limit = parseInt(limitStr)

        # 売上集計実行
        var aggregates = self.processor.aggregateSalesByProduct(self.salesTxCache, startDate, endDate)

        # ソート
        case sortBy:
        of "revenue":
          aggregates.sort(proc(a, b: ProductSalesAggregate): int =
            cmp(a.totalRevenue, b.totalRevenue)
          )
        of "profit":
          aggregates.sort(proc(a, b: ProductSalesAggregate): int =
            cmp(a.netProfit, b.netProfit)
          )
        of "salesCount":
          aggregates.sort(proc(a, b: ProductSalesAggregate): int =
            cmp(a.salesCount, b.salesCount)
          )
        else:
          discard

        # 降順/昇順
        if order == "desc":
          aggregates.reverse()

        # リミット適用
        let limited = if aggregates.len > limit: aggregates[0..<limit] else: aggregates

        # JSON変換
        var dataJson = newJArray()
        for agg in limited:
          dataJson.add(%* {
            "sku": agg.sku,
            "productName": agg.productName,
            "periodStart": agg.periodStart.format("yyyy-MM-dd"),
            "periodEnd": agg.periodEnd.format("yyyy-MM-dd"),
            "salesCount": agg.salesCount,
            "totalRevenue": agg.totalRevenue,
            "totalCost": agg.totalCost,
            "netProfit": agg.netProfit,
            "averageUnitPrice": agg.averageUnitPrice,
            "topPrefecture": agg.topPrefecture,
            "salesRank": agg.salesRank
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": dataJson,
          "total": aggregates.len,
          "limit": limit
        }

      except ValueError as e:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid parameter value", e.msg)
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 5. 期間別サマリー取得 =====
    get "/api/v1/sales/summary":
      try:
        self.updateCache()

        let startDateStr = request.params.getOrDefault("start_date", "")
        let endDateStr = request.params.getOrDefault("end_date", "")

        if startDateStr == "" or endDateStr == "":
          resp Http400, [("Content-Type", "application/json")],
            errorResponse(Http400, "MISSING_REQUIRED_PARAMETER", "start_date and end_date are required")
          return

        let startDate = parse(startDateStr, "yyyy-MM-dd")
        let endDate = parse(endDateStr, "yyyy-MM-dd")
        let period = startDateStr & " - " & endDateStr

        # サマリー作成
        let summary = self.processor.summarizeSalesByPeriod(self.salesTxCache, period, startDate, endDate)

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": {
            "period": summary.period,
            "periodStart": summary.periodStart.format("yyyy-MM-dd"),
            "periodEnd": summary.periodEnd.format("yyyy-MM-dd"),
            "totalOrders": summary.totalOrders,
            "totalRevenue": summary.totalRevenue,
            "totalCosts": summary.totalCosts,
            "netProfit": summary.netProfit,
            "topSellingProduct": summary.topSellingProduct,
            "averageOrderValue": summary.averageOrderValue
          }
        }

      except ValueError as e:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid parameter value", e.msg)
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 6. 広告効果分析取得 =====
    get "/api/v1/advertising/performance":
      try:
        self.updateCache()

        let startDateStr = request.params.getOrDefault("start_date", "")
        let endDateStr = request.params.getOrDefault("end_date", "")
        let adSpendRatioStr = request.params.getOrDefault("ad_spend_ratio", "0.15")

        if startDateStr == "" or endDateStr == "":
          resp Http400, [("Content-Type", "application/json")],
            errorResponse(Http400, "MISSING_REQUIRED_PARAMETER", "start_date and end_date are required")
          return

        let startDate = parse(startDateStr, "yyyy-MM-dd")
        let endDate = parse(endDateStr, "yyyy-MM-dd")
        let adSpendRatio = parseFloat(adSpendRatioStr)

        # 広告効果分析実行
        let adPerformance = self.processor.analyzeAdvertisingPerformance(
          self.salesTxCache, startDate, endDate, adSpendRatio
        )

        # JSON変換
        var dataJson = newJArray()
        for adPerf in adPerformance:
          dataJson.add(%* {
            "sku": adPerf.sku,
            "productName": adPerf.productName,
            "periodStart": adPerf.periodStart.format("yyyy-MM-dd"),
            "periodEnd": adPerf.periodEnd.format("yyyy-MM-dd"),
            "salesCount": adPerf.salesCount,
            "totalRevenue": adPerf.totalRevenue,
            "estimatedAdSpend": adPerf.estimatedAdSpend,
            "roi": adPerf.roi,
            "conversionRate": adPerf.conversionRate,
            "costPerAcquisition": adPerf.costPerAcquisition,
            "recommendAdBudget": adPerf.recommendAdBudget
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": dataJson,
          "total": adPerformance.len
        }

      except ValueError as e:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid parameter value", e.msg)
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 7. 入金消込実行 =====
    post "/api/v1/reconciliation/execute":
      try:
        self.updateCache()

        let body = parseJson(request.body)

        # パラメータ取得
        let dateToleranceDays = body.getOrDefault("dateToleranceDays").getInt(14)
        let amountTolerancePercent = body.getOrDefault("amountTolerancePercent").getFloat(0.05)
        let minMatchScore = body.getOrDefault("minMatchScore").getFloat(0.7)

        # 消込プロセッサー再初期化
        self.reconProcessor = newReconciliationProcessor(
          dateToleranceDays = dateToleranceDays,
          amountTolerancePercent = amountTolerancePercent,
          minMatchScore = minMatchScore
        )

        # 入金消込実行
        var depositTxsMut = self.depositTxCache
        let matches = self.reconProcessor.reconcileDeposits(depositTxsMut, self.salesTxCache)

        # 消込結果を適用
        self.reconProcessor.applyReconciliationResults(depositTxsMut, matches)

        # キャッシュ更新
        self.depositTxCache = depositTxsMut

        # 統計計算
        let successMatches = matches.filterIt(it.matchScore >= minMatchScore)
        let failedMatches = matches.filterIt(it.matchScore < minMatchScore)
        let totalDepositAmount = depositTxsMut.mapIt(it.amount).foldl(a + b, 0.0)
        let reconciledAmount = successMatches.mapIt(it.matchedSalesTotal).foldl(a + b, 0.0)
        let unreconciledAmount = totalDepositAmount - reconciledAmount
        let matchRate = if totalDepositAmount > 0.0: (reconciledAmount / totalDepositAmount * 100.0) else: 0.0

        # マッチ結果のJSON変換
        var matchesJson = newJArray()
        for match in successMatches:
          matchesJson.add(%* {
            "depositId": match.depositId,
            "depositAmount": match.depositAmount,
            "matchedSalesIds": match.matchedSalesIds,
            "matchedSalesTotal": match.matchedSalesTotal,
            "matchScore": match.matchScore,
            "matchMethod": match.matchMethod
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": {
            "totalDeposits": depositTxsMut.len,
            "successCount": successMatches.len,
            "failedCount": failedMatches.len,
            "reconciledAmount": reconciledAmount,
            "unreconciledAmount": unreconciledAmount,
            "matchRate": matchRate,
            "matches": matchesJson
          }
        }

      except JsonParsingError:
        resp Http400, [("Content-Type", "application/json")],
          errorResponse(Http400, "INVALID_PARAMETER", "Invalid JSON in request body")
      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 8. 入金消込結果取得 =====
    get "/api/v1/reconciliation/results":
      try:
        self.updateCache()

        let depositId = request.params.getOrDefault("deposit_id", "")
        let status = request.params.getOrDefault("status", "")

        # 消込済み入金を取得
        var filtered = self.depositTxCache.filterIt(it.reconciled)

        # depositIdフィルタ
        if depositId != "":
          filtered = filtered.filterIt(it.depositId == depositId)

        # 統計計算
        let totalDeposits = self.depositTxCache.len
        let successCount = self.depositTxCache.filterIt(it.reconciled).len
        let failedCount = totalDeposits - successCount
        let totalDepositAmount = self.depositTxCache.mapIt(it.amount).foldl(a + b, 0.0)
        let reconciledAmount = filtered.mapIt(it.amount).foldl(a + b, 0.0)
        let unreconciledAmount = totalDepositAmount - reconciledAmount
        let matchRate = if totalDepositAmount > 0.0: (reconciledAmount / totalDepositAmount * 100.0) else: 0.0

        # マッチ結果のJSON変換
        var matchesJson = newJArray()
        for deposit in filtered:
          matchesJson.add(%* {
            "depositId": deposit.depositId,
            "depositAmount": deposit.amount,
            "matchedSalesIds": deposit.reconciledSalesIds,
            "matchedSalesTotal": deposit.amount,  # 簡易版
            "matchScore": 1.0,  # 簡易版
            "matchMethod": "reconciled",
            "matchedAt": deposit.depositDate.format("yyyy-MM-dd'T'HH:mm:ss'Z'")
          })

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": {
            "summary": {
              "totalDeposits": totalDeposits,
              "successCount": successCount,
              "failedCount": failedCount,
              "reconciledAmount": reconciledAmount,
              "unreconciledAmount": unreconciledAmount,
              "matchRate": matchRate
            },
            "matches": matchesJson
          }
        }

      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

    # ===== 9. 統計情報取得 =====
    get "/api/v1/statistics/overview":
      try:
        self.updateCache()

        let salesTransactions = self.salesTxCache.len
        let depositTransactions = self.depositTxCache.len
        let productMasters = self.productCache.len
        let reconciledDeposits = self.depositTxCache.filterIt(it.reconciled).len
        let unreconciledDeposits = depositTransactions - reconciledDeposits

        let totalSalesAmount = self.salesTxCache.mapIt(it.netProfit).foldl(a + b, 0.0)
        let totalDepositAmount = self.depositTxCache.mapIt(it.amount).foldl(a + b, 0.0)
        let totalReconciledAmount = self.depositTxCache.filterIt(it.reconciled).mapIt(it.amount).foldl(a + b, 0.0)
        let reconciliationRate = if totalDepositAmount > 0.0: (totalReconciledAmount / totalDepositAmount * 100.0) else: 0.0

        resp Http200, [
          ("Content-Type", "application/json"),
          ("Access-Control-Allow-Origin", "*")
        ], $ %* {
          "success": true,
          "data": {
            "salesTransactions": salesTransactions,
            "depositTransactions": depositTransactions,
            "productMasters": productMasters,
            "reconciledDeposits": reconciledDeposits,
            "unreconciledDeposits": unreconciledDeposits,
            "totalSalesAmount": totalSalesAmount,
            "totalDepositAmount": totalDepositAmount,
            "totalReconciledAmount": totalReconciledAmount,
            "reconciliationRate": reconciliationRate,
            "lastUpdatedAt": self.lastCacheUpdate.format("yyyy-MM-dd'T'HH:mm:ss'Z'")
          }
        }

      except:
        resp Http500, [("Content-Type", "application/json")],
          errorResponse(Http500, "INTERNAL_SERVER_ERROR", getCurrentExceptionMsg())

  runForever()
