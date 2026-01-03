## Data Integration Platform - Business Data Models
##
## ダッシュボード用のビジネスデータモデル
## 生データから変換されたビジネスエンティティ

import std/[times, json]

type
  # ===== 商品マスタ =====
  ProductMaster* = object
    sku*: string                    # 商品SKU
    asin*: string                   # Amazon ASIN
    productName*: string            # 商品名
    category*: string               # カテゴリー
    price*: float                   # 標準価格
    lastSoldDate*: DateTime         # 最終販売日
    totalSalesCount*: int           # 累計販売数
    totalRevenue*: float            # 累計売上額
    createdAt*: DateTime            # マスタ登録日
    updatedAt*: DateTime            # 更新日

  # ===== 売上トランザクション =====
  SalesTransaction* = object
    transactionId*: string          # トランザクションID
    orderNumber*: string            # 注文番号
    settlementId*: string           # 決済番号
    sku*: string                    # 商品SKU
    productName*: string            # 商品名
    soldAt*: DateTime               # 販売日時
    quantity*: int                  # 数量
    unitPrice*: float               # 単価
    grossSales*: float              # 売上総額
    commission*: float              # 販売手数料
    fbaFee*: float                  # FBA手数料
    otherFees*: float               # その他手数料
    netProfit*: float               # 純利益
    shippingPrefecture*: string     # 配送先都道府県
    marketplace*: string            # マーケットプレイス
    createdAt*: DateTime            # レコード作成日

  # ===== 入金データ =====
  DepositTransaction* = object
    depositId*: string              # 入金ID
    depositDate*: DateTime          # 入金日
    amount*: float                  # 入金額
    source*: string                 # 入金元（摘要）
    bankName*: string               # 銀行名
    branch*: string                 # 支店名
    accountNumber*: string          # 口座番号
    reconciled*: bool               # 消込済みフラグ
    reconciledSalesIds*: seq[string] # 紐付けられた売上ID
    createdAt*: DateTime            # レコード作成日

  # ===== 商品別売上集計 =====
  ProductSalesAggregate* = object
    sku*: string                    # 商品SKU
    productName*: string            # 商品名
    periodStart*: DateTime          # 集計期間開始
    periodEnd*: DateTime            # 集計期間終了
    salesCount*: int                # 販売数量
    totalRevenue*: float            # 売上金額
    totalCost*: float               # 総コスト（手数料等）
    netProfit*: float               # 純利益
    averageUnitPrice*: float        # 平均単価
    topPrefecture*: string          # 最多販売都道府県
    salesRank*: int                 # 売上ランキング

  # ===== 期間別売上サマリー =====
  PeriodSalesSummary* = object
    period*: string                 # 期間（YYYY-MM）
    periodStart*: DateTime          # 期間開始
    periodEnd*: DateTime            # 期間終了
    totalOrders*: int               # 注文数
    totalRevenue*: float            # 総売上
    totalCosts*: float              # 総コスト
    netProfit*: float               # 純利益
    topSellingProduct*: string      # 最売れ筋商品SKU
    averageOrderValue*: float       # 平均注文額

  # ===== 入金消込サマリー =====
  ReconciliationSummary* = object
    period*: string                 # 期間（YYYY-MM）
    totalSales*: float              # 売上合計
    totalDeposits*: float           # 入金合計
    reconciledAmount*: float        # 消込済み金額
    unreconciledSales*: float       # 未消込売上
    unreconciledDeposits*: float    # 未消込入金
    matchRate*: float               # 消込率（%）

  # ===== 広告効果分析データ =====
  AdvertisingPerformance* = object
    sku*: string                    # 商品SKU
    productName*: string            # 商品名
    periodStart*: DateTime          # 分析期間開始
    periodEnd*: DateTime            # 分析期間終了
    salesCount*: int                # 販売数量
    totalRevenue*: float            # 売上金額
    estimatedAdSpend*: float        # 推定広告費
    roi*: float                     # ROI（投資収益率）
    conversionRate*: float          # コンバージョン率
    costPerAcquisition*: float      # 獲得単価
    recommendAdBudget*: float       # 推奨広告予算

# JSON変換ヘルパー
proc toJson*(product: ProductMaster): JsonNode =
  result = %* {
    "sku": product.sku,
    "asin": product.asin,
    "productName": product.productName,
    "category": product.category,
    "price": product.price,
    "lastSoldDate": product.lastSoldDate.format("yyyy-MM-dd"),
    "totalSalesCount": product.totalSalesCount,
    "totalRevenue": product.totalRevenue,
    "createdAt": product.createdAt.format("yyyy-MM-dd HH:mm:ss"),
    "updatedAt": product.updatedAt.format("yyyy-MM-dd HH:mm:ss")
  }

proc toJson*(sales: SalesTransaction): JsonNode =
  result = %* {
    "transactionId": sales.transactionId,
    "orderNumber": sales.orderNumber,
    "settlementId": sales.settlementId,
    "sku": sales.sku,
    "productName": sales.productName,
    "soldAt": sales.soldAt.format("yyyy-MM-dd HH:mm:ss"),
    "quantity": sales.quantity,
    "unitPrice": sales.unitPrice,
    "grossSales": sales.grossSales,
    "commission": sales.commission,
    "fbaFee": sales.fbaFee,
    "otherFees": sales.otherFees,
    "netProfit": sales.netProfit,
    "shippingPrefecture": sales.shippingPrefecture,
    "marketplace": sales.marketplace
  }

proc toJson*(deposit: DepositTransaction): JsonNode =
  result = %* {
    "depositId": deposit.depositId,
    "depositDate": deposit.depositDate.format("yyyy-MM-dd"),
    "amount": deposit.amount,
    "source": deposit.source,
    "bankName": deposit.bankName,
    "branch": deposit.branch,
    "accountNumber": deposit.accountNumber,
    "reconciled": deposit.reconciled,
    "reconciledSalesIds": deposit.reconciledSalesIds
  }

proc toJson*(agg: ProductSalesAggregate): JsonNode =
  result = %* {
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
  }

proc toJson*(summary: PeriodSalesSummary): JsonNode =
  result = %* {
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

proc toJson*(reconciliation: ReconciliationSummary): JsonNode =
  result = %* {
    "period": reconciliation.period,
    "totalSales": reconciliation.totalSales,
    "totalDeposits": reconciliation.totalDeposits,
    "reconciledAmount": reconciliation.reconciledAmount,
    "unreconciledSales": reconciliation.unreconciledSales,
    "unreconciledDeposits": reconciliation.unreconciledDeposits,
    "matchRate": reconciliation.matchRate
  }

proc toJson*(adPerf: AdvertisingPerformance): JsonNode =
  result = %* {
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
  }
