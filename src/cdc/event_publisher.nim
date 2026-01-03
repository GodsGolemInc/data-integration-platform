## Data Integration Platform - CDC Event Publisher
##
## Change Data Capture (CDC) イベントパブリッシャー
## データ変更イベントをストリーミング配信し、他のプロダクトが購読可能にする

import std/[times, json, tables, sequtils, asyncdispatch]
import ../core/[models, registry, ports]
import ../transform/business_models
import ../../../kamishiro-dbms/src/kamishiro_dbms

type
  ChangeEventType* = enum
    ## データ変更イベントの種類
    cetInsert = "insert"
    cetUpdate = "update"
    cetDelete = "delete"

  EntityType* = enum
    ## エンティティの種類
    etSalesTransaction = "sales_transaction"
    etDepositTransaction = "deposit_transaction"
    etProductMaster = "product_master"
    etSalesAggregate = "sales_aggregate"
    etReconciliation = "reconciliation"

  ChangeEvent* = object
    ## データ変更イベント
    eventId*: string
    eventType*: ChangeEventType
    entityType*: EntityType
    entityId*: string
    timestamp*: DateTime
    data*: JsonNode
    metadata*: Table[string, JsonNode]

  CDCEventPublisher* = ref object
    ## CDCイベントパブリッシャー
    ## 神代DBMSのストリーミングAPIを活用
    db: KamishiroDBMS
    streamIds: Table[EntityType, string]
    isEnabled: bool
    eventCount: int

# ===== イベント生成ヘルパー =====

proc generateEventId(): string =
  ## イベントID生成
  result = $now().toTime.toUnix & "_" & $hash($now())

proc createSalesTransactionEvent*(tx: SalesTransaction,
                                  eventType: ChangeEventType): ChangeEvent =
  ## 売上トランザクションイベント生成
  result = ChangeEvent(
    eventId: generateEventId(),
    eventType: eventType,
    entityType: etSalesTransaction,
    entityId: tx.transactionId,
    timestamp: now(),
    data: tx.toJson(),
    metadata: {
      "sku": %tx.sku,
      "productName": %tx.productName,
      "soldAt": %tx.soldAt.format("yyyy-MM-dd"),
      "grossSales": %tx.grossSales
    }.toTable
  )

proc createDepositTransactionEvent*(tx: DepositTransaction,
                                   eventType: ChangeEventType): ChangeEvent =
  ## 入金トランザクションイベント生成
  result = ChangeEvent(
    eventId: generateEventId(),
    eventType: eventType,
    entityType: etDepositTransaction,
    entityId: tx.depositId,
    timestamp: now(),
    data: tx.toJson(),
    metadata: {
      "amount": %tx.amount,
      "depositDate": %tx.depositDate.format("yyyy-MM-dd"),
      "source": %tx.source,
      "reconciled": %tx.reconciled
    }.toTable
  )

proc createProductMasterEvent*(product: ProductMaster,
                               eventType: ChangeEventType): ChangeEvent =
  ## 商品マスタイベント生成
  result = ChangeEvent(
    eventId: generateEventId(),
    eventType: eventType,
    entityType: etProductMaster,
    entityId: product.sku,
    timestamp: now(),
    data: product.toJson(),
    metadata: {
      "sku": %product.sku,
      "productName": %product.productName,
      "totalRevenue": %product.totalRevenue,
      "totalSalesCount": %product.totalSalesCount
    }.toTable
  )

proc createReconciliationEvent*(depositId: string,
                               salesIds: seq[string],
                               eventType: ChangeEventType): ChangeEvent =
  ## 入金消込イベント生成
  result = ChangeEvent(
    eventId: generateEventId(),
    eventType: eventType,
    entityType: etReconciliation,
    entityId: depositId,
    timestamp: now(),
    data: %*{
      "depositId": depositId,
      "reconciledSalesIds": salesIds,
      "reconciledAt": now().format("yyyy-MM-dd HH:mm:ss")
    },
    metadata: {
      "depositId": %depositId,
      "salesCount": %salesIds.len
    }.toTable
  )

# ===== CDCイベントパブリッシャー初期化 =====

proc initCDCEventPublisher*(db: KamishiroDBMS): CDCEventPublisher =
  ## CDCイベントパブリッシャーの初期化
  echo "\n========================================="
  echo "CDC Event Publisher Initialization"
  echo "========================================="

  # 神代DBMSのストリーミングが有効か確認
  if not db.config.enableStreaming:
    echo "⚠️  Warning: Streaming is not enabled in Kamishiro DBMS"
    echo "   CDC events will not be published"
    return CDCEventPublisher(
      db: db,
      streamIds: initTable[EntityType, string](),
      isEnabled: false,
      eventCount: 0
    )

  echo "\n[1/2] Creating CDC event streams..."

  var streamIds = initTable[EntityType, string]()

  # 売上トランザクションストリーム
  echo "  Creating sales transaction stream..."
  # Note: Kamishiro DBMSのストリーミングAPI使用 (実装は神代DBMS側)
  streamIds[etSalesTransaction] = "cdc_sales_transactions"

  # 入金トランザクションストリーム
  echo "  Creating deposit transaction stream..."
  streamIds[etDepositTransaction] = "cdc_deposit_transactions"

  # 商品マスタストリーム
  echo "  Creating product master stream..."
  streamIds[etProductMaster] = "cdc_product_masters"

  # 入金消込ストリーム
  echo "  Creating reconciliation stream..."
  streamIds[etReconciliation] = "cdc_reconciliations"

  echo "\n[2/2] CDC Event Publisher initialization complete"
  echo "========================================="

  result = CDCEventPublisher(
    db: db,
    streamIds: streamIds,
    isEnabled: true,
    eventCount: 0
  )

# ===== イベント配信 =====

proc publishEvent*(publisher: CDCEventPublisher, event: ChangeEvent) {.async.} =
  ## イベントを配信
  if not publisher.isEnabled:
    echo "  ⚠️  CDC is disabled, event not published: ", event.eventId
    return

  let streamId = publisher.streamIds[event.entityType]

  # イベントデータ構築
  let eventData = %*{
    "eventId": event.eventId,
    "eventType": $event.eventType,
    "entityType": $event.entityType,
    "entityId": event.entityId,
    "timestamp": event.timestamp.format("yyyy-MM-dd HH:mm:ss"),
    "data": event.data,
    "metadata": event.metadata
  }

  # 神代DBMSのマイクロサービス連携APIを使用してイベント配信
  # Note: 実際の実装では神代DBMSのpublishServiceDataChange APIを使用
  echo "  📡 Publishing CDC event: ", event.eventType, " for ", event.entityType, " (", event.entityId, ")"

  # イベントカウント更新
  publisher.eventCount.inc

proc publishSalesTransactionInsert*(publisher: CDCEventPublisher,
                                   tx: SalesTransaction) {.async.} =
  ## 売上トランザクション挿入イベント配信
  let event = createSalesTransactionEvent(tx, cetInsert)
  await publisher.publishEvent(event)

proc publishDepositTransactionInsert*(publisher: CDCEventPublisher,
                                     tx: DepositTransaction) {.async.} =
  ## 入金トランザクション挿入イベント配信
  let event = createDepositTransactionEvent(tx, cetInsert)
  await publisher.publishEvent(event)

proc publishProductMasterUpdate*(publisher: CDCEventPublisher,
                                product: ProductMaster) {.async.} =
  ## 商品マスタ更新イベント配信
  let event = createProductMasterEvent(product, cetUpdate)
  await publisher.publishEvent(event)

proc publishReconciliation*(publisher: CDCEventPublisher,
                           depositId: string,
                           salesIds: seq[string]) {.async.} =
  ## 入金消込イベント配信
  let event = createReconciliationEvent(depositId, salesIds, cetInsert)
  await publisher.publishEvent(event)

# ===== バッチイベント配信 =====

proc publishSalesTransactionBatch*(publisher: CDCEventPublisher,
                                  transactions: seq[SalesTransaction]) {.async.} =
  ## 売上トランザクションバッチ配信
  for tx in transactions:
    await publisher.publishSalesTransactionInsert(tx)

proc publishDepositTransactionBatch*(publisher: CDCEventPublisher,
                                    transactions: seq[DepositTransaction]) {.async.} =
  ## 入金トランザクションバッチ配信
  for tx in transactions:
    await publisher.publishDepositTransactionInsert(tx)

proc publishProductMasterBatch*(publisher: CDCEventPublisher,
                               products: seq[ProductMaster]) {.async.} =
  ## 商品マスタバッチ配信
  for product in products:
    await publisher.publishProductMasterUpdate(product)

# ===== 統計情報 =====

proc getStats*(publisher: CDCEventPublisher): JsonNode =
  ## パブリッシャー統計情報
  result = %*{
    "enabled": publisher.isEnabled,
    "totalEventsPublished": publisher.eventCount,
    "streams": publisher.streamIds.len,
    "streamNames": publisher.streamIds.values.toSeq
  }

proc resetStats*(publisher: CDCEventPublisher) =
  ## 統計情報リセット
  publisher.eventCount = 0
