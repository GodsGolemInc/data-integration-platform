## Data Integration Platform - Amazon Seller Central Adapter
##
## Amazonセラーセントラルからのデータ取込アダプター
## 注文レポート、在庫レポート、手数料レポートなどをサポート

import std/[times, json, tables, strutils, sequtils, options, hashes, md5, streams]
import parsecsv
import ../../core/[ports, models]

type
  AmazonSellerCentralAdapter* = ref object of DataSourceAdapter
    apiKey: string
    sellerId: string

proc newAmazonSellerCentralAdapter*(apiKey: string = "", sellerId: string = ""): AmazonSellerCentralAdapter =
  ## アダプターの初期化
  ##
  ## Args:
  ##   apiKey: Amazon MWS/SP-API キー
  ##   sellerId: セラーID
  ##
  ## Returns:
  ##   初期化されたアダプター
  result = AmazonSellerCentralAdapter(
    apiKey: apiKey,
    sellerId: sellerId
  )

method sourceId*(self: AmazonSellerCentralAdapter): string =
  ## データソースID
  return "amazon-seller-central"

method sourceName*(self: AmazonSellerCentralAdapter): string =
  ## データソース名（表示用）
  return "Amazon Seller Central"

method availableStreams*(self: AmazonSellerCentralAdapter): seq[string] =
  ## 利用可能なデータストリーム
  return @[
    "orders",           # 注文データ
    "inventory",        # 在庫データ
    "fees",            # 手数料データ
    "returns",         # 返品データ
    "settlements"      # 決済データ
  ]

method validateConfig*(self: AmazonSellerCentralAdapter, config: JsonNode): bool =
  ## 設定の検証
  ##
  ## Args:
  ##   config: 検証する設定JSON
  ##
  ## Returns:
  ##   有効な設定ならtrue
  if not config.hasKey("apiKey"):
    echo "Error: Missing apiKey in config"
    return false

  if not config.hasKey("sellerId"):
    echo "Error: Missing sellerId in config"
    return false

  return true

proc parseCsvToJson*(csvContent: string, hasHeader: bool = true): seq[JsonNode] =
  ## CSVをJSON配列に変換
  ##
  ## Args:
  ##   csvContent: CSV文字列
  ##   hasHeader: ヘッダー行があるか
  ##
  ## Returns:
  ##   JSON配列
  result = @[]
  var parser: CsvParser
  parser.open(newStringStream(csvContent), "data.csv")

  var headers: seq[string] = @[]

  if hasHeader:
    if parser.readRow():
      headers = parser.row
  else:
    # ヘッダーがない場合は col0, col1, ... とする
    if parser.readRow():
      for i in 0 ..< parser.row.len:
        headers.add("col" & $i)
      # 最初の行もデータとして処理
      var obj = newJObject()
      for i in 0 ..< parser.row.len:
        obj[headers[i]] = newJString(parser.row[i])
      result.add(obj)

  # データ行を処理
  while parser.readRow():
    var obj = newJObject()
    for i in 0 ..< min(parser.row.len, headers.len):
      obj[headers[i]] = newJString(parser.row[i])
    result.add(obj)

  parser.close()

method fetchRawData*(
  self: AmazonSellerCentralAdapter,
  stream: string,
  options: QueryOptions
): seq[JsonNode] =
  ## 生データを取得
  ##
  ## Args:
  ##   stream: ストリーム名 (例: "orders")
  ##   options: クエリオプション
  ##
  ## Returns:
  ##   生データのJSON配列
  ##
  ## Note:
  ##   実際のプロダクション環境ではAmazon SP-APIを使用しますが、
  ##   このデモ実装ではローカルCSVファイルからの読み込みをサポートします。
  result = @[]

  # ファイルパスの構築（デモ用）
  # 実運用では options.filters["csv_path"] でパスを渡すか、
  # Amazon SP-APIを直接呼び出します
  if "csv_path" in options.filters:
    let csvPath = options.filters["csv_path"]
    try:
      let csvContent = readFile(csvPath)
      result = parseCsvToJson(csvContent, hasHeader = true)
      echo "✓ Loaded ", result.len, " records from ", csvPath
    except IOError:
      echo "Error: Could not read file: ", csvPath
  else:
    echo "Warning: No csv_path provided in options.filters"
    echo "For demo purposes, please provide CSV file path via options.filters[\"csv_path\"]"

  # 日付フィルタリング（オプション）
  if options.startDate.isSome or options.endDate.isSome:
    result = result.filterIt(
      # 注文日付フィールドを探す
      if it.hasKey("purchase-date"):
        try:
          let orderDate = parse(it["purchase-date"].getStr(), "yyyy-MM-dd'T'HH:mm:ss")
          (not options.startDate.isSome or orderDate >= options.startDate.get()) and
          (not options.endDate.isSome or orderDate <= options.endDate.get())
        except:
          true
      else:
        true
    )

  # リミット・オフセット適用
  let startIdx = options.offset
  let endIdx = min(startIdx + options.limit, result.len)
  if startIdx < result.len:
    result = result[startIdx ..< endIdx]
  else:
    result = @[]

method getRawSchema*(self: AmazonSellerCentralAdapter, stream: string): JsonNode =
  ## 生データのスキーマ（JSON Schema形式）
  ##
  ## Args:
  ##   stream: ストリーム名
  ##
  ## Returns:
  ##   JSON Schema
  case stream
  of "orders":
    return %* {
      "type": "object",
      "properties": {
        "amazon-order-id": {"type": "string", "description": "注文ID"},
        "purchase-date": {"type": "string", "format": "date-time", "description": "注文日時"},
        "buyer-email": {"type": "string", "format": "email", "description": "購入者メール"},
        "buyer-name": {"type": "string", "description": "購入者名"},
        "sku": {"type": "string", "description": "商品SKU"},
        "product-name": {"type": "string", "description": "商品名"},
        "quantity-purchased": {"type": "integer", "description": "購入数量"},
        "currency": {"type": "string", "description": "通貨"},
        "item-price": {"type": "number", "description": "商品価格"},
        "item-tax": {"type": "number", "description": "税金"},
        "shipping-price": {"type": "number", "description": "送料"},
        "shipping-tax": {"type": "number", "description": "送料税金"},
        "ship-service-level": {"type": "string", "description": "配送サービスレベル"},
        "recipient-name": {"type": "string", "description": "受取人名"},
        "ship-address-1": {"type": "string", "description": "配送先住所1"},
        "ship-city": {"type": "string", "description": "配送先市区町村"},
        "ship-state": {"type": "string", "description": "配送先都道府県"},
        "ship-postal-code": {"type": "string", "description": "配送先郵便番号"},
        "ship-country": {"type": "string", "description": "配送先国"}
      },
      "required": ["amazon-order-id", "purchase-date", "sku"]
    }

  of "inventory":
    return %* {
      "type": "object",
      "properties": {
        "sku": {"type": "string", "description": "商品SKU"},
        "asin": {"type": "string", "description": "ASIN"},
        "product-name": {"type": "string", "description": "商品名"},
        "quantity": {"type": "integer", "description": "在庫数量"},
        "condition": {"type": "string", "description": "商品状態"},
        "fulfillment-channel": {"type": "string", "description": "フルフィルメントチャネル"}
      },
      "required": ["sku", "quantity"]
    }

  of "fees":
    return %* {
      "type": "object",
      "properties": {
        "date": {"type": "string", "format": "date", "description": "日付"},
        "settlement-id": {"type": "string", "description": "決済ID"},
        "type": {"type": "string", "description": "手数料タイプ"},
        "order-id": {"type": "string", "description": "注文ID"},
        "sku": {"type": "string", "description": "商品SKU"},
        "description": {"type": "string", "description": "説明"},
        "quantity": {"type": "integer", "description": "数量"},
        "marketplace": {"type": "string", "description": "マーケットプレイス"},
        "fulfillment": {"type": "string", "description": "フルフィルメント"},
        "order-city": {"type": "string", "description": "注文都市"},
        "order-state": {"type": "string", "description": "注文都道府県"},
        "order-postal": {"type": "string", "description": "注文郵便番号"},
        "product-sales": {"type": "number", "description": "商品売上"},
        "shipping-credits": {"type": "number", "description": "配送料収入"},
        "gift-wrap-credits": {"type": "number", "description": "ギフト包装収入"},
        "promotional-rebates": {"type": "number", "description": "プロモーション割引"},
        "marketplace-withheld-tax": {"type": "number", "description": "源泉徴収税"},
        "selling-fees": {"type": "number", "description": "販売手数料"},
        "fba-fees": {"type": "number", "description": "FBA手数料"},
        "other-transaction-fees": {"type": "number", "description": "その他手数料"},
        "other": {"type": "number", "description": "その他"},
        "total": {"type": "number", "description": "合計"}
      },
      "required": ["date", "type"]
    }

  else:
    return %* {
      "type": "object",
      "additionalProperties": true
    }

proc importFromCsv*(
  self: AmazonSellerCentralAdapter,
  csvPath: string,
  stream: string
): seq[RawDataRecord] =
  ## CSVファイルからRawDataRecordを生成
  ##
  ## Args:
  ##   csvPath: CSVファイルパス
  ##   stream: ストリーム名
  ##
  ## Returns:
  ##   RawDataRecordのシーケンス
  result = @[]

  let options = QueryOptions(
    startDate: none(DateTime),
    endDate: none(DateTime),
    limit: 100000,
    offset: 0,
    filters: {"csv_path": csvPath}.toTable
  )

  let jsonData = self.fetchRawData(stream, options)

  for item in jsonData:
    # チェックサム生成
    let checksum = $toMD5($item)

    # メタデータ
    var metadata = initTable[string, string]()
    metadata["csv_path"] = csvPath
    metadata["stream"] = stream

    # RawDataRecord生成
    result.add(RawDataRecord(
      id: $hash(checksum & $now()),
      sourceId: self.sourceId(),
      stream: stream,
      data: item,
      metadata: metadata,
      importedAt: now(),
      checksum: checksum
    ))

  echo "✓ Generated ", result.len, " RawDataRecords from ", csvPath
