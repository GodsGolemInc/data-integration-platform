## Data Integration Platform - Amazon Monthly Report Adapter
##
## Amazonセラーセントラル月次レポートの取込アダプター
## MonthlyTransaction.csv フォーマットをサポート

import std/[times, json, tables, strutils, sequtils, options, hashes, md5, streams, osproc, os]
import parsecsv
import ../../core/[ports, models]

type
  AmazonMonthlyReportAdapter* = ref object of DataSourceAdapter
    sellerId: string

proc newAmazonMonthlyReportAdapter*(sellerId: string = ""): AmazonMonthlyReportAdapter =
  ## アダプターの初期化
  ##
  ## Args:
  ##   sellerId: セラーID
  ##
  ## Returns:
  ##   初期化されたアダプター
  result = AmazonMonthlyReportAdapter(
    sellerId: sellerId
  )

method sourceId*(self: AmazonMonthlyReportAdapter): string =
  ## データソースID
  return "amazon-monthly-report"

method sourceName*(self: AmazonMonthlyReportAdapter): string =
  ## データソース名（表示用）
  return "Amazon月次レポート"

method availableStreams*(self: AmazonMonthlyReportAdapter): seq[string] =
  ## 利用可能なデータストリーム
  return @[
    "transactions",      # 全トランザクション
    "orders",           # 注文データ
    "sales",            # 売上データ
    "fees",             # 手数料データ
    "refunds"           # 返金データ
  ]

method validateConfig*(self: AmazonMonthlyReportAdapter, config: JsonNode): bool =
  ## 設定の検証
  ##
  ## Args:
  ##   config: 検証する設定JSON
  ##
  ## Returns:
  ##   有効な設定ならtrue
  return true

proc convertShiftJIStoUTF8*(csvPath: string): string =
  ## Shift_JISのCSVファイルをUTF-8に変換
  ##
  ## Args:
  ##   csvPath: Shift_JISエンコードのCSVファイルパス
  ##
  ## Returns:
  ##   UTF-8変換後の文字列
  try:
    let cmd = "iconv -f SHIFT_JIS -t UTF-8 " & quoteShell(csvPath)
    result = execProcess(cmd)
  except:
    echo "Error converting file encoding: ", getCurrentExceptionMsg()
    result = ""

proc parseAmazonMonthlyReportCsv*(csvContent: string): seq[JsonNode] =
  ## Amazon月次レポートCSVをJSON配列に変換
  ##
  ## Args:
  ##   csvContent: CSV文字列（UTF-8）
  ##
  ## Returns:
  ##   JSON配列
  ##
  ## Note:
  ##   最初の7行はメタデータなのでスキップ
  result = @[]
  var parser: CsvParser
  parser.open(newStringStream(csvContent), "data.csv")

  # 最初の7行（メタデータ）をスキップ
  for i in 0..6:
    if not parser.readRow():
      break

  var headers: seq[string] = @[]

  # 8行目: ヘッダー行を読む
  if parser.readRow():
    headers = parser.row

  # データ行を処理
  while parser.readRow():
    var obj = newJObject()
    for i in 0 ..< min(parser.row.len, headers.len):
      let value = parser.row[i]
      let header = headers[i]

      # 数値フィールドは数値に変換
      if header in ["数量", "商品売上", "商品の売上税", "配送料", "配送料の税金",
                     "ギフト包装手数料", "ギフト包装クレジットの税金", "Amazonポイントの費用",
                     "プロモーション割引額", "プロモーション割引の税金", "源泉徴収税を伴うマーケットプレイス",
                     "手数料", "FBA 手数料", "トランザクションに関するその他の手数料", "その他", "合計"]:
        try:
          obj[header] = newJFloat(parseFloat(value))
        except:
          obj[header] = newJFloat(0.0)
      else:
        obj[header] = newJString(value)

    result.add(obj)

  parser.close()

method fetchRawData*(
  self: AmazonMonthlyReportAdapter,
  stream: string,
  options: QueryOptions
): seq[JsonNode] =
  ## 生データを取得
  ##
  ## Args:
  ##   stream: ストリーム名 (例: "transactions")
  ##   options: クエリオプション
  ##
  ## Returns:
  ##   生データのJSON配列
  ##
  ## Note:
  ##   options.filters["csv_path"] でパスを渡す
  result = @[]

  if "csv_path" in options.filters:
    let csvPath = options.filters["csv_path"]
    try:
      # Shift_JISからUTF-8に変換
      let utf8Content = convertShiftJIStoUTF8(csvPath)
      if utf8Content == "":
        echo "Error: Empty content after encoding conversion"
        return

      # CSVをパース
      var allData = parseAmazonMonthlyReportCsv(utf8Content)

      # ストリーム別フィルタリング
      case stream
      of "orders":
        # トランザクションの種類が「注文」のもの
        allData = allData.filterIt(
          it.hasKey("トランザクションの種類") and
          it["トランザクションの種類"].getStr() == "注文"
        )
      of "sales":
        # 合計が正の値（売上）
        allData = allData.filterIt(
          it.hasKey("合計") and it["合計"].getFloat(0.0) > 0.0
        )
      of "fees":
        # 手数料データがあるもの
        allData = allData.filterIt(
          it.hasKey("手数料") and it["手数料"].getFloat(0.0) != 0.0
        )
      of "refunds":
        # トランザクションの種類が「返金」のもの
        allData = allData.filterIt(
          it.hasKey("トランザクションの種類") and
          it["トランザクションの種類"].getStr().contains("返金")
        )
      else:
        # transactions: 全データ
        discard

      # 日付フィルタリング（オプション）
      if options.startDate.isSome or options.endDate.isSome:
        allData = allData.filterIt(
          if it.hasKey("日付/時間"):
            try:
              # "2023/05/01 8:48:12 JST" 形式をパース
              let dateStr = it["日付/時間"].getStr()
              let parts = dateStr.split(" ")
              if parts.len > 0:
                let txDate = parse(parts[0], "yyyy/M/d")
                (not options.startDate.isSome or txDate >= options.startDate.get()) and
                (not options.endDate.isSome or txDate <= options.endDate.get())
              else:
                true
            except:
              true
          else:
            true
        )

      result = allData
      echo "✓ Loaded ", result.len, " records from ", csvPath
    except IOError:
      echo "Error: Could not read file: ", csvPath
    except:
      echo "Error processing file: ", getCurrentExceptionMsg()
  else:
    echo "Warning: No csv_path provided in options.filters"

  # リミット・オフセット適用
  let startIdx = options.offset
  let endIdx = min(startIdx + options.limit, result.len)
  if startIdx < result.len:
    result = result[startIdx ..< endIdx]
  else:
    result = @[]

method getRawSchema*(self: AmazonMonthlyReportAdapter, stream: string): JsonNode =
  ## 生データのスキーマ（JSON Schema形式）
  ##
  ## Args:
  ##   stream: ストリーム名
  ##
  ## Returns:
  ##   JSON Schema
  return %* {
    "type": "object",
    "properties": {
      "日付/時間": {"type": "string", "description": "トランザクション日時"},
      "決済番号": {"type": "string", "description": "決済番号"},
      "トランザクションの種類": {"type": "string", "description": "トランザクションタイプ"},
      "注文番号": {"type": "string", "description": "注文番号"},
      "SKU": {"type": "string", "description": "商品SKU"},
      "説明": {"type": "string", "description": "商品説明"},
      "数量": {"type": "number", "description": "数量"},
      "Amazon 出品サービス": {"type": "string", "description": "出品サービス"},
      "フルフィルメント": {"type": "string", "description": "フルフィルメント"},
      "市町村": {"type": "string", "description": "市町村"},
      "都道府県": {"type": "string", "description": "都道府県"},
      "郵便番号": {"type": "string", "description": "郵便番号"},
      "商品売上": {"type": "number", "description": "商品売上"},
      "手数料": {"type": "number", "description": "販売手数料"},
      "FBA 手数料": {"type": "number", "description": "FBA手数料"},
      "合計": {"type": "number", "description": "合計金額"}
    },
    "required": ["日付/時間", "決済番号", "トランザクションの種類"]
  }

proc importFromCsv*(
  self: AmazonMonthlyReportAdapter,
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
    if item.hasKey("決済番号"):
      metadata["settlement_id"] = item["決済番号"].getStr()
    if item.hasKey("注文番号"):
      metadata["order_id"] = item["注文番号"].getStr()
    if item.hasKey("SKU"):
      metadata["sku"] = item["SKU"].getStr()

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
