## Data Integration Platform - Bank Statement Adapter
##
## 銀行明細データの取込アダプター
## transactions_*.csv フォーマットをサポート

import std/[times, json, tables, strutils, sequtils, options, hashes, md5, streams, osproc, os]
import parsecsv
import ../../core/[ports, models]

type
  BankStatementAdapter* = ref object of DataSourceAdapter
    bankName: string
    accountType: string

proc newBankStatementAdapter*(bankName: string = "", accountType: string = ""): BankStatementAdapter =
  ## アダプターの初期化
  ##
  ## Args:
  ##   bankName: 銀行名
  ##   accountType: 口座種別
  ##
  ## Returns:
  ##   初期化されたアダプター
  result = BankStatementAdapter(
    bankName: bankName,
    accountType: accountType
  )

method sourceId*(self: BankStatementAdapter): string =
  ## データソースID
  return "bank-statement"

method sourceName*(self: BankStatementAdapter): string =
  ## データソース名（表示用）
  return "銀行明細"

method availableStreams*(self: BankStatementAdapter): seq[string] =
  ## 利用可能なデータストリーム
  return @[
    "transactions",    # 取引明細データ
    "deposits",        # 入金データのみ
    "withdrawals"      # 出金データのみ
  ]

method validateConfig*(self: BankStatementAdapter, config: JsonNode): bool =
  ## 設定の検証
  ##
  ## Args:
  ##   config: 検証する設定JSON
  ##
  ## Returns:
  ##   有効な設定ならtrue
  return true  # 最小限の設定で動作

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

proc parseAmount*(amountStr: string): float =
  ## 金額文字列を数値に変換
  ## 例: "¥19,800" → 19800.0
  ##
  ## Args:
  ##   amountStr: 金額文字列
  ##
  ## Returns:
  ##   数値化された金額
  if amountStr == "":
    return 0.0

  var cleaned = amountStr
  cleaned = cleaned.replace("¥", "")
  cleaned = cleaned.replace(",", "")
  cleaned = cleaned.replace("\"", "")
  cleaned = cleaned.strip()

  try:
    return parseFloat(cleaned)
  except:
    return 0.0

proc parseBankStatementCsv*(csvContent: string): seq[JsonNode] =
  ## 銀行明細CSVをJSON配列に変換
  ##
  ## Args:
  ##   csvContent: CSV文字列（UTF-8）
  ##
  ## Returns:
  ##   JSON配列
  result = @[]
  var parser: CsvParser
  parser.open(newStringStream(csvContent), "data.csv")

  var headers: seq[string] = @[]

  # ヘッダー行を読む
  if parser.readRow():
    headers = parser.row

  # データ行を処理
  while parser.readRow():
    var obj = newJObject()
    for i in 0 ..< min(parser.row.len, headers.len):
      let value = parser.row[i]

      # 金額フィールドは数値に変換
      if headers[i] in ["入金", "出金", "残高"]:
        obj[headers[i]] = newJFloat(parseAmount(value))
      else:
        obj[headers[i]] = newJString(value)

    result.add(obj)

  parser.close()

method fetchRawData*(
  self: BankStatementAdapter,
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
      var allData = parseBankStatementCsv(utf8Content)

      # ストリーム別フィルタリング
      case stream
      of "deposits":
        # 入金データのみ
        allData = allData.filterIt(
          it.hasKey("入金") and it["入金"].getFloat(0.0) > 0.0
        )
      of "withdrawals":
        # 出金データのみ
        allData = allData.filterIt(
          it.hasKey("出金") and it["出金"].getFloat(0.0) > 0.0
        )
      else:
        # transactions: 全データ
        discard

      # 日付フィルタリング（オプション）
      if options.startDate.isSome or options.endDate.isSome:
        allData = allData.filterIt(
          if it.hasKey("日付"):
            try:
              # "2025年11月22日" 形式をパース
              let dateStr = it["日付"].getStr()
              let cleaned = dateStr.replace("年", "-").replace("月", "-").replace("日", "")
              let txDate = parse(cleaned, "yyyy-M-d")
              (not options.startDate.isSome or txDate >= options.startDate.get()) and
              (not options.endDate.isSome or txDate <= options.endDate.get())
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

method getRawSchema*(self: BankStatementAdapter, stream: string): JsonNode =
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
      "日付": {"type": "string", "description": "取引日付"},
      "金融機関": {"type": "string", "description": "金融機関名"},
      "支店": {"type": "string", "description": "支店名"},
      "区分": {"type": "string", "description": "口座区分（普通預金等）"},
      "口座番号": {"type": "string", "description": "口座番号"},
      "摘要": {"type": "string", "description": "取引摘要"},
      "メモ": {"type": "string", "description": "メモ"},
      "出金": {"type": "number", "description": "出金額"},
      "入金": {"type": "number", "description": "入金額"},
      "残高": {"type": "number", "description": "残高"}
    },
    "required": ["日付", "金融機関", "口座番号"]
  }

proc importFromCsv*(
  self: BankStatementAdapter,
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
    if item.hasKey("金融機関"):
      metadata["bank_name"] = item["金融機関"].getStr()
    if item.hasKey("支店"):
      metadata["branch"] = item["支店"].getStr()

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
