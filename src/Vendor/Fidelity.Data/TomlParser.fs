/// TOML 1.0.0 compliant parser built with XParsec.
/// BCL-minimal design to support Clef dimensional types.
/// See: https://toml.io/en/v1.0.0
namespace Fidelity.Data.TOML

open XParsec
open XParsec.Parsers
open XParsec.Combinators
open XParsec.CharParsers

#nowarn "40" // Recursive value definitions

/// Parser implementation for TOML.
module TomlParser =

    // ============================================================================
    // Helpers - BCL-minimal string building
    // ============================================================================

    /// Concatenate a list of strings
    let private concatStrings (parts: string list) : string =
        parts |> List.fold (+) ""

    /// Convert char list to string
    let private charsToString (chars: char list) : string =
        chars |> List.toArray |> System.String

    // ============================================================================
    // Whitespace and Comments
    // ============================================================================

    /// Whitespace: space or tab (no newlines).
    let private pWs =
        skipManySatisfies (fun c -> c = ' ' || c = '\t')

    /// Newline: \n or \r\n
    let private pNewline =
        (pstring "\r\n" >>% ()) <|> (pchar '\n' >>% ())

    /// Comment: # followed by anything until newline
    let private pComment =
        pchar '#' >>. skipManySatisfies (fun c -> c <> '\n' && c <> '\r')

    /// Optional whitespace and/or comment before newline
    let private pWsComment =
        pWs >>. optional pComment

    /// Newline or end of input
    let private pNewlineOrEof =
        (pNewline >>% ()) <|> eof

    /// Optional whitespace/comment followed by newline or eof
    let private pLineEnd =
        pWsComment >>. pNewlineOrEof

    /// Skip whitespace, comments, and newlines in arrays/multiline contexts
    let private pSkipWsAndComments reader =
        let pWsNl = skipManySatisfies (fun c -> c = ' ' || c = '\t' || c = '\n' || c = '\r')
        let rec loop () =
            // Skip whitespace
            match pWsNl reader with
            | Ok _ ->
                // Check for comment
                match pComment reader with
                | Ok _ -> loop ()  // Comment found, continue skipping
                | Error _ -> preturn () reader  // No comment, done
            | Error e -> Error e
        loop ()

    /// Skip blank/comment lines
    let private pSkipBlankLines =
        skipMany (pWsComment >>. pNewline)

    // ============================================================================
    // Basic String Parsing
    // ============================================================================

    let private hexValue (c: char) =
        if c >= '0' && c <= '9' then int c - int '0'
        elif c >= 'a' && c <= 'f' then int c - int 'a' + 10
        else int c - int 'A' + 10

    /// Hex digit parser
    let private pHexDigit =
        satisfy (fun c ->
            (c >= '0' && c <= '9') ||
            (c >= 'a' && c <= 'f') ||
            (c >= 'A' && c <= 'F'))

    /// Parse 4-digit unicode escape \uXXXX
    let private pUnicode4 =
        parser {
            let! h0 = pHexDigit
            let! h1 = pHexDigit
            let! h2 = pHexDigit
            let! h3 = pHexDigit
            let value = (hexValue h0 <<< 12) ||| (hexValue h1 <<< 8) ||| (hexValue h2 <<< 4) ||| hexValue h3
            return string (char value)
        }

    /// Parse 8-digit unicode escape \UXXXXXXXX
    let private pUnicode8 =
        parser {
            let! h0 = pHexDigit
            let! h1 = pHexDigit
            let! h2 = pHexDigit
            let! h3 = pHexDigit
            let! h4 = pHexDigit
            let! h5 = pHexDigit
            let! h6 = pHexDigit
            let! h7 = pHexDigit
            let value =
                (hexValue h0 <<< 28) ||| (hexValue h1 <<< 24) |||
                (hexValue h2 <<< 20) ||| (hexValue h3 <<< 16) |||
                (hexValue h4 <<< 12) ||| (hexValue h5 <<< 8) |||
                (hexValue h6 <<< 4) ||| hexValue h7
            // Handle surrogate pairs for values > 0xFFFF
            if value <= 0xFFFF then
                return string (char value)
            else
                let adjusted = value - 0x10000
                let high = char (0xD800 + (adjusted >>> 10))
                let low = char (0xDC00 + (adjusted &&& 0x3FF))
                return string high + string low
        }

    /// Escape sequence in basic string
    let private pEscape =
        pchar '\\' >>. choice [
            pchar '"' >>% "\""
            pchar '\\' >>% "\\"
            pchar 'b' >>% "\b"
            pchar 'f' >>% "\f"
            pchar 'n' >>% "\n"
            pchar 'r' >>% "\r"
            pchar 't' >>% "\t"
            pchar 'u' >>. pUnicode4
            pchar 'U' >>. pUnicode8
        ]

    /// Non-escape character in basic string
    let private pBasicChar =
        satisfy (fun c -> c <> '"' && c <> '\\' && (c >= '\u0020' || c = '\t'))
        |>> string

    /// Basic string content (between double quotes)
    let private pBasicStringContent =
        many (pEscape <|> pBasicChar)
        |>> fun parts -> parts |> Seq.toList |> concatStrings

    /// Basic string: "..."
    let private pBasicString =
        between (pchar '"') (pchar '"') pBasicStringContent

    // ============================================================================
    // Multiline Basic String
    // ============================================================================

    /// Newline in multiline string (normalized to \n)
    let private pMlNewline =
        (pstring "\r\n" >>% "\n") <|> (pchar '\n' >>% "\n")

    /// Line ending backslash (trim following whitespace and newlines)
    let private pLineEndingBackslash =
        pchar '\\' >>. pWs >>. pMlNewline >>.
        skipManySatisfies (fun c -> c = ' ' || c = '\t' || c = '\n' || c = '\r')
        >>% ""

    /// Multiline basic string content
    let private pMlBasicStringContent =
        many (choice [
            pLineEndingBackslash
            pMlNewline
            pEscape
            pBasicChar
            (pstring "\"\"" .>> notFollowedBy (pchar '"')) >>% "\"\""
            (pchar '"' .>> notFollowedBy (pchar '"')) >>% "\""
        ])
        |>> fun parts -> parts |> Seq.toList |> concatStrings

    /// Multiline basic string: """..."""
    let private pMlBasicString =
        pstring "\"\"\"" >>.
        optional pMlNewline >>.
        pMlBasicStringContent .>>
        pstring "\"\"\""

    // ============================================================================
    // Literal Strings
    // ============================================================================

    /// Literal string content (no escapes, no single quote)
    let private pLiteralChar =
        satisfy (fun c -> c <> '\'' && (c >= '\u0020' || c = '\t'))

    /// Literal string: '...'
    let private pLiteralString =
        between (pchar '\'') (pchar '\'') (manyChars pLiteralChar)

    /// Multiline literal string: '''...'''
    let private pMlLiteralString =
        parser {
            let! _ = pstring "'''"
            let! _ = optional pMlNewline
            let! content, _ = manyCharsTill anyChar (pstring "'''")
            return content
        }

    // ============================================================================
    // String (all types)
    // ============================================================================

    /// Any TOML string
    let private pString =
        choice [
            pMlBasicString
            pMlLiteralString
            pBasicString
            pLiteralString
        ]

    // ============================================================================
    // Integers
    // ============================================================================

    let private pDecDigit = satisfy (fun c -> c >= '0' && c <= '9')

    /// Remove underscores from number string
    let private removeUnderscores (s: string) =
        s.Replace("_", "")

    /// Decimal integer (with optional sign and underscores)
    let private pDecInteger =
        parser {
            let! sign = opt (pchar '+' <|> pchar '-')
            let! digits = many1Chars (pDecDigit <|> pchar '_')
            let numStr = removeUnderscores digits
            let value = int64 numStr
            return match sign with ValueSome '-' -> -value | _ -> value
        }

    /// Hex integer: 0x...
    let private pHexInteger =
        pstring "0x" >>. many1Chars (pHexDigit <|> pchar '_')
        |>> fun s ->
            let clean = removeUnderscores s
            let mutable result = 0L
            for c in clean do
                result <- result * 16L + int64 (hexValue c)
            result

    /// Octal integer: 0o...
    let private pOctInteger =
        let pOctDigit = satisfy (fun c -> c >= '0' && c <= '7')
        pstring "0o" >>. many1Chars (pOctDigit <|> pchar '_')
        |>> fun s ->
            let clean = removeUnderscores s
            let mutable result = 0L
            for c in clean do
                result <- result * 8L + int64 (int c - int '0')
            result

    /// Binary integer: 0b...
    let private pBinInteger =
        let pBinDigit = satisfy (fun c -> c = '0' || c = '1')
        pstring "0b" >>. many1Chars (pBinDigit <|> pchar '_')
        |>> fun s ->
            let clean = removeUnderscores s
            let mutable result = 0L
            for c in clean do
                result <- result * 2L + int64 (int c - int '0')
            result

    /// Any TOML integer
    let private pInteger =
        choice [pHexInteger; pOctInteger; pBinInteger; pDecInteger]

    // ============================================================================
    // Floats
    // ============================================================================

    /// Float with exponent and/or fraction
    let private pFloat =
        parser {
            let! sign = opt (pchar '+' <|> pchar '-')
            let! intPart = many1Chars (pDecDigit <|> pchar '_')
            let! fracPart = opt (pchar '.' >>. many1Chars (pDecDigit <|> pchar '_'))
            let! expPart = opt (parser {
                let! _ = pchar 'e' <|> pchar 'E'
                let! expSign = opt (pchar '+' <|> pchar '-')
                let! expDigits = many1Chars (pDecDigit <|> pchar '_')
                return (expSign, removeUnderscores expDigits)
            })

            // Must have either fraction or exponent (or both) to be a float
            match fracPart, expPart with
            | ValueNone, ValueNone -> return! fail (Message "Expected float")
            | _ ->
                let signStr = match sign with ValueSome '-' -> "-" | _ -> ""
                let intStr = removeUnderscores intPart
                let fracStr = match fracPart with ValueSome f -> "." + removeUnderscores f | ValueNone -> ""
                let expStr =
                    match expPart with
                    | ValueSome (expSign, digits) ->
                        let s = match expSign with ValueSome '-' -> "-" | _ -> ""
                        "e" + s + digits
                    | ValueNone -> ""
                let numStr = signStr + intStr + fracStr + expStr
                return float numStr
        }

    /// Special float values
    let private pSpecialFloat =
        choice [
            pstring "inf" >>% infinity
            pstring "+inf" >>% infinity
            pstring "-inf" >>% -infinity
            pstring "nan" >>% nan
            pstring "+nan" >>% nan
            pstring "-nan" >>% nan
        ]

    /// Any TOML float
    let private pFloatValue = pSpecialFloat <|> pFloat

    // ============================================================================
    // Boolean
    // ============================================================================

    let private pBoolean reader =
        ((pstring "true" >>% true) <|> (pstring "false" >>% false)) reader

    // ============================================================================
    // Date/Time
    // ============================================================================

    let private p2Digits =
        parser {
            let! d1 = pDecDigit
            let! d2 = pDecDigit
            return int (string d1 + string d2)
        }

    let private p4Digits =
        parser {
            let! d1 = pDecDigit
            let! d2 = pDecDigit
            let! d3 = pDecDigit
            let! d4 = pDecDigit
            return int (string d1 + string d2 + string d3 + string d4)
        }

    /// Date: YYYY-MM-DD
    let private pDate =
        parser {
            let! year = p4Digits
            let! _ = pchar '-'
            let! month = p2Digits
            let! _ = pchar '-'
            let! day = p2Digits
            return { Year = year; Month = month; Day = day }: TomlLocalDate
        }

    /// Time: HH:MM:SS[.fraction]
    let private pTime =
        parser {
            let! hour = p2Digits
            let! _ = pchar ':'
            let! minute = p2Digits
            let! _ = pchar ':'
            let! second = p2Digits
            let! frac = opt (pchar '.' >>. many1Chars pDecDigit)
            let nanos =
                match frac with
                | ValueSome f ->
                    let padded = if f.Length >= 9 then f.Substring(0, 9) else f.PadRight(9, '0')
                    int padded
                | ValueNone -> 0
            return { Hour = hour; Minute = minute; Second = second; Nanosecond = nanos }: TomlLocalTime
        }

    /// Timezone offset: Z/z or +/-HH:MM
    let private pOffset =
        choice [
            (pchar 'Z' <|> pchar 'z') >>% ValueSome 0
            parser {
                let! sign = (pchar '+' >>% 1) <|> (pchar '-' >>% -1)
                let! hours = p2Digits
                let! _ = pchar ':'
                let! minutes = p2Digits
                return ValueSome (sign * (hours * 60 + minutes))
            }
        ]

    /// Offset date-time
    let private pOffsetDateTime =
        parser {
            let! date = pDate
            let! _ = pchar 'T' <|> pchar 't' <|> pchar ' '
            let! time = pTime
            let! offset = pOffset
            return TomlValue.OffsetDateTime {
                Year = date.Year; Month = date.Month; Day = date.Day
                Hour = time.Hour; Minute = time.Minute; Second = time.Second
                Nanosecond = time.Nanosecond
                OffsetMinutes = offset
            }
        }

    /// Local date-time
    let private pLocalDateTime =
        parser {
            let! date = pDate
            let! _ = pchar 'T' <|> pchar 't' <|> pchar ' '
            let! time = pTime
            return TomlValue.LocalDateTime {
                Year = date.Year; Month = date.Month; Day = date.Day
                Hour = time.Hour; Minute = time.Minute; Second = time.Second
                Nanosecond = time.Nanosecond
                OffsetMinutes = ValueNone
            }
        }

    /// Local date
    let private pLocalDate = pDate |>> TomlValue.LocalDate

    /// Local time
    let private pLocalTime = pTime |>> TomlValue.LocalTime

    // ============================================================================
    // Keys
    // ============================================================================

    /// Bare key: alphanumeric, underscore, dash
    let private pBareKey =
        many1Chars (satisfy (fun c ->
            (c >= 'a' && c <= 'z') ||
            (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') ||
            c = '_' || c = '-'))

    /// Quoted key: basic or literal string
    let private pQuotedKey = pBasicString <|> pLiteralString

    /// Simple key: bare or quoted
    let private pSimpleKey = pBareKey <|> pQuotedKey

    /// Dotted key: simple keys separated by dots
    let private pDottedKey =
        sepBy1 (pWs >>. pSimpleKey .>> pWs) (pchar '.')
        |>> fun struct (keys, _) -> keys |> Seq.toList

    /// Set a nested value, preserving duplicate and closed-inline-table guards.
    let rec private setNested (keys: string list) (value: TomlValue) (table: TomlTable): Result<TomlTable, string> =
        match keys with
        | [] -> Error "Empty key path"
        | [key] ->
            if Map.containsKey key table then
                Error $"Duplicate key: {key}"
            else
                Ok (Map.add key value table)
        | key :: rest ->
            match Map.tryFind key table with
            | Some (TomlValue.Table nested) ->
                match setNested rest value nested with
                | Ok newNested -> Ok (Map.add key (TomlValue.Table newNested) table)
                | Error e -> Error e
            | Some (TomlValue.Array entries) when not (List.isEmpty entries) ->
                match List.last entries with
                | TomlValue.Table nested ->
                    setNested rest value nested
                    |> Result.map (fun updated ->
                        Map.add key (TomlValue.Array (List.take (entries.Length - 1) entries @ [TomlValue.Table updated])) table)
                | _ -> Error $"Cannot extend non-table array: {key}"
            | Some _ -> Error $"Cannot extend non-table key: {key}"
            | None ->
                match setNested rest value Map.empty with
                | Ok nested -> Ok (Map.add key (TomlValue.Table nested) table)
                | Error e -> Error e

    // ============================================================================
    // Values (forward reference for recursion)
    // ============================================================================

    type private ParsedValue =
        { Value: TomlValue
          DeclarationPaths: string list list }

    let private scalar parser =
        parser |>> fun value -> { Value = value; DeclarationPaths = [] }

    let private pValueRef = RefParser<ParsedValue, char, unit, _, _>()

    /// Array: [value, value, ...]
    let private pArray =
        parser {
            let! _ = pchar '['
            let! _ = pSkipWsAndComments
            let! values, _ = sepBy (pSkipWsAndComments >>. pValueRef.Parser .>> pSkipWsAndComments) (pchar ',')
            let! _ = optional (pchar ',')
            let! _ = pSkipWsAndComments
            let! _ = pchar ']'
            let values = values |> Seq.toList
            return
                { Value = TomlValue.Array (values |> List.map (fun value -> value.Value))
                  DeclarationPaths = values |> List.collect (fun value -> value.DeclarationPaths) }
        }

    /// Key-value pair for inline table
    let private pInlineKeyValue =
        parser {
            let! key = pDottedKey
            let! _ = pchar '='
            let! _ = pWs
            let! value = pValueRef.Parser
            let! _ = pWs
            return (key, value)
        }

    /// Inline table: { key = value, key = value }
    let private pInlineTable =
        parser {
            let! _ = pchar '{'
            let! _ = pWs
            let! pairs, _ = sepBy pInlineKeyValue (pchar ',')
            let! _ = pWs
            let! _ = pchar '}'
            let pairs = pairs |> Seq.toList
            let table =
                pairs
                |> List.fold (fun state (keys, value) ->
                    state |> Result.bind (setNested keys value.Value)) (Ok Map.empty)
            match table with
            | Error error -> return! fail (Message error)
            | Ok table ->
                return
                    { Value = TomlValue.InlineTable table
                      DeclarationPaths =
                        [ for keys, value in pairs do
                            yield keys
                            for path in value.DeclarationPaths do yield keys @ path ] }
        }

    /// Any TOML value
    let private pValue =
        fun (reader: Reader<char, unit, _, _>) ->
            match reader.Peek() with
            | ValueSome '"' ->
                scalar (pMlBasicString <|> pBasicString |>> TomlValue.String) reader
            | ValueSome '\'' ->
                scalar (pMlLiteralString <|> pLiteralString |>> TomlValue.String) reader
            | ValueSome 't' ->
                scalar (pstring "true" >>% TomlValue.Boolean true) reader
            | ValueSome 'f' ->
                scalar (pstring "false" >>% TomlValue.Boolean false) reader
            | ValueSome '[' ->
                pArray reader
            | ValueSome '{' ->
                pInlineTable reader
            | ValueSome c when c = 'i' || c = 'n' ->
                scalar (pSpecialFloat |>> TomlValue.Float) reader
            | ValueSome c when c = '+' || c = '-' || (c >= '0' && c <= '9') ->
                scalar (choice [
                    pOffsetDateTime
                    pLocalDateTime
                    pLocalDate
                    pLocalTime
                    pFloatValue |>> TomlValue.Float
                    pInteger |>> TomlValue.Integer
                ]) reader
            | _ -> fail (Message "Expected value") reader

    do pValueRef.Set(pValue)

    // ============================================================================
    // Key-Value Pairs and Tables
    // ============================================================================

    /// Key-value pair: key = value
    let private pKeyValuePair =
        parser {
            let! keys = pDottedKey
            let! _ = pWs
            let! _ = pchar '='
            let! _ = pWs
            let! value = pValue
            return (keys, value)
        }

    /// Table header: [table.name]
    let private pTableHeader =
        parser {
            let! _ = pchar '['
            let! _ = pWs
            let! keys = pDottedKey
            let! _ = pWs
            let! _ = pchar ']'
            return keys
        }

    /// Array of tables header: [[table.name]]
    let private pArrayOfTablesHeader =
        parser {
            let! _ = pstring "[["
            let! _ = pWs
            let! keys = pDottedKey
            let! _ = pWs
            let! _ = pstring "]]"
            return keys
        }

    // ============================================================================
    // Document Parsing
    // ============================================================================

    type private Section =
        | TableSection of path: string list * pairs: (string list * ParsedValue) list
        | ArrayOfTablesSection of path: string list * pairs: (string list * ParsedValue) list

    /// Parse the entire document into sections
    let private pSections =
        parser {
            let! _ = pSkipBlankLines

            // Parse root key-value pairs
            let! rootPairs = many (parser {
                let! pair = pKeyValuePair
                let! _ = pLineEnd
                let! _ = pSkipBlankLines
                return pair
            })

            // Parse table sections
            let! sections = many (parser {
                let! _ = pWs
                let! header = (pArrayOfTablesHeader |>> fun k -> (k, true)) <|> (pTableHeader |>> fun k -> (k, false))
                let! _ = pLineEnd
                let! _ = pSkipBlankLines
                let! pairs = many (parser {
                    let! pair = pKeyValuePair
                    let! _ = pLineEnd
                    let! _ = pSkipBlankLines
                    return pair
                })
                let (keys, isArray) = header
                if isArray then
                    return ArrayOfTablesSection(keys, pairs |> Seq.toList)
                else
                    return TableSection(keys, pairs |> Seq.toList)
            })

            let! _ = pWsComment
            let! _ = eof

            return (rootPairs |> Seq.toList, sections |> Seq.toList)
        }

    /// Ensure a table path exists
    let rec private ensureTablePath (keys: string list) (table: TomlTable): Result<TomlTable, string> =
        match keys with
        | [] -> Ok table
        | key :: rest ->
            match Map.tryFind key table with
            | Some (TomlValue.Table nested) ->
                match ensureTablePath rest nested with
                | Ok newNested -> Ok (Map.add key (TomlValue.Table newNested) table)
                | Error e -> Error e
            | Some (TomlValue.Array entries) when not (List.isEmpty entries) && not (List.isEmpty rest) ->
                match List.last entries with
                | TomlValue.Table nested ->
                    ensureTablePath rest nested
                    |> Result.map (fun updated ->
                        Map.add key (TomlValue.Array (List.take (entries.Length - 1) entries @ [TomlValue.Table updated])) table)
                | _ -> Error $"Cannot extend non-table array: {key}"
            | Some (TomlValue.InlineTable _) ->
                Error $"Cannot extend inline table: {key}"
            | Some _ ->
                Error $"Key is not a table: {key}"
            | None ->
                match ensureTablePath rest Map.empty with
                | Ok nested -> Ok (Map.add key (TomlValue.Table nested) table)
                | Error e -> Error e

    /// Add an array of tables entry
    let rec private addArrayOfTablesEntry (keys: string list) (tableValue: TomlTable) (doc: TomlTable): Result<TomlTable, string> =
        match keys with
        | [] -> Error "Empty key path"
        | [key] ->
            match Map.tryFind key doc with
            | Some (TomlValue.Array arr) ->
                let newArr = arr @ [TomlValue.Table tableValue]
                Ok (Map.add key (TomlValue.Array newArr) doc)
            | Some _ ->
                Error $"Key already exists and is not an array: {key}"
            | None ->
                Ok (Map.add key (TomlValue.Array [TomlValue.Table tableValue]) doc)
        | key :: rest ->
            match Map.tryFind key doc with
            | Some (TomlValue.Table nested) ->
                match addArrayOfTablesEntry rest tableValue nested with
                | Ok newNested -> Ok (Map.add key (TomlValue.Table newNested) doc)
                | Error e -> Error e
            | Some (TomlValue.Array arr) when not (List.isEmpty arr) ->
                match List.last arr with
                | TomlValue.Table lastTable ->
                    match addArrayOfTablesEntry rest tableValue lastTable with
                    | Ok newLast ->
                        let newArr = (List.take (List.length arr - 1) arr) @ [TomlValue.Table newLast]
                        Ok (Map.add key (TomlValue.Array newArr) doc)
                    | Error e -> Error e
                | _ -> Error $"Array element is not a table: {key}"
            | Some _ ->
                Error $"Key is not a table or array of tables: {key}"
            | None ->
                match addArrayOfTablesEntry rest tableValue Map.empty with
                | Ok nested -> Ok (Map.add key (TomlValue.Table nested) doc)
                | Error e -> Error e

    /// An ordinary table may be declared once within each enclosing array entry.
    let rec private tableIdentity keys table =
        match keys with
        | [] -> []
        | key :: rest ->
            match Map.tryFind key table with
            | Some(TomlValue.Table nested) -> (key, None) :: tableIdentity rest nested
            | Some(TomlValue.Array entries) when not (List.isEmpty entries) ->
                match List.last entries with
                | TomlValue.Table nested -> (key, Some(entries.Length - 1)) :: tableIdentity rest nested
                | _ -> (key, None) :: tableIdentity rest Map.empty
            | _ -> (key, None) :: tableIdentity rest Map.empty

    /// Build the document from parsed sections
    let private buildDocument (rootPairs: (string list * ParsedValue) list) (sections: Section list): Result<TomlDocument, string> =
        let mutable doc: TomlTable = Map.empty
        let mutable error: string option = None
        let mutable explicitTables = Set.empty

        // Add root pairs
        for (keys, value) in rootPairs do
            if error.IsNone then
                match setNested keys value.Value doc with
                | Ok newDoc -> doc <- newDoc
                | Error e -> error <- Some e

        // Process sections
        for section in sections do
            if error.IsNone then
                match section with
                | TableSection(path, pairs) ->
                    let identity = tableIdentity path doc
                    if Set.contains identity explicitTables then
                        error <- Some("Duplicate table: " + String.concat "." path)
                    else
                        explicitTables <- Set.add identity explicitTables
                        match ensureTablePath path doc with
                        | Ok newDoc -> doc <- newDoc
                        | Error e -> error <- Some e

                    if error.IsNone then
                        for (keys, value) in pairs do
                            if error.IsNone then
                                match setNested (path @ keys) value.Value doc with
                                | Ok newDoc -> doc <- newDoc
                                | Error e -> error <- Some e

                | ArrayOfTablesSection(path, pairs) ->
                    let mutable entryTable: TomlTable = Map.empty
                    for (keys, value) in pairs do
                        if error.IsNone then
                            match setNested keys value.Value entryTable with
                            | Ok newTable -> entryTable <- newTable
                            | Error e -> error <- Some e

                    if error.IsNone then
                        match addArrayOfTablesEntry path entryTable doc with
                        | Ok newDoc -> doc <- newDoc
                        | Error e -> error <- Some e

        match error with
        | Some e -> Error e
        | None -> Ok doc

    /// Parse once, retaining source declaration order alongside the document maps.
    let parseWithOrder (input: string): Result<TomlDocumentWithOrder, string> =
        let reader = Reader.ofString input ()
        match pSections reader with
        | Ok { Parsed = (rootPairs, sections) } ->
            buildDocument rootPairs sections
            |> Result.map (fun document ->
                let declarations prefix (pairs: (string list * ParsedValue) list) =
                    [ for keys, value in pairs do
                        yield prefix @ keys
                        for path in value.DeclarationPaths do yield prefix @ keys @ path ]
                { Document = document
                  DeclarationPaths =
                    [ yield! declarations [] rootPairs
                      for section in sections do
                          let path, pairs =
                              match section with
                              | TableSection(path, pairs) | ArrayOfTablesSection(path, pairs) -> path, pairs
                          yield path
                          yield! declarations path pairs ] })
        | Error err ->
            let pos = err.Position.Index
            Error $"Parse error at position {pos}: {err.Errors}"

    /// Parse a TOML string into a document.
    let parse (input: string): Result<TomlDocument, string> =
        parseWithOrder input |> Result.map (fun parsed -> parsed.Document)
