/// JSON parser built with XParsec.
/// Implements RFC 8259 (The JavaScript Object Notation Data Interchange Format).
/// BCL-minimal design to support Clef dimensional types.
namespace Fidelity.Data.JSON

open XParsec
open XParsec.Parsers
open XParsec.Combinators
open XParsec.CharParsers

#nowarn "40" // Recursive value definitions

/// Parser implementation for JSON.
module JsonParser =

    type private ParseState = {
        Depth: int
        MaxDepth: int
        // Collection parsers can backtrack over a failed child. Keep the hard
        // resource-limit diagnostic in this parse's own state across that rewind.
        DepthError: string option ref
    }

    let private withinContainer p =
        parser {
            let! state = getUserState
            if state.Depth >= state.MaxDepth then
                let! position = getPosition
                let message = $"Maximum JSON nesting depth of {state.MaxDepth} exceeded"
                state.DepthError.Value <- Some $"JSON parse error at position {position.Index}: {message}"
                return! fail (Message message)
            else
                do! setUserState { state with Depth = state.Depth + 1 }
                let! value = p
                do! setUserState state
                return value
        }

    // ============================================================================
    // Whitespace
    // ============================================================================

    let private isJsonWs (c: char) =
        c = ' ' || c = '\t' || c = '\n' || c = '\r'

    let private pWs = skipManySatisfies isJsonWs

    // ============================================================================
    // Null, Boolean
    // ============================================================================

    let private pNull =
        pstring "null" >>% JsonValue.Null

    let private pTrue =
        pstring "true" >>% JsonValue.Bool true

    let private pFalse =
        pstring "false" >>% JsonValue.Bool false

    // ============================================================================
    // Numbers
    // ============================================================================

    let private isDigit (c: char) = c >= '0' && c <= '9'

    /// JSON number: optional minus, integer part, optional fraction, optional exponent.
    let private pNumber =
        parser {
            let! chars, _ =
                manyCharsTill anyChar (
                    fun (reader: Reader<char, ParseState, _, _>) ->
                        match reader.Peek() with
                        | ValueSome c when isDigit c || c = '+' || c = '-' || c = '.' || c = 'e' || c = 'E' ->
                            fail (Message "still in number") reader
                        | _ ->
                            preturn () reader
                )
            match JsonNumberLiteral.tryCreate chars with
            | Ok literal -> return JsonValue.NumberLiteral literal
            | Error message -> return! fail (Message message)
        }

    // ============================================================================
    // Strings
    // ============================================================================

    let private pHexDigit =
        satisfy (fun c ->
            (c >= '0' && c <= '9') ||
            (c >= 'a' && c <= 'f') ||
            (c >= 'A' && c <= 'F'))

    let private hexValue (c: char) =
        if c >= '0' && c <= '9' then int c - int '0'
        elif c >= 'a' && c <= 'f' then int c - int 'a' + 10
        else int c - int 'A' + 10

    /// Parse a 4-hex-digit unicode escape: \uXXXX
    let private pUnicodeEscape =
        parser {
            let! d1 = pHexDigit
            let! d2 = pHexDigit
            let! d3 = pHexDigit
            let! d4 = pHexDigit
            let value = (hexValue d1 <<< 12) ||| (hexValue d2 <<< 8) ||| (hexValue d3 <<< 4) ||| hexValue d4
            return value
        }

    /// Parse a single escape sequence after the backslash.
    let private pEscape =
        parser {
            let! c = anyChar
            match c with
            | '"' -> return "\""
            | '\\' -> return "\\"
            | '/' -> return "/"
            | 'b' -> return "\b"
            | 'f' -> return "\f"
            | 'n' -> return "\n"
            | 'r' -> return "\r"
            | 't' -> return "\t"
            | 'u' ->
                let! high = pUnicodeEscape
                // Handle surrogate pairs
                if high >= 0xD800 && high <= 0xDBFF then
                    let! _ = pchar '\\'
                    let! _ = pchar 'u'
                    let! low = pUnicodeEscape
                    if low >= 0xDC00 && low <= 0xDFFF then
                        return string (char high) + string (char low)
                    else
                        return! fail (Message "A high surrogate must be followed by a low surrogate escape")
                elif high >= 0xDC00 && high <= 0xDFFF then
                    return! fail (Message "An unpaired low surrogate is not a Unicode scalar")
                else
                    return string (char high)
            | _ -> return! fail (Message $"Invalid escape: \\{c}")
        }

    /// Parse a JSON string character (not quote, not backslash, not control char).
    let private pStringChar =
        parser {
            let! c = satisfy (fun c -> c <> '"' && c <> '\\' && c > '\u001F')
            if c >= '\uD800' && c <= '\uDBFF' then
                let! low = satisfy (fun low -> low >= '\uDC00' && low <= '\uDFFF')
                return string c + string low
            elif c >= '\uDC00' && c <= '\uDFFF' then
                return! fail (Message "An unpaired low surrogate is not a Unicode scalar")
            else
                return string c
        }

    let private isPlainStringChar c =
        c <> '"' && c <> '\\' && c > '\u001F' && (c < '\uD800' || c > '\uDFFF')

    /// Keep ordinary text contiguous; only escapes and surrogate pairs need decoding.
    let private pPlainStringRun (reader: Reader<char, ParseState, _, _>) =
        let start = reader.Index
        match countMany1Satisfies isPlainStringChar reader with
        | Ok count -> preturn (reader.Input.SpanSlice(start, int count.Parsed).ToString()) reader
        | Error error -> Error error

    /// Dispatch once per run, preserving the strict escape and surrogate parsers.
    let private pStringSegment =
        fun (reader: Reader<char, ParseState, _, _>) ->
            match reader.Peek() with
            | ValueSome c when isPlainStringChar c -> pPlainStringRun reader
            | ValueSome '\\' -> (pchar '\\' >>. pEscape) reader
            | _ -> pStringChar reader

    /// Parse a JSON string (the content between quotes).
    let private pJsonString =
        pchar '"' >>. many pStringSegment .>> pchar '"'
        |>> fun parts -> String.concat "" parts

    let private pStringValue =
        pJsonString |>> JsonValue.String

    // ============================================================================
    // Recursive structures (Object, Array)
    // ============================================================================

    let private pValueRef = RefParser<JsonValue, char, ParseState, _, _>()

    /// Array: [ value, value, ... ]
    let private pArray =
        parser {
            let! _ = pchar '['
            let! _ = pWs
            let! items, _ = sepBy (pWs >>. pValueRef.Parser .>> pWs) (pchar ',')
            let! _ = pWs
            let! _ = pchar ']'
            return JsonValue.Array (items |> Seq.toList)
        }

    /// Object key-value pair: "key" : value
    let private pKeyValue =
        parser {
            let! _ = pWs
            let! key = pJsonString
            let! _ = pWs
            let! _ = pchar ':'
            let! _ = pWs
            let! value = pValueRef.Parser
            let! _ = pWs
            return (key, value)
        }

    /// Object: { "key": value, ... }
    let private pObject =
        parser {
            let! _ = pchar '{'
            let! _ = pWs
            let! pairs, _ = sepBy pKeyValue (pchar ',')
            let! _ = pWs
            let! _ = pchar '}'
            return JsonValue.Object (pairs |> Seq.toList)
        }

    // ============================================================================
    // Value (any JSON value)
    // ============================================================================

    let private pValue =
        fun (reader: Reader<char, ParseState, _, _>) ->
            match reader.Peek() with
            | ValueSome '"' -> pStringValue reader
            | ValueSome '{' -> withinContainer pObject reader
            | ValueSome '[' -> withinContainer pArray reader
            | ValueSome 't' -> pTrue reader
            | ValueSome 'f' -> pFalse reader
            | ValueSome 'n' -> pNull reader
            | ValueSome c when c = '-' || isDigit c -> pNumber reader
            | ValueSome c -> fail (Message $"Unexpected character: '{c}'") reader
            | ValueNone -> fail (Message "Unexpected end of input") reader

    do pValueRef.Set(pValue)

    // ============================================================================
    // Document
    // ============================================================================

    let private pDocument =
        parser {
            let! _ = pWs
            let! value = pValue
            let! _ = pWs
            let! _ = eof
            return value
        }

    /// Parse with a nonnegative nesting limit, counting open arrays and objects.
    let parseWithMaxDepth (maxDepth: int) (input: string) : Result<JsonValue, string> =
        if maxDepth < 0 then Error "Maximum JSON nesting depth must be nonnegative."
        elif isNull input then Error "JSON input must not be null."
        else
            let state = { Depth = 0; MaxDepth = maxDepth; DepthError = ref None }
            let reader = Reader.ofString input state
            let parsed = pDocument reader
            match state.DepthError.Value with
            | Some message -> Error message
            | None ->
                match parsed with
                | Ok result -> Ok result.Parsed
                | Error err ->
                    let pos = err.Position.Index
                    Error $"JSON parse error at position {pos}: {err.Errors}"

    /// Parse a JSON string, limiting open arrays and objects to 64 levels.
    let parse (input: string) : Result<JsonValue, string> =
        parseWithMaxDepth 64 input
