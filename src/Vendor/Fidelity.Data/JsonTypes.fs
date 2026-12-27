/// JSON value types for representing parsed JSON.
/// Covers objects, arrays, strings, numbers, booleans, and null.
/// Designed to be BCL-minimal, to support Clef dimensional types.
namespace Fidelity.Data.JSON

/// A validated RFC 8259 numeric token. Its spelling is preserved until a consumer
/// chooses a numeric representation; parsing never selects float or fixed point.
type JsonNumberLiteral = private JsonNumberLiteral of string

[<RequireQualifiedAccess>]
module JsonNumberLiteral =

    /// Validate a complete numeric token without converting its value.
    let tryCreate (text: string) : Result<JsonNumberLiteral, string> =
        if isNull text || text.Length = 0 then
            Error "A JSON number must contain an integer part."
        else
            let isDigit c = c >= '0' && c <= '9'
            let mutable index = 0
            let mutable valid = true
            if text.[index] = '-' then index <- index + 1
            if index >= text.Length then
                valid <- false
            elif text.[index] = '0' then
                index <- index + 1
            elif text.[index] >= '1' && text.[index] <= '9' then
                while index < text.Length && isDigit text.[index] do
                    index <- index + 1
            else
                valid <- false
            if valid && index < text.Length && text.[index] = '.' then
                index <- index + 1
                let start = index
                while index < text.Length && isDigit text.[index] do
                    index <- index + 1
                valid <- index > start
            if valid && index < text.Length && (text.[index] = 'e' || text.[index] = 'E') then
                index <- index + 1
                if index < text.Length && (text.[index] = '+' || text.[index] = '-') then
                    index <- index + 1
                let start = index
                while index < text.Length && isDigit text.[index] do
                    index <- index + 1
                valid <- index > start
            if valid && index = text.Length then Ok (JsonNumberLiteral text)
            else Error "Invalid JSON number: expected -?(0|[1-9][0-9]*)([.][0-9]+)?([eE][+-]?[0-9]+)?."

    /// The original, validated JSON token, including scale and exponent spelling.
    let text (JsonNumberLiteral text) = text

    let private unsignedText (value: uint64) =
        let rec digits value suffix =
            let suffix = string (char (int '0' + int (value % 10UL))) + suffix
            if value < 10UL then suffix else digits (value / 10UL) suffix
        digits value ""

    let ofUInt64 value = JsonNumberLiteral (unsignedText value)

    let ofInt64 (value: int64) =
        if value < 0L then
            let magnitude = uint64 (-(value + 1L)) + 1UL
            JsonNumberLiteral ("-" + unsignedText magnitude)
        else
            ofUInt64 (uint64 value)

    let private tryMagnitude limit offset (text: string) =
        let mutable value = 0UL
        let mutable valid = offset < text.Length
        let mutable index = offset
        while valid && index < text.Length do
            let c = text.[index]
            if c < '0' || c > '9' then
                valid <- false
            else
                let digit = uint64 (int c - int '0')
                if value > (limit - digit) / 10UL then
                    valid <- false
                else
                    value <- value * 10UL + digit
                    index <- index + 1
        if valid then Some value else None

    /// Exact integer conversion. Fraction and exponent syntax are not integers here.
    let tryAsInt64 (JsonNumberLiteral text) =
        if text.[0] = '-' then
            tryMagnitude 9223372036854775808UL 1 text
            |> Option.map (fun value ->
                if value = 9223372036854775808UL then -9223372036854775808L
                else -(int64 value))
        else
            tryMagnitude 9223372036854775807UL 0 text |> Option.map int64

    /// Exact unsigned conversion; signs, fractions and exponents are rejected.
    let tryAsUInt64 (JsonNumberLiteral text) =
        tryMagnitude 18446744073709551615UL 0 text

/// A JSON value.
[<RequireQualifiedAccess>]
type JsonValue =
    /// A JSON object: ordered list of key-value pairs.
    | Object of (string * JsonValue) list
    /// A JSON array.
    | Array of JsonValue list
    /// A JSON string.
    | String of string
    /// An explicitly selected binary float, retained for callers constructing floats.
    | Number of float
    /// An exact numeric token. The parser always uses this case for JSON numbers.
    | NumberLiteral of JsonNumberLiteral
    /// A JSON boolean.
    | Bool of bool
    /// A JSON null.
    | Null

/// Module for navigating and querying JSON values.
module JsonValue =

    /// Get a property from an object by key, or None.
    let prop (key: string) (value: JsonValue) : JsonValue option =
        match value with
        | JsonValue.Object pairs -> pairs |> List.tryFind (fun (k, _) -> k = key) |> Option.map snd
        | _ -> None

    /// Get a property value with a default.
    let propDefault (key: string) (defaultValue: JsonValue) (value: JsonValue) : JsonValue =
        match prop key value with
        | Some v -> v
        | None -> defaultValue

    /// Get the keys of an object.
    let keys (value: JsonValue) : string list =
        match value with
        | JsonValue.Object pairs -> pairs |> List.map fst
        | _ -> []

    /// Get all values from an object.
    let values (value: JsonValue) : JsonValue list =
        match value with
        | JsonValue.Object pairs -> pairs |> List.map snd
        | _ -> []

    /// Get elements of an array, or empty list.
    let items (value: JsonValue) : JsonValue list =
        match value with
        | JsonValue.Array items -> items
        | _ -> []

    /// Get the item at an index in an array.
    let item (index: int) (value: JsonValue) : JsonValue option =
        match value with
        | JsonValue.Array items when index >= 0 && index < items.Length -> Some items.[index]
        | _ -> None

    /// Extract a string value.
    let asString (value: JsonValue) : string option =
        match value with
        | JsonValue.String s -> Some s
        | _ -> None

    /// Construct an exact signed integer without passing through floating point.
    let ofInt64 value = JsonValue.NumberLiteral (JsonNumberLiteral.ofInt64 value)

    /// Construct an exact unsigned integer without passing through floating point.
    let ofUInt64 value = JsonValue.NumberLiteral (JsonNumberLiteral.ofUInt64 value)

    /// Read only an exact integer-spelled token, with overflow detection.
    let tryAsInt64 value =
        match value with
        | JsonValue.NumberLiteral literal -> JsonNumberLiteral.tryAsInt64 literal
        | _ -> None

    /// Read only an exact unsigned integer-spelled token, with overflow detection.
    let tryAsUInt64 value =
        match value with
        | JsonValue.NumberLiteral literal -> JsonNumberLiteral.tryAsUInt64 literal
        | _ -> None

    /// Explicitly select a binary float, potentially losing precision or underflowing.
    /// Literal overflow returns None; the parser itself never performs this conversion.
    let asNumber (value: JsonValue) : float option =
        match value with
        | JsonValue.Number n -> Some n
        | JsonValue.NumberLiteral literal ->
            match System.Double.TryParse(JsonNumberLiteral.text literal, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture) with
            | true, value when not (System.Double.IsInfinity value) -> Some value
            | _ -> None
        | _ -> None

    /// Read an integer-spelled literal exactly, or an in-range integral legacy float.
    let asInt (value: JsonValue) : int64 option =
        match value with
        | JsonValue.NumberLiteral literal -> JsonNumberLiteral.tryAsInt64 literal
        | JsonValue.Number n when n >= -9223372036854775808.0 && n < 9223372036854775808.0 && n = float (int64 n) -> Some (int64 n)
        | _ -> None

    /// Extract a boolean value.
    let asBool (value: JsonValue) : bool option =
        match value with
        | JsonValue.Bool b -> Some b
        | _ -> None

    /// Check if the value is null.
    let isNull (value: JsonValue) : bool =
        match value with
        | JsonValue.Null -> true
        | _ -> false

    /// Count of elements (array length or object key count).
    let count (value: JsonValue) : int =
        match value with
        | JsonValue.Object pairs -> pairs.Length
        | JsonValue.Array items -> items.Length
        | _ -> 0
