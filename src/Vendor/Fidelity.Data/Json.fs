/// Public API for Fidelity.Data.JSON.
namespace Fidelity.Data.JSON

/// Main entry point for JSON parsing, serialization, and navigation.
[<RequireQualifiedAccess>]
module Json =

    /// Parse a JSON string into a value.
    let parse (input: string) : Result<JsonValue, string> =
        JsonParser.parse input

    /// Parse with a nonnegative limit on open arrays and objects (default: 64).
    let parseWithMaxDepth (maxDepth: int) (input: string) : Result<JsonValue, string> =
        JsonParser.parseWithMaxDepth maxDepth input

    /// Parse a JSON string, throwing an exception on failure.
    let parseOrFail (input: string) : JsonValue =
        match parse input with
        | Ok value -> value
        | Error msg -> failwith msg

    /// Serialize a JSON value to a compact string.
    let serialize (value: JsonValue) : string =
        JsonSerializer.serialize value

    /// Serialize a JSON value with indentation for readability.
    let serializePretty (value: JsonValue) : string =
        JsonSerializer.serializePretty value

    /// Get a property from a JSON object by key.
    let prop (key: string) (value: JsonValue) : JsonValue option =
        JsonValue.prop key value

    /// Extract a string value.
    let asString (value: JsonValue) : string option =
        JsonValue.asString value

    /// Construct an exact signed integer.
    let ofInt64 value = JsonValue.ofInt64 value

    /// Construct an exact unsigned integer.
    let ofUInt64 value = JsonValue.ofUInt64 value

    /// Extract an exact integer-spelled literal; fractions and exponents are rejected.
    let tryAsInt64 value = JsonValue.tryAsInt64 value

    /// Extract an exact unsigned integer-spelled literal, with overflow detection.
    let tryAsUInt64 value = JsonValue.tryAsUInt64 value

    /// Explicitly convert a number to binary float (potentially lossy).
    let asNumber (value: JsonValue) : float option =
        JsonValue.asNumber value

    /// Extract an integer value.
    let asInt (value: JsonValue) : int64 option =
        JsonValue.asInt value

    /// Extract a boolean value.
    let asBool (value: JsonValue) : bool option =
        JsonValue.asBool value

    /// Get array items.
    let items (value: JsonValue) : JsonValue list =
        JsonValue.items value
