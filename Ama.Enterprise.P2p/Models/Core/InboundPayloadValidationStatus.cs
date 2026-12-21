namespace Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Represents the outcome of validating an inbound P2P wire envelope for decoding integrity, protocol major version compatibility, and target mesh isolation.
/// </summary>
public enum InboundPayloadValidationStatus
{
    /// <summary>
    /// The message is non-null, major-version compatible, and addressed to the expected mesh.
    /// </summary>
    Valid = 0,

    /// <summary>
    /// The wire payload was empty, unreadable, or failed to decode into an <see cref="IMeshMessage"/>.
    /// </summary>
    NullOrCorruptPayload = 1,

    /// <summary>
    /// The message protocol version is malformed or its major version does not match <see cref="Constants.ProtocolMajorVersion"/>.
    /// </summary>
    IncompatibleProtocolVersion = 2,

    /// <summary>
    /// The message targets a different mesh identifier than the listener receiving it.
    /// </summary>
    ForeignMesh = 3
}