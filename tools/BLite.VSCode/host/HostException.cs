namespace BLite.VSCode.Host;

/// <summary>An expected failure, with a code the extension can act on.</summary>
public sealed class HostException(string code, string message, Exception? inner = null) : Exception(message, inner)
{
    public const string Busy = "busy";
    public const string PassphraseRequired = "passphrase_required";
    public const string WrongPassphrase = "wrong_passphrase";
    public const string MasterKeyRequired = "master_key_required";
    public const string WrongMasterKey = "wrong_master_key";
    public const string NotBLite = "not_blite";
    public const string NotFound = "not_found";
    public const string NotOpen = "not_open";
    public const string ReadOnly = "read_only";
    public const string Conflict = "conflict";
    public const string Invalid = "invalid";
    public const string Cancelled = "cancelled";
    public const string BadRequest = "bad_request";

    public string Code { get; } = code;
}
