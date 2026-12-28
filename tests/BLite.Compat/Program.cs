using BLite.Compat;

// write <dir>             Writes one database per case in <dir>/<case>.
// read-back <dir>         Has the release that wrote them read them: see Cases.ReadBackAsync.
// check <dir>             Checks every database of <dir>/<release>/<case>.
switch (args)
{
    case ["write", var dir]:
        foreach (var name in Cases.All) await Cases.WriteAsync(name, Path.Combine(dir, name));
        return 0; // without closing the last one
    case ["read-back", var dir]:
        var lost = new Dictionary<string, int>();
        foreach (var name in Cases.All) await Cases.ReadBackAsync(name, Path.Combine(dir, name), lost);
        if (lost.Count > 0)
            Console.WriteLine($"{Path.GetFileName(dir)} does not find in its own databases: {string.Join(", ", lost.Select(l => $"{l.Value} {l.Key}"))}");
        return 0;
#if !RELEASED
    case ["check", var dir]:
        return await Checker.RunAsync(dir);
#endif
    default:
        Console.Error.WriteLine("Usage: write <dir> | read-back <dir> | check <dir>. See README.md.");
        return 2;
}
