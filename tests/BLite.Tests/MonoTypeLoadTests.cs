using System.Reflection;
using BLite.Core.Storage;

namespace BLite.Tests;

public class MonoTypeLoadTests
{
    /// <summary>
    /// Mono cannot load such a struct in an AOT-compiled iOS app, which is then closed at startup.
    /// CoreCLR loads it, so no other test would notice.
    /// </summary>
    [Fact]
    public void NoStruct_HasAStaticField_OfItsOwnNullableType()
    {
        const BindingFlags statics = BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;

        var offenders = typeof(LockTimeout).Assembly.GetTypes()
            .Where(type => type.IsValueType && !type.IsEnum)
            .SelectMany(type => type.GetFields(statics).Where(field => Nullable.GetUnderlyingType(field.FieldType) == type))
            .Select(field => $"{field.DeclaringType}.{field.Name}");

        Assert.Empty(offenders);
    }
}
