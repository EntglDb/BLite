using BLite.Bson;
using BLite.Core;

namespace BLite.VSCode.Host.Tests;

public sealed class ClassTests
{
    [Fact]
    public void Write_DescribesWhatTheDocumentsHold()
    {
        var path = Path.Combine(Path.GetTempPath(), $"blite-{Guid.NewGuid():N}.db");
        try
        {
            using var engine = new BLiteEngine(path);
            var c = engine.GetOrCreateCollection("order-items", BsonIdType.Int32);
            BsonDocument Create(params (string Name, BsonValue Value)[] fields)
                => c.CreateDocument([.. fields.Select(field => field.Name)], b => { foreach (var (name, value) in fields) b.Add(name, value); });
            var first = Create(
                ("name", "x"), ("unit_price", 1.5m), ("count", 1), ("at", BsonValue.FromCoordinates((1.5, 2.5))), ("2nd", true),
                ("address", BsonValue.FromDocument(Create(("city", "Rome"), ("zip", 1)))),
                ("lines", BsonValue.FromArray([BsonValue.FromDocument(Create(("sku", "a"))), BsonValue.FromDocument(Create(("sku", "b"), ("qty", 2L)))])),
                ("tags", BsonValue.FromArray([])), ("nothing", BsonValue.Null), ("mixed", 1), ("vector", BsonValue.FromArray([1.0, 2.0, 3.0])), ("order_item", "same"));
            var second = Create(
                ("name", "y"), ("unit_price", 2.5m), ("count", 5L), ("at", BsonValue.FromCoordinates((1.5, 2.5))), ("2nd", false),
                ("address", BsonValue.FromDocument(Create(("city", BsonValue.Null)))),
                ("lines", BsonValue.FromArray([])), ("tags", BsonValue.FromArray([])), ("nothing", BsonValue.Null), ("mixed", "text"), ("vector", BsonValue.FromArray([1.0, 2.0, 3.0])), ("order_item", "same"));

            Assert.Equal("""
                using System.ComponentModel.DataAnnotations.Schema;
                using BLite.Bson;

                [Table("order-items")]
                public class OrderItem
                {
                    public int Id { get; set; }
                    public string Name { get; set; } = "";
                    [Column("unit_price")]
                    public decimal UnitPrice { get; set; }
                    public long Count { get; set; } // also int
                    [Column(TypeName = "geopoint")]
                    public (double Latitude, double Longitude) At { get; set; }
                    [Column("2nd")]
                    public bool Field2nd { get; set; }
                    public Address Address { get; set; } = new();
                    public List<Line> Lines { get; set; } = [];
                    public List<string> Tags { get; set; } = []; // empty in every document read
                    public string? Nothing { get; set; } // null in every document read
                    public string Mixed { get; set; } = ""; // holds values of several types (int, string), which one property cannot read
                    public List<double> Vector { get; set; } = [];
                    [Column("order_item")]
                    public string OrderItemValue { get; set; } = "";
                }

                public class Address
                {
                    public string? City { get; set; }
                    public int? Zip { get; set; }
                }

                public class Line
                {
                    public string Sku { get; set; } = "";
                    public long? Qty { get; set; }
                }

                """.ReplaceLineEndings("\n"), ClassWriter.Write("order-items", BsonIdType.Int32, [first, second]));
        }
        finally
        {
            foreach (var file in Directory.GetFiles(Path.GetTempPath(), Path.GetFileNameWithoutExtension(path) + "*")) File.Delete(file);
        }
    }
}
