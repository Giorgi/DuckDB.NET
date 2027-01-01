using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace DuckDB.NET.Data.Extensions;

internal static class TypeExtensions
{
    private static readonly Dictionary<Type, DuckDBType> ClrToDuckDBTypeMap = new()
    {
        { typeof(bool), DuckDBType.Boolean },
        { typeof(sbyte), DuckDBType.TinyInt },
        { typeof(short), DuckDBType.SmallInt },
        { typeof(int), DuckDBType.Integer },
        { typeof(long), DuckDBType.BigInt },
        { typeof(byte), DuckDBType.UnsignedTinyInt },
        { typeof(ushort), DuckDBType.UnsignedSmallInt },
        { typeof(uint), DuckDBType.UnsignedInteger },
        { typeof(ulong), DuckDBType.UnsignedBigInt },
        { typeof(float), DuckDBType.Float },
        { typeof(double), DuckDBType.Double},
        { typeof(Guid), DuckDBType.Uuid},
        { typeof(DateTime), DuckDBType.Timestamp},
        { typeof(TimeSpan), DuckDBType.Interval},
        { typeof(DateOnly), DuckDBType.Date},
        { typeof(TimeOnly), DuckDBType.Time},
        { typeof(DuckDBDateOnly), DuckDBType.Date},
        { typeof(DuckDBTimeOnly), DuckDBType.Time},
        { typeof(DateTimeOffset), DuckDBType.TimestampTz},
        { typeof(BigInteger), DuckDBType.HugeInt},
        { typeof(Int128), DuckDBType.HugeInt},
        { typeof(UInt128), DuckDBType.UnsignedHugeInt},
        { typeof(string), DuckDBType.Varchar},
        { typeof(byte[]), DuckDBType.Blob},
        { typeof(decimal), DuckDBType.Decimal},
        { typeof(object), DuckDBType.Any},
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsNull([NotNullWhen(false)] this object? value) => value is null or DBNull;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static Type UnderlyingTypeOrSelf(this Type type) => Nullable.GetUnderlyingType(type) ?? type;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsFloatingNumericType<T>()
    {
        return typeof(T) == typeof(decimal) || typeof(T) == typeof(float) || typeof(T) == typeof(double);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsIntegralNumericType<T>()
    {
        return typeof(T) == typeof(byte) || typeof(T) == typeof(sbyte) ||
               typeof(T) == typeof(short) || typeof(T) == typeof(ushort) ||
               typeof(T) == typeof(int) || typeof(T) == typeof(uint) ||
               typeof(T) == typeof(long) || typeof(T) == typeof(ulong) ||
               typeof(T) == typeof(Int128) || typeof(T) == typeof(UInt128) ||
               typeof(T) == typeof(BigInteger);
    }

    public static bool AllowsNullValue(this Type type, out bool isNullableValueType, out Type? underlyingType)
    {
        underlyingType = Nullable.GetUnderlyingType(type);
        isNullableValueType = underlyingType != null;

        var isNullable = isNullableValueType || !type.IsValueType;

        return isNullable;
    }

    // The constructed type of genericDefinition (List<>, Dictionary<,>) that the type is or derives from, or null.
    public static Type? FindGenericBase(this Type type, Type genericDefinition)
    {
        for (var current = type; current != null; current = current.BaseType)
        {
            if (current.IsGenericType && current.GetGenericTypeDefinition() == genericDefinition)
            {
                return current;
            }
        }

        return null;
    }

    // An instance of the type a value is read as. That type comes from GetFieldValue<T>, whose T has no trim annotation in
    // DbDataReader, and an override cannot add one, so the compiler has no way to warn the caller about it.
    [UnconditionalSuppressMessage("Trimming", "IL2067", Justification = "The application keeps the constructor of the types it reads values as (README.md, Native AOT and trimming). The readers keep those of the types GetValue gives.")]
    public static object CreateInstance(this Type type) => Activator.CreateInstance(type)!;

    public static DuckDBLogicalType GetLogicalType<T>() => typeof(T).GetLogicalType();

    public static DuckDBLogicalType GetLogicalType(this Type type)
    {
        type = type.UnderlyingTypeOrSelf();

        if (type == typeof(decimal))
        {
            return NativeMethods.LogicalType.DuckDBCreateDecimalType(38, 18);
        }

        if (type.IsAssignableTo(typeof(IList)) && type.IsGenericType)
        {
            var genericTypeParameter = type.GetGenericArguments()[0];
            using var nestedType = genericTypeParameter.GetLogicalType();
            return NativeMethods.LogicalType.DuckDBCreateListType(nestedType);
        }

        if (ClrToDuckDBTypeMap.TryGetValue(type, out var duckDBType))
        {
            return NativeMethods.LogicalType.DuckDBCreateLogicalType(duckDBType);
        }

        throw new InvalidOperationException($"Cannot map type {type.FullName} to DuckDBType.");
    }

    public static DuckDBType GetDuckDBType(this Type type) => ClrToDuckDBTypeMap.GetValueOrDefault(type, DuckDBType.Invalid);
}
