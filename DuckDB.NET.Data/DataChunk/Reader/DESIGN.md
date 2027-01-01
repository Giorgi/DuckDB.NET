# Design of the vector readers

This file records why the readers in this folder are written the way they are. Each decision says what was done,
why, what was measured, and what was tried and rejected. Read it before changing the read path: several things here
look as if they could be simpler, and the simpler form was measured and lost.

The numbers are a snapshot. They were measured on one machine in October 2026 with BenchmarkDotNet, each build in
its own process, against the previous build as the baseline. A ratio below 1 means faster. Measure again before
relying on them; the ratios should hold, the absolute times will not.

## How a typed read works

`DuckDBDataReader` holds one reader per column in a `VectorDataReaderBase[]`. `reader.GetInt64(0)` goes:

```
DuckDBDataReader.GetInt64(ordinal)
  -> GetFieldValue<long>(ordinal)
    -> VectorDataReaderBase.GetValueStrict<long>(offset)      NULL check
      -> ReadValidValue<long>(offset)
           1. the column holds exactly a long     -> load it from memory          (the fast path)
           2. long is one of the fifteen types    -> ReadInt64(offset)            (a plain virtual call)
           3. anything else                       -> GetValidValue<long>(offset)  (a generic virtual call)
```

Everything from `GetInt64` down to `ReadValidValue` is inlined into the caller. The whole design is about keeping a
read out of case 3, because of the cost described next.

## The cost everything here avoids: generic virtual methods

`GetValidValue<T>` is a virtual method with its own type parameter. A method table has one slot per method, not one
per type argument, so the runtime cannot find the right override through a slot. It looks it up in a hash table on
every call (`CORINFO_HELP_VIRTUAL_FUNC_PTR` in the compiled code). The JIT cannot inline such a call, and it does
not use profile data to guess the target as it does for a plain virtual call.

- Measured in isolation: a plain virtual call 0.6 to 1.5 ns, a generic virtual call 5 to 9 ns.
- The same cost applies to a generic method called through an interface.
- A call on an object whose exact class the JIT knows is bound directly. That is why every reader class, and
  `DuckDBDataReader` itself, is `sealed`.

## Decisions

### 1. `DuckDBDataReader` is sealed

- **What:** `public sealed class DuckDBDataReader`.
- **Why:** `GetInt32` calls `GetFieldValue<int>`, which overrides a generic virtual method of `DbDataReader`. On an
  unsealed class even that call on `this` was a lookup.
- **Measured:** 5 to 9 ns less per typed getter.
- **Keep in mind:** a call through a `DbDataReader` variable still pays the lookup. Nothing here can change that.

### 2. The fast path: `StorageType`

- **What:** a reader whose vector holds plain values of one .NET type sets `StorageType` once. `ReadValidValue<T>`
  compares `typeof(T)` with it and, on a match, loads the value from memory without calling the reader.
- **Why:** the commonest read asks for the type the column has. It needs no conversion, so it needs no reader.
- **Why it is written as a type comparison:** the base class asks only "is it the same type?" and names no type. The
  subclass decides what it stores.
- **Measured:** `GetInt32` on an INTEGER column went from about 13 ns to about 1 ns per value over decisions 1 and 2.
- **Which readers set it:** the numeric reader, the boolean reader, and the BigInteger reader for HUGEINT and
  UHUGEINT. The string, date-time, decimal and Guid readers cannot: their values need a conversion.
- **HUGEINT and UHUGEINT as `Int128` and `UInt128`** (2.0 item 9). Their `StorageType` was the DuckDB struct; since
  `Int128` and `UInt128` are the default types it is those. DuckDB stores the lower 64 bits first, then the upper, so on
  a little-endian machine the vector holds the bytes of an `Int128`. `GetValidValue` reads the structs, which lost the
  fast path, from the vector itself, so they are not boxed through the base class; they keep the generic virtual
  lookup. Read in the compiled code (.NET 8, Tier 1, Windows x64): `ReadValidValue<Int128>` compares `StorageType`,
  loads the 16 bytes with `vmovups` (unaligned, so the alignment of the vector does not matter) and stores them. It is
  not inlined into `GetFieldValue<Int128>` on .NET 8, because the method still holds the generic virtual call for other
  types; a `ReadInt128` method (decision 5) would remove that call there. On .NET 10 (10.0.14, Tier 1, Windows x64) it
  is inlined into `GetFieldValue<Int128>` and its caller: the compare, the load, and a copy through a 16-byte stack
  slot into the return buffer; the generic virtual call is left on the branch for other types. Not measured.

### 3. One numeric reader class per stored type

- **What:** `NumericVectorDataReader<TStorage>`, created by the factory with the stored type fixed. HUGEINT,
  UHUGEINT and VARINT are in `BigIntegerVectorDataReader`: VARINT because its .NET type, `BigInteger`, is not a
  plain value, and HUGEINT and UHUGEINT for the reasons in decision 7.
- **Why:** the earlier single class asked which of ten column types it had, in a `switch`, for every value. With the
  stored type as a type parameter it is a constant for the JIT.
- **How conversions work:** `NumericConverter.Convert` uses `CreateChecked` from generic math, so there is no table
  of type pairs. For a pair that cannot overflow, the .NET 10 JIT removes the `try`/`catch` by itself: INTEGER read as
  `long` is 15 bytes of code. .NET 8 keeps the `try`.
- **Measured:** `GetValue` (the path Dapper uses) 0.69 to 0.77; an integer column read as `double` 0.14 to 0.18, and
  it stopped allocating (it had boxed twice per value through `Convert.ChangeType`).
- **The price:** the JIT compiles one body per stored type. The first row of a result with all ten numeric types
  takes about 0.45 ms longer through `GetValue`, and opening it about 0.3 ms longer, once per process.
- **A FLOAT or DOUBLE read as an integer** goes to `FloatingPointToInteger<T>`: a value that is not
  `double.IsInteger` is refused, with the fraction message when it is finite and with the range message for NaN and
  the infinities. A whole value goes through `NumericConverter.Convert<double, T>`, whose checked conversion refuses
  a value out of range. A FLOAT is widened to `double` first, which is exact. Before 2.0 it called
  `Convert.ToInt32(double)` and its siblings and rounded half to even (since 0.9.2). The DECIMAL reader follows the
  same rule in `GetInteger<T>`, from the unscaled `Int128`, so a DECIMAL is never made a `decimal` to be read as an
  integer. See "Behaviour" below.

### 4. `CannotCast` builds the exception

- **What:** a refused read does `throw CannotCast(typeof(A), typeof(B))`. The method is marked `NoInlining`.
- **Why:** `throw new InvalidCastException($"...")` written inline puts the buffers of the interpolated string in the
  frame of the method. The frame is cleared on every call, whether or not the method throws. The compiled hot path of
  `GetValue` began by clearing 48 to 80 bytes of stack.
- **Measured:** `GetValue` on INTEGER 944 to 198 bytes of code; a checked conversion 463 to 87. Throughput did not
  change measurably. The first-row cost of decision 3 fell from about 1.0 ms to about 0.45 ms, because each of the ten
  bodies is cheaper to compile.
- **Rule:** do not build an exception message inline in a method on the read path.
- **The same cost, found again in `DecimalVectorDataReader.GetDecimal`.** It held the conversion of all four storage
  sizes. The one for a HUGEINT divides and has a `try` block, and the method built a message for an unknown storage
  size. Every call reserved 248 bytes of stack and cleared 56 of them (.NET 10; 280 and 72 on .NET 8), also for the
  three small sizes, whose conversion is a dozen instructions. Now the wide case is `GetWideDecimal` and the message
  is `InvalidStorageType()`. Moving the wide case alone left 40 bytes cleared per call, because of the message.
  `GetDecimal` went from 1,612 to 487 bytes on .NET 10 (1,831 to 552 on .NET 8) and clears nothing.
- **Here it did change throughput:** 4,000,000 `GetDecimal` calls on DECIMAL(18,4), against the build with decision
  3: 0.79 to 0.81 on .NET 10 (four runs, 55.6 to 56.1 ms against 69 to 70 ms). On .NET 8 the four runs were 0.70,
  0.79, 0.90 and 1.52: this build measured 55, 57 and 62 ms, and 100 ms in one launch that was slow throughout. Why
  .NET 8 varies between launches is not known. Decision 5 alone measured 0.97 to 0.99 and 0.93 to 0.94 on this read.
- **So: keep a rare, expensive case out of the method that holds the common, cheap ones.** A stack frame is sized
  and cleared for everything in the method.

### 5. Fifteen typed `Read...` methods

- **What:** `VectorDataReaderBase` declares one plain virtual method for each type `DbDataReader` has a getter for
  (`ReadBoolean`, `ReadByte`, `ReadInt16`, `ReadInt32`, `ReadInt64`, `ReadFloat`, `ReadDouble`, `ReadDecimal`,
  `ReadDateTime`, `ReadGuid`, `ReadString`, `ReadStream`), and three more: `ReadDateTimeOffset`, `ReadDateOnly` and
  `ReadTimeOnly`. Each defaults to `GetValidValue<T>`. `ReadValidValue<T>` has one line per type that calls it. A
  reader overrides the ones it produces.
- **The last three were added with decision 8,** when the conversion behind them had become cheap enough for the
  lookup to show. `DbDataReader` has no getter for these types; `GetFieldValue<T>` is how they are read. Measured
  on .NET 10, 4,000,000 values, without the method and with it:
  - a DATE read as `DateOnly`: 24.7 ms and 9.5 ms;
  - a TIMESTAMPTZ read as `DateTimeOffset`: 74.5 ms and 58.7 ms;
  - a TIME read as `TimeOnly`: without the method it took twice as long as a read of the same column as `DateTime`,
    which has one (89.8 against 42.5 ms, on battery); with it the two take the same (20.7 and 23.1 ms, on mains).

  The figures of each pair are from different runs. A further target type is worth a method only when a measurement
  shows the lookup, as here.
- **Why:** after decision 3 every read that missed the fast path still paid the lookup: a numeric column read as
  another numeric type, and every `GetString`, `GetDateTime`, `GetDecimal` and `GetGuid`.
- **Why a list of types in the base class:** a cheap call needs a slot, and a slot needs a declared method per
  target type. There is no way to get one without naming the types somewhere. `DbDataReader` has the same list.
- **Why an override is one line that seems to do nothing:**

  ```csharp
  internal override long ReadInt64(ulong offset) => GetValidValue<long>(offset);
  ```

  The class is sealed, so the call to its own `GetValidValue<long>` is bound directly; the compiled override is a
  single jump. No conversion code was written or moved for this decision.
- **Rule: an override never contains a conversion of its own.** It calls `GetValidValue<T>` of its own class. Then a
  value is converted by one piece of code whichever way it is reached, and the routes cannot disagree.
- **Why `Read...` and not `Get...`:** the string and decimal readers have private `GetString`, `GetStream` and
  `GetDecimal` methods with the same signature. They would hide a base method of that name instead of overriding it,
  with only a compiler warning.
- **Why each line in `ReadValidValue<T>` returns unconditionally:** for a type with a line, the generic virtual call
  at the end of the method is unreachable. The .NET 8 JIT refuses to inline a method that contains a generic virtual
  call, but only if it has to compile that call. So these lines are what makes the read inlinable on .NET 8. Do not
  join a run-time condition to a line.
- **Measured** against the build with decision 3, on .NET 10 and .NET 8:

  | Read | .NET 10 | .NET 8 |
  |---|---|---|
  | The stored type, one column type | 0.99 | 0.61 |
  | The stored type, eight column types | 0.97 | 0.83 |
  | INTEGER as `long` | 0.46 | 0.46 |
  | Eight integer types as `long` | 0.59 | 0.51 |
  | Eight integer types as `double` | 0.57 | 0.53 |
  | `GetString`, short strings | 0.80 to 0.83 | 0.78 to 0.79 |
  | `GetDateTime` | 0.88 | 0.89 |
  | `GetInt64` on HUGEINT | 0.90 | 0.85 |
  | `GetDecimal`, `GetGuid` | 0.97 to 0.99 | 0.93 to 0.94 |
  | `GetValue` | 1.00 | 1.02 |

- **Designs measured and rejected** (`GetInt64` on 8,000,000 values, one column type and eight column types):

  | Design | One type | Eight types | Why not |
  |---|---|---|---|
  | The generic virtual method | 50 to 59 ms | 44 ms | the starting point |
  | **Plain virtual methods (this decision)** | 22 ms | 24 ms | |
  | A typed reader object, cached per column and type | 30 ms | 30 ms | slower, and the most code |
  | A `switch` on the column type that loads and widens | 19 ms | 30 ms | best on one type, worst on eight; cannot do a conversion that may fail; puts the table of which type fits which in the base class |

- **Designs considered and not built:** calling the typed methods only from the named getters of `DuckDBDataReader`
  (measured the same for `GetString`, but it does not help `GetFieldValue<T>`, nullable reads, list items or
  user-defined function inputs); casting to the concrete reader in `DuckDBDataReader` (same limit); the same casts in
  `ReadValidValue<T>` (the base class would name its subclasses, and .NET 8 would not inline).
- **A search for a design with the same speed and no typed methods in the base class** found none. Tried, on
  .NET 10, `GetInt64` on eight INTEGER columns, with this decision at 22 ms in the same series of runs:
  - one virtual `TryRead(offset, Type, ref byte destination)` that each reader overrides with a line per type it
    produces: 43 ms. The override holds the whole chain of type comparisons (246 bytes of code against 6), and the
    value travels through memory.
  - a table of function pointers per reader class, indexed by a slot per target type: 34 ms, and level with this
    decision on eight column types. A call through a function pointer gets no guess from profile data; a plain
    virtual call does.
  - the same table filled through reflection on first use, so that no class declares anything: written, not built.
    It finds methods by name at run time and uses `MakeGenericMethod`, which cannot be declared safe for trimmed and
    ahead-of-time compiled applications. This decision is safe there by construction: the compiler sees every call.
  - not built, with the reason: a generic interface per type tested with `is` (a helper call per read); a generic
    intermediate class or a generic static stub (code generic over a reference type is shared, so the call is still
    a generic virtual call); fewer, wider virtual methods (changes behaviour at the limits).
- **Getters that brought no measured speed:** `ReadDecimal` and `ReadGuid`. A `GetDecimal` cost about 16 ns and a
  `GetGuid` about 22 ns in all when this was measured (.NET 10), and the lookup hardly showed next to that. They are
  kept so that those types take the same route as the others. Both reads have been made cheaper since, in other
  ways: see decision 4 and "Smaller decisions".

### 6. Nullable reads go through `NullableReader<TValue>`

- **What:** `GetFieldValue<int?>` cannot call `ReadValidValue<int>` directly, because it only has `int?` as its type
  parameter. `NullableHandler<T>` makes a delegate once per type. The delegate is bound to an instance of
  `NullableReader<TValue>` and calls its `Read` method.
- **Why not an expression tree, as it was:** a delegate compiled from an expression tree is compiled once, with no
  profile data. After decision 5 the JIT laid its code out with the fast path jumping away and back, and the read of
  the stored type got 7% slower on .NET 10.
- **Why an instance method and not a static one:** a delegate for a static method measured slower to call.
- **How the reader for a type is found, and why it is done in three ways.** A trimmed application keeps only code it
  can see being used, and an application compiled ahead of time (Native AOT) cannot make code at run time. Finding
  `NullableReader<TValue>` by reflection alone broke both: every nullable read threw `TypeInitializationException`.
  1. **The common types and the structs of this library are named in code** (`Known<int>() ?? Known<long>() ...`).
     A compiler sees `new NullableReader<int>()` there, so the code exists in an application compiled ahead of time.
     The chain runs once per type, when its handler is set up.
  2. **Any other type, such as an enum of the caller, is found through reflection.** The `DynamicDependency`
     attribute keeps the trimmer from removing the constructor and the `Read` method, which nothing calls by name.
     This runs only where `RuntimeFeature.IsDynamicCodeSupported` is true.
  3. **Where no code can be made at run time, such a type is read as an object and unboxed:**
     `(T)reader.GetValue(offset, type)`. That needs no code for the type, so it works for every type. It boxes, and it
     converts by the rules of the `object` path, which is why the types where the two paths differ are in the list.
- **Checked with a program published both ways** (22 reads of one row): trimmed, the output is the same as with the
  expression tree. As Native AOT, `DateTime?`, `Guid?`, `bool?`, `short?` and `DuckDBDecimal?` read, where the
  expression tree threw for each because the code it called by reflection had not been compiled; and with a type
  taken out of the list it reads through the fallback. The analyzers' warnings on the
  reflection lines are suppressed there, as the attribute does the work they cannot see.
- **A new type in the list costs one `?? Known<X>()`.** A type that is missing still works everywhere; under Native
  AOT it takes the slower fallback. Nothing tests the published forms automatically.
- The list and map readers find their builders in the same three steps (decision 9).
- **Measured**, ratio to the build with decision 3:

  | Read | Runtime | Expression tree | Static method | Instance method |
  |---|---|---|---|---|
  | `int?` from INTEGER | .NET 10 | 1.07 | 1.18 | 0.80 to 0.84 |
  | `int?` from INTEGER | .NET 8 | 0.97 | 0.96 | 0.31 to 0.35 |
  | `long?` from INTEGER | .NET 10 | 0.69 | 0.57 | 0.35 to 0.38 |
  | `long?` from INTEGER | .NET 8 | 0.59 | 0.53 | 0.35 to 0.37 |

  The last column is three runs: two of the form that finds the reader by reflection only, and one with the list of
  known types. The committed form, which adds the check for dynamic code and the fallback, was not measured again.
  Before this change a nullable read cost more than twice as much on .NET 8 as on
  .NET 10 (65 ms against 28 ms for 8,000,000 values); now both take about 23 ms. The compiled code shows that the
  old delegate called the read method on .NET 8 where the new method has it inlined, but one call does not account
  for the whole difference. The rest is not explained.

### 7. HUGEINT and UHUGEINT are converted through `Int128` and `UInt128`

- **What:** `BigIntegerVectorDataReader` reads an integer type from a HUGEINT by building an `Int128` from the two
  stored halves (a `UInt128` for UHUGEINT) and converting it with `NumericConverter.Convert`, the same converter
  the other integer columns use. A `BigInteger` is made only when a `BigInteger` is asked for.
- **Why:** the read used to go through `BigInteger` for every target type: `Upper * 2^64 + Lower`, which is two
  conversions to `BigInteger`, a multiplication and an addition, and then a checked conversion of the result back to
  64 bits. That is what `GetInt64` on the `sum()` of an integer column costs.
- **Why `Int128` and not a check written by hand:** a HUGEINT is exactly an `Int128`, and `Int128` takes part in
  generic math. So `CreateChecked` gives the right range check for every integer target, signed and unsigned, with no
  code of our own to get wrong at the limits. On .NET 10 the read as `long` compiles to two loads, a shift and a
  compare: the upper half must be the sign extension of the lower half. On .NET 8 the conversion is a call.
- **Why the class is still separate, and not `NumericVectorDataReader<Int128>`:** when this was decided, the .NET
  type of a HUGEINT column was `BigInteger`, and the generic numeric reader returns its stored type from `GetValue`.
  Since 2.0 the .NET type is `Int128` (item 9), so that reason is gone. Others remain: the provider-specific type is
  `DuckDBHugeInt`; HUGEINT is refused as `float`, `double` and
  `decimal`, which the generic reader converts; and a read as `BigInteger` goes through `ToBigInteger`. The fast path
  for `Int128` comes from `StorageType` instead (decision 2).
- **The message of a refused read names the column type:** "Cannot cast from HugeInt to Int64 in column x", and
  `UnsignedHugeInt` and `VarInt` likewise. These are the names `GetDataTypeName` returns. It said `BigInteger`
  before, which was the type the reader happened to convert from.
- **A `BigInteger` is made in one place:** `DuckDBHugeInt.ToBigInteger()` and `DuckDBUHugeInt.ToBigInteger()`, which
  convert from `Int128` and `UInt128` directly. They used to compute `Upper * 2^64 + Lower`. The reader calls them
  when a `BigInteger` is asked for (`GetFieldValue<BigInteger>`; `GetValue` too, until 2.0), and so does the decimal reader when a
  DECIMAL stored as a HUGEINT is read as `BigInteger`. The two methods are public, so their results must not change.
- **The constructors go through `Int128` and `UInt128` as well** (decision 7 in `../Writer/DESIGN.md`). So the
  constructor and `ToBigInteger()` do not check each other: a round trip would not notice a mistake they share.
  `HugeIntToBigIntegerGivesBackTheValue` and `UHugeIntToBigIntegerGivesBackTheValue` compare the two halves with
  the ones division gives, and then convert back.
- **A wide DECIMAL (more than 18 digits, stored as a HUGEINT) read as `decimal` is divided as an `Int128`:**
  `Int128.DivRem` by a power of ten from `DecimalExtensions.Int128PowersOfTen`, then the same conversion of quotient
  and remainder as before. It used `BigInteger.DivRem`, which allocates for the value, the quotient and the
  remainder. The steps were kept on purpose, so the result has the same scale as before: `1.5` from a DECIMAL(38,4),
  where a DECIMAL(18,4) gives `1.5000`. The old and the new conversion were compared on the bits of the result and
  on whether they throw, for every scale from 0 to 38: 46,820,592 conversions on each runtime, none different.
  Since 2.0 a value that fits 96 bits is built directly instead (next bullet), so that scale is gone.
- **A wide DECIMAL that fits 96 bits, with a scale of at most 28, is built from its digits and the scale** (2.0),
  like the narrower sizes, with no division: `1.5000` from a DECIMAL(38,4) as from a DECIMAL(18,4), where it was
  `1.5`. `GetDecimal` only calls `GetWideDecimal` for a HUGEINT, which builds such a value and calls the
  `NoInlining` `DivideWideDecimal` for the rest. A first version built the value inside `GetDecimal`: its frame
  grew from 80 to 136 bytes on Windows and DECIMAL(18,4) reads took 1.51 to 1.70 times as long in two check
  passes on the VM. Measured on the Linux VM, .NET 10, 4 processes, against the build before: DECIMAL(38,4)
  with `GetDecimal` 0.20 (184.7 to 36.9 ms for 4,000,000 values), DECIMAL(18,4) 0.95 (its `GetDecimal` is the
  same code as before on both OSes), HUGEINT as `long` 1.01. Pinned by `AWideDecimalKeepsTheScaleOfItsColumn`.
- **Not changed by this decision:** `GetValue` and `GetFieldValue<BigInteger>` returned a `BigInteger`; a read as
  `float`, `double` or `decimal` is refused; VARINT is stored as a byte string and still goes through `BigInteger`.
  Since 2.0 `GetValue` returns `Int128` for HUGEINT and `UInt128` for UHUGEINT (item 9); the `GetValue` row of the
  table below measured the `BigInteger` it made then.
- **Measured** against the build with decision 3, 1,000,000 rows of four HUGEINT columns read with `GetInt64`, two
  runs on each runtime: 146 and 150 ms to 30 ms on .NET 10 (0.20 to 0.21), 151 and 154 ms to 33 ms on .NET 8 (0.22).
  The build with decision 5 measured 134 and 130 ms in an earlier, separate run. Per value, moving through the rows
  included: about 37 ns before, 7.5 ns after on .NET 10 and 8.3 ns on .NET 8.
- **Measured, the reads that make a `BigInteger` and the wide DECIMAL,** ratio to the build with decision 3,
  4,000,000 values each. The machine was not quiet for any of these runs (standard deviation up to 10% of the
  mean), so the .NET 10 column is the range over two runs, three for the wide DECIMAL, and .NET 8 is one run:

  | Read | .NET 10 | .NET 8 | Allocated |
  |---|---|---|---|
  | HUGEINT with `GetValue` | 0.38 to 0.44 | 0.42 | 125 MB before and after (the box) |
  | HUGEINT as `BigInteger`, values that fit 32 bits | 0.43 to 0.50 | 0.39 | none before or after |
  | HUGEINT as `BigInteger`, larger values | 0.33 to 0.36 | 0.31 | 437 MB to 156 MB |
  | DECIMAL(38,x) with `GetDecimal` | 0.46 to 0.69 | 0.69 | 107 MB to none |

  The wide DECIMAL took 207 to 265 ms on .NET 10 where the earlier build took 381 to 505 ms, and 278 ms against
  407 ms on .NET 8: 52 to 70 ns per value, moving through the rows included.
- **Pinned by:** `HugeIntAtTheLimitsOfLongAndULong`, ten values just inside and just outside what `long` and `ulong`
  hold, for both column types; and `OverflowingHugeIntReadNamesTheColumnTypeAndTheColumn`.

### 8. A DATE, a TIME and a timestamp are converted by arithmetic

- **What:** `DateTimeVectorDataReader` (since split into a reader for DATE, one for TIMETZ and one for the
  timestamps, see "Smaller decisions") converts a DATE read as `DateTime` or `DateOnly`, and a TIMESTAMP,
  TIMESTAMP_S, _MS, _NS or TIMESTAMPTZ read as `DateTime` or `DateTimeOffset`, itself. DuckDB stores a DATE as days
  and a timestamp as a count in the unit of the column, both from 1970-01-01. A `DateTime` counts ticks of 100 ns
  from 0001-01-01. So the read is one multiplication, one addition and one comparison for the range. Both paths do
  it: the typed one and `GetValue(offset, Type)`.
- **TIME, TIME_NS and TIMETZ the same way,** TIME and TIME_NS in `TimeVectorDataReader<TStorage>` (see "Smaller
  decisions"). A TIME is microseconds from midnight, so as `TimeOnly` or `DateTime` it is `micros * 10` ticks.
  A TIME_NS is nanoseconds from midnight, so it is `nanos / 100` ticks, dropping what is
  below 100 ns; as `DuckDBTimeOnly` it drops what is below a microsecond. A TIMETZ is 64 bits: the microseconds in
  the upper 40, and in the lower 24 the offset from UTC, stored as 57,599 (the largest offset, 15:59:59) minus the
  offset in seconds. That layout is `dtime_tz_t` in DuckDB's `datetime.hpp`, read at `v1.5.6`; the constants carry
  the reference. As `DateTimeOffset` the time is put on 0001-01-02 (see "Behaviour"). DuckDB used to divide each
  TIME and TIMETZ value into hour, minute, second and microsecond (`duckdb_from_time`, `duckdb_from_time_tz`), and
  the reader multiplied them back.
- **Why:** the read used to ask DuckDB whether the value was finite (`duckdb_is_finite_*`), have DuckDB split it into
  year, month, day and time (`duckdb_from_timestamp`, `duckdb_from_date`), and put the parts back together with
  `new DateTime(year, month, day).AddTicks(...)`. The split measured 18 of the 22.9 ns of a timestamp conversion.
- **Infinity is two stored values,** the same two for every timestamp unit and two for a DATE, and the bindings have
  them as constants (`IsInfinity`). DuckDB's own functions make that comparison. An infinite value read as a .NET
  type throws `InvalidOperationException` with the message it always had.
- **The range check is one unsigned comparison** per read (`(ulong)(units - minimum) > (ulong)(maximum - minimum)`).
  It also catches the infinity markers, so the common path has no separate test for them; the helper that builds
  the exception tells the two apart. TIMESTAMP_NS has no range check: its whole range, 1677 to 2262, is inside a
  `DateTime`, so there the two markers are tested directly.
- **TIMESTAMP_NS: `ticks = nanoseconds / 100`,** what is below a tick dropped toward minus infinity, so a moment
  before 1970 keeps its date and time of day (a nanosecond before 1970 is 1969-12-31 23:59:59.9999999). DuckDB 2.0
  casts a TIMESTAMP_NS to a TIMESTAMP the same way; 1.5 and the code before it dropped the digits toward zero.
- **A value outside the .NET type** throws `ArgumentOutOfRangeException`, as before, with a message that names the
  column and the DuckDB type that can hold it. Readers of function arguments have no column name and leave it out.
- **The write side does the same arithmetic in the other direction** (decision 6 in `../Writer/DESIGN.md`). The
  epoch and the TIMETZ constants are in `Extensions/DateTimeExtensions.cs`, one copy for both directions, and the
  reader refers to them. A change to a constant changes reads and writes together, so a round trip does not show
  it; the guard below and the one of the write side do.
- **What still calls DuckDB:** a read as one of the DuckDB struct types, `DuckDBDateOnly`, `DuckDBTimestamp`,
  `DuckDBTimeOnly` or `DuckDBTimeTz`, which needs the parts. No read as a .NET type does.
- **A defect that went with it:** `make_timestamp` can store a finite TIMESTAMP below DuckDB's own minimum
  (duckdb/duckdb#26797). `duckdb_from_timestamp` throws a C++ exception for it, which reached the caller as
  `SEHException`. Catching that is not safe: in a review the process died within 20,000 such reads, on both
  runtimes. A read as `DateTime` no longer goes there. A read as `DuckDBTimestamp` still does; that is left to
  DuckDB, and the message for such a value does not recommend it.
- **The guard, because this code now assumes how DuckDB stores these types:**
  `DuckDB.NET.Test/TemporalConversionTests.cs` compares each read with what DuckDB itself says about the same value:
  the split (`GetFieldValue<DuckDBTimestamp>`), the text (`strftime`) and the count (`epoch_us`). Every day a
  `DateTime` holds is in it, each timestamp type, every second of the day for a TIME (against DuckDB's `hour`,
  `minute` and `microsecond`), and 49 pairs of time and offset for a TIMETZ. If a DuckDB release changes a unit, an
  epoch, a marker or the bits of a TIMETZ, it fails. Do not replace those comparisons with constants worked out in
  C#.
- **Checked:** the old and the new build on about 430,000 result lines per runtime (stored values through every
  accessor, lists, structs, maps, nullable targets, function arguments, three session time zones), nothing different
  but the exceptions above; 40 deliberate mistakes in the new code, 39 caught by the guard class, the last one in
  code SQL cannot reach. That was for dates and timestamps. For TIME and TIMETZ: a probe of 21 values through six
  accessors, exception messages included, printed the same before and after on both runtimes; no second reviewer
  and no deliberate mistakes there.
- **Measured** against `1.5.6-alpha.53`, 4,000,000 values, ratio of the time. .NET 8 is one run; on .NET 10 the two
  rows with a typed method of decision 5 are from a second run, and the TIME and TIMETZ rows from a third:

  | Read | .NET 10 | .NET 8 |
  |---|---|---|
  | TIMESTAMP as `DateTime` | 0.15 (125.9 to 19.3 ms) | 0.20 (117.0 to 23.0 ms) |
  | TIMESTAMP_NS as `DateTime` | 0.17 | 0.18 |
  | TIMESTAMPTZ as `DateTimeOffset` | 0.37 | 0.40 |
  | TIMESTAMP with `GetValue` | 0.24 | 0.28 |
  | DATE as `DateTime` | 0.16 (68.4 to 10.6 ms) | 0.24 (63.6 to 14.9 ms) |
  | DATE as `DateOnly` | 0.12 | 0.19 |
  | TIME as `TimeOnly` | 0.21 (100.9 to 20.7 ms) | 0.21 (126.3 to 26.6 ms) |
  | TIME as `DateTime` | 0.27 | 0.29 |
  | TIMETZ as `DateTimeOffset` | 0.45 | 0.43 |
  | The four TIME columns with no value read (control) | 1.04 (14.2 and 14.7 ms) | 1.03 |

  The test for infinity alone, before the arithmetic, measured 0.65 and 0.85 on the two DATE reads and nothing
  measurable on timestamps (.NET 10).

### 9. The list, struct and map readers look at the target type once per column

- **What:** each of the three readers keeps what it worked out about the type it was asked for last, and works it
  out again only when the type changes. A column is read as the same type row after row.
  - **Lists** (`ListVectorDataReader`): the element type, whether an item can be NULL, and which loop to take
    (`CreatePlan`). `List<int>`, `List<float>`, `List<double>`, `List<decimal>` and their nullable forms are created
    as `new List<T>(length)` and filled by `BuildList<T>` or `BuildNullableList<T>`, which test an item for NULL once
    and read it with `ReadValidValue<T>`. It was tested twice, three times for a nullable item, and the list was made
    by `Activator.CreateInstance` and grew. Any other type, and a class derived from a list type, is created as
    before. `ReadValidValue<T>` is internal for this.
  - **Structs** (`StructVectorDataReader`): the properties of the target type, each paired with the reader of its
    field (`CreatePlan`). It was a case-insensitive dictionary lookup for every property of every row,
    and a lookup in the process-wide cache of types. The lambda for that cache is static: one that used the
    parameter of the method made C# allocate a closure at the start of the method, for every row, also on the path
    for `Dictionary<string, object>`, which never reaches the lambda; on .NET 8 a delegate as well.
  - **Maps** (`MapVectorDataReader`): the types a key and a value are read as, and whether a value can be NULL
    (`CreatePlan`). `GetGenericArguments` allocated an array for every row.
- **`CreatePlan` of the list reader is `NoInlining`.** Inlined, its reflection made `GetList` set up a frame for a
  native call and clear a 184-byte frame on every row (Tier 1, both runtimes): 2,749 bytes of code against 965. An
  A/B of the attribute alone measured no difference, 1.01 and 0.94 (.NET 10). Kept because it is one line and the
  work it removes is in the listing. A method sets up on entry what any part of it may need, so code that runs
  only when the target type changes still costs on every row once it is inlined. `CreatePlan` of the map and
  struct readers is `NoInlining` for the same reason; their listings were not checked.
- **Measured** against the commit before, 200,000 rows, on the performance cores; .NET 10 in two runs, .NET 8 in
  one. The control is an INTEGER column read as `int` (1.00 to 1.03):

  | Read | .NET 10 | .NET 8 | Allocated per row |
  |---|---|---|---|
  | `INTEGER[5]` as `List<int>` | 0.30, 0.33 | 0.38 | 160 to 80 B |
  | `INTEGER[]` with NULL items as `List<int?>` | 0.30 | 0.32 | 240 to 96 B |
  | `INTEGER[]` of 0 to 9 items as `List<int>` | 0.41 | 0.43 | 137 to 74 B |
  | `INTEGER[5]` as `List<long>` | 0.69, 0.67 | 0.77 | 448 to 416 B |
  | STRUCT as a class | 0.63, 0.64 | 0.62 | 148 to 124 B; 207 to 124 B on .NET 8 |
  | STRUCT as `Dictionary<string, object>` | 0.97, 0.95 | 1.05 | 324 to 300 B |
  | MAP as `Dictionary<int, string>` | 0.53, 0.57 | 0.68 | 316 to 276 B |

- **Nothing that is read changed.** `CompositeReadTargetTypeTests` reads one column as different types in turn,
  and as a class derived from a list type; it passes on the build before and on the build after.
- **Left for 2.0** (`issues/deferred-to-2.0.md`, item 4): every item of a list of another type, every key and value
  of a map and every field of a struct is still read as an object and boxed, and such a list is still made by
  `Activator` and grows. They convert by the typed path's rules since 2.0 item 4 (see "Behaviour"), so reading
  them on the typed path is now a change of speed only.
- **Done in 2.0 for lists** (item 6): the list half of the bullet above. A builder (`ValueListBuilder<T>`,
  `NullableListBuilder<T>`, `ReferenceListBuilder<T>`) now fills the list, chosen once per column by `CreatePlan`;
  it replaces `BuildList<T>` and `BuildNullableList<T>` of the eight types. It tests an item for NULL once and reads
  it with `ReadValidValue<T>`, the conversion of `GetFieldValue<T>` on a column. A `List<T>` is created by the
  builder at its size; a class derived from `List<T>` (generic or not) is created by `Activator` and filled by the
  builder; any other collection (`Collection<T>`, ...) is filled through `IList` with each item read
  as an object, as before. `Build` is one plain virtual call per row.
  - The builders for the common element types are named in `CreateBuilder` (in `ListVectorDataReader.Builders.cs`
    with the builders), as the nullable reader names its types
    (decision 6), so an application compiled ahead of time has their code. Any other element type (an enum of the
    caller, a nested list) gets a builder through `MakeGenericType` where `RuntimeFeature.IsDynamicCodeSupported`,
    and none where it is not. Without a builder the items are read as objects, as before, and that object path also
    needs the list type's constructor: under Native AOT, `Activator.CreateInstance` throws `MissingMethodException`
    for a collection type the application does not create itself. That was so before for every element type but
    the eight; a named type now works under Native AOT, and so do the nested lists `GetValue` gives (a
    `List<List<int>>`), whose constructor `GetOtherList` keeps. `GetBoxedDictionary` keeps those of its dictionaries
    in the same way. For its own types the application does it, as `README.md` describes (Native AOT and trimming).
  - What changed, pair by pair, is in `issues/2.0-item6-typed-lists.md`: no value changed and nothing that gave a
    value throws; integers and ENUM as `BigInteger`, VARINT and HUGEINT as a narrower integer, ENUM as a number and
    BIT as `BitArray` now read; a mismatched item throws `InvalidCastException` where `IList.Add` threw
    `ArgumentException`. Maps and structs are item 7.
- **Done in 2.0 for maps and structs** (item 7):
  - **Maps:** a `Dictionary<TKey, TValue>`, or a class derived from one, gets a builder per target type
    (`CreateBuilder`, in `MapVectorDataReader.Builders.cs` with the builders): `MapBuilder<TKey, TValue>`, or
    `NullableValueMapBuilder<TKey, TValue>` for a `TValue?` value.
    It creates the dictionary at its size (a derived class: `Activator`, no capacity), reads keys and values
    with `ReadValidValue<T>` and adds them with the generic `Add`: no box. The builder is found as the list's is:
    52 pairs are named (keys `string`, `int`, `long`, `Guid`; values `string`, `int`, `long`, `double`, `bool`,
    `DateTime`, `Guid` and the nullable six), any other pair through `MakeGenericType` where
    `RuntimeFeature.IsDynamicCodeSupported`. Otherwise, and for a type that is not a `Dictionary<,>` or a dictionary
    with a nullable key type, the map is filled through `IDictionary` with every key and value read as an object. The
    key and value types are those of the `Dictionary<TKey, TValue>` the target is or derives from (`CreatePlan`), so
    a class derived from one is read by its base on both paths; `object` keys or values are refused, also when only
    the base names them. The named list is short because each pair is compiled into every Native AOT application.
  - **Structs** into a class or a C# struct: one property setter per settable property, generic over the declaring
    type and the property type, made once per process per target type (`SetterCache`, in
    `StructVectorDataReader.Setters.cs`). Each column pairs the setters with its field readers once per target type
    (`StructPlan`, of `BoundProperty` pairs). The setter calls an open-instance delegate made from the set method
    (for a struct, one taking it by `ref`, called on the struct inside the box that is returned). Per row: a NULL
    test, `ReadValidValue<TProperty>` and a typed delegate call; no box. The declaring type is the caller's, so
    nothing can be named for Native AOT: without dynamic code the cache holds the boxed setters of before
    (`BoxedPropertySetter`), with the same rules.
  - **Under the JIT, a STRUCT read into a C# struct gave every property at its default** until 2.0: the compiled
    setter unboxed the struct into a copy and set the copy. Without dynamic code the expression was interpreted, and
    the interpreter set the struct inside the box, so Native AOT was not affected. Now the typed path sets it in
    place; the fallback is unchanged.
  - What changed, pair by pair, is in `issues/2.0-item7-typed-map-struct.md`. Left: a STRUCT read into a class is
    still created with `Activator.CreateInstance` per row.
- **The fallbacks without dynamic code are not run by the test suite.** Under the JIT every `List<T>`, every
  `Dictionary<TKey, TValue>` without a nullable key type and every struct target gets a typed builder or setter.
  So the object paths (`FillBoxedList`, `GetBoxedDictionary`, `BoxedPropertySetter`) are reached for such targets
  only where `RuntimeFeature.IsDynamicCodeSupported` is false, as under Native AOT, and the tests never run there.
  They were checked by hand, by setting `System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported` to
  false in the test project's built `runtimeconfig.json` (2026-10-26). Running that in CI is an open question.

### Smaller decisions

- **`BigIntegerVectorDataReader` is a separate, non-generic class.** VARINT reads as `BigInteger`, which is not a
  plain value, so it cannot be `NumericVectorDataReader<TStorage>`. HUGEINT and UHUGEINT have been `Int128` and
  `UInt128` since 2.0; decision 7 gives the reasons that keep them in this class. Loosening the
  constraint on `TStorage` to fit them in would make the class compile to code shared between types, and the stored
  type would stop being a constant for the JIT.
- **`DecimalVectorDataReader` has no inner reader.** It reads a HUGEINT-backed decimal from its own data pointer. It
  used to hold a numeric reader only for that, and had to reset and dispose it with every chunk.
- **A UUID is converted to a `Guid` from its parts** (`GuidConverter`, in `Extensions`). DuckDB stores a UUID as the
  128-bit number its text form spells, with the top bit flipped, so the two halves hold exactly the parts the `Guid`
  constructor takes. The conversion used to write both halves into a 32-byte stack buffer, move 16 bytes one at a
  time through a table of positions and build the `Guid` from a span: 188 bytes of code with a loop, against 116
  with none (.NET 10). The write direction reads two big-endian 64-bit numbers from the bytes of the `Guid`. Old and
  new were compared in both directions on 40,001,412 values per runtime, none different. Measured, 4,000,000
  `GetGuid` calls against the build with decision 3: 95.9 to 66.1 ms on .NET 10 (one run, 0.69); on .NET 8 two
  noisy runs, 0.44 and 0.55. The write direction is not measured.
- **A column type with no reader gets a plain `VectorDataReaderBase`** from the factory (a UNION column, for
  example). The query runs, and every read of a value throws "Unrecognised type". Do not make a real reader the
  default: it would return values read with the wrong layout.
- **The boolean reader returns two shared boxed objects from `GetValue`.** `GetValue` returns `object`, so a value is
  boxed on every call; a boolean has two values, so the boxes are made once. Reading a BOOLEAN column through
  `GetValue` allocates nothing. No other type can do this.
- **Strings are decoded with `Encoding.UTF8.GetString(pointer, length)`,** not with the `string` constructor that
  takes an encoding. Both end in the same decoder; the constructor validates more on the way. Short strings measured
  7 to 8% faster.
- **`GetValueCore(offset, Type)` (called `GetValue(offset, Type)` before 2.0) in the numeric reader compares the requested type with `typeof(TStorage)` first** and
  boxes the stored value once. Any other type goes to `GetValueAs`, which is not inlined: one comparison per
  numeric type, each calling `GetValidValue<X>`. The class is sealed, so each call is bound directly, with no
  generic virtual lookup (checked in the .NET 8 disassembly). `GetValue` on an INTEGER column stays 77 bytes and
  clears no stack. It used to call `Convert.ChangeType`, which boxed a second time and had rules of its own.
- **`BigIntegerVectorDataReader.GetValueCore` and `DecimalVectorDataReader.GetValueCore` work the same way.** The BigInteger
  reader takes the column types first (`Int128`, `UInt128`, `BigInteger`), then its own DuckDB struct, then maps the eight integer types to
  `GetValidValue<X>`. The decimal reader gives its `decimal` only to a type that can hold one (`IsAssignableFrom`:
  `decimal`, `decimal?`, `object`), which is exactly what the typed path's unbox accepts, and refuses any other type
  with `CannotCast`. It used to return the `decimal` for any type, and the read failed later in the list, the
  dictionary or the property setter with another exception.
- **TIME and TIME_NS have their own reader, `TimeVectorDataReader<TStorage>`,** with the stored struct as the type
  parameter (`DuckDBTime` or `DuckDBTimeNs`), as decision 3 does for numbers. The two differ only in the unit, so
  the rules (`TimeOnly`, `DateTime`, `TimeSpan`, `DuckDBTimeOnly`, 24:00:00) are written once, and the unit is a
  constant for the JIT: no test of the column type and no divisor kept in a field. `StorageType` is not set, so the
  stored structs are not types a value is read as (`GetFieldValue<DuckDBTime>` throws as before). Every read of
  either column, in every target type including the refused ones, in a column, a list and a struct, gave the same
  value or the same exception before and after the move.
  - **Measured** on the Azure VM (AMD EPYC 9V45, Linux, .NET 10, DuckDB 2.0.0), `DateTimeReaderBenchmark`, against
    the build before (`8929163`), per-process medians of 4 launches, the INTEGER control at 1.01: TIME as `TimeOnly`
    0.94, `DateTime` 0.95, `TimeSpan` 0.93, `DuckDBTimeOnly` 0.86; TIME_NS as `TimeOnly` 0.85, `DateTime` 0.73,
    `TimeSpan` 0.89, `DuckDBTimeOnly` 0.89. Results in `azure/results/2.0-run/time-split`.
  - **The code (Tier 1, same VM):** each of the new `GetValidValue<T>` is 21 to 88 bytes with no test of the column
    type, where the shared method was 304 to 501 bytes with a 64-byte frame and one stack store. `Unsafe.As` on the
    `TStorage` local leaves no code.
  - **The readers left behind gained too.** Without the TIME branches the JIT inlines the timestamp conversion
    (`GetTicks`) into `DateTimeVectorDataReader.GetValidValue<DateTime>`: 501 bytes instead of 380, frame 64 instead of
    48, but no call on the timestamp path. TIMESTAMP as `DateTime` 0.95, TIMESTAMP_NS 0.95, through `GetValue` 0.84.
    DATE 1.00 to 1.01 (`GetValidValue<DateOnly>` 203 bytes instead of 279), TIMETZ 1.00, TIMESTAMPTZ as
    `DateTimeOffset` 1.02.
- **DATE, TIMETZ and the timestamps have a reader each,** `DateVectorDataReader`, `TimeTzVectorDataReader` and
  `TimestampVectorDataReader`, which replace `DateTimeVectorDataReader`. They mirror the writers of the three
  (`Writer/DESIGN.md`, decision 19). A read has no test of the column type: the shared `GetValidValue<T>` tested for
  DATE and for TIMETZ before every timestamp read, and held the branches of all seven column types in one frame
  (see "Costs" below). The timestamp reader keeps its unit in a field, as before: TIMESTAMP, TIMESTAMP_S, _MS, _NS and
  TIMESTAMPTZ share the rules, and the unit is one multiplication. The message for a value outside the range of the
  .NET type is built by `OutOfRange` in the base class, used by the DATE and timestamp readers. Each reader overrides
  the typed `Read...` methods of the types it gives (DATE: `DateTime`, `DateOnly`; TIMETZ: `DateTimeOffset`;
  timestamps: `DateTime`, `DateTimeOffset`); the shared class also overrode `ReadTimeOnly`, which only ever threw.
  Every read of the seven columns (47 values, infinities, the ends of each range and NULL among them) as 16 target
  types, in a column, a list and a struct, and through `GetValue`, `GetProviderSpecificValue` and `GetDateTime`, gave
  the same value or the same exception and message before and after: 2,544 reads.
  - **Measured** on the Azure VM (AMD EPYC 9V45, Linux, .NET 10, DuckDB 2.0.1), `DateTimeReaderBenchmark`, against
    the build before (`ce7264b`), per-process medians of 4 launches, the INTEGER and TIME controls at 1.01 and 0.99:
    TIMESTAMP as `DateTime` 0.85, TIMESTAMP_NS 0.83, TIMESTAMP through `GetValue` 0.98, DATE as `DateTime` 0.95, as
    `DateOnly` 0.93, TIMESTAMPTZ as `DateTimeOffset` 0.99, TIMETZ 0.98. Results in
    `azure/results/2.0-run/temporal-split`.
  - **The code (Tier 1, same VM):** the shared `ReadDateTime` was 433 bytes with a 16-byte frame and
    `GetValidValue<DateTime>` 469 bytes with a 48-byte frame and a stack store; the timestamp `ReadDateTime` is 219
    bytes and the DATE one 87, with no frame. DATE `ReadDateOnly` 164 bytes with a frame, now 51 without. A
    `DateTimeOffset` keeps the constructor call and its frame (see "Costs"), so those reads barely moved.
  - **What it costs: a row of DATE and TIMESTAMP columns read as `DateTime` takes 1.05** (four processes 1.04 to
    1.16, `ReadDatesAndTimestampsAsDateTime`). `DuckDBDataReader.GetDateTime` makes one virtual call to the column's
    reader, and dynamic PGO keeps one class profile for it, whichever column the call reads. With the shared class
    every column inlined it behind one type test that always passed. Now the profile is half DATE and half TIMESTAMP;
    the JIT guards for the DATE reader in every column, so each TIMESTAMP column fails the test and makes the virtual
    call, not inlined (read in the Tier 1 code of a loop over `d, ts, d, ts`). Kept by the maintainer (2026-11-24):
    a column of one type is the common case, and each gains more than the mixed row loses.

### Costs that are known and not yet removed

- **A row that reads columns of two of the date and time readers as the same type,** a DATE and a TIMESTAMP as
  `DateTime`, makes a virtual call for one of the two (see the split above, 1.05). The shared reader that avoided it
  tested the column type on every read and cleared part of its stack frame on every call (40 bytes for `TimeOnly`
  and `DateOnly`, 24 for `DateTime`, .NET 10, measured when it also served TIME and TIME_NS).
- **A TIMESTAMPTZ or TIMETZ read as `DateTimeOffset` keeps about 15 ns per value** where a `DateTime` takes 5: the
  constructor of `DateTimeOffset` is a call that validates the offset. That is the cost of the type.
- **A read as `DuckDBTimestamp`, `DuckDBDateOnly`, `DuckDBTimeOnly` or `DuckDBTimeTz` calls DuckDB,** by design
  (decision 8).
- **A wide DECIMAL beyond 96 bits, or with a scale above 28, is still divided on every read:** about 50 to 70 ns
  per value. A value that fits is built directly since 2.0 (decision above).
- **`GetValue` boxes every value** except booleans. It returns `object`; nothing can be done about it here.
- **A scalar function whose callback is written against the interfaces reads its inputs through
  `IDuckDBDataReader.GetValue<T>`,** a generic method on an interface, which is looked up at run time on every
  value. Decision 5 removed the second lookup behind it, not this one. The typed forms
  (`RegisterScalarFunction<int, int>("f", x => x + 1)`) do not: their loops call `GetValue<T>` on
  `VectorDataReaderBase`, where it is not virtual and is inlined (decision 8 in `../Writer/DESIGN.md`).

## Behaviour: what converts to what

`DuckDB.NET.Test/NumericReaderConversionTests.cs` pins the numeric part of this, `DuckDBDataReaderEnumTests.cs` the
ENUM row, and `TemporalConversionTests.cs` and `Parameters/TimeTests.cs` the dates, times and timestamps at the end.

| Column | As an integer type | As `float` or `double` | As `decimal` | As `BigInteger` |
|---|---|---|---|---|
| TINYINT to UBIGINT | the value if it fits | the value | the value | the value |
| FLOAT, DOUBLE | the value if it is whole and fits | the value | the value | refused |
| HUGEINT, UHUGEINT, VARINT | the value if it fits | refused | refused | the value |
| DECIMAL | the value if it is whole and fits | refused | the value | the value if it is whole |
| ENUM | its position in the list of names, if it fits | refused | refused | its position |

- **`Int128` and `UInt128` are integer types in this table** (2.0 item 9), with one exception: FLOAT and DOUBLE are
  refused as both, whatever the value, as HUGEINT, UHUGEINT and VARINT are refused as `float` and `double`. So
  HUGEINT reads as `Int128` and UHUGEINT as `UInt128` as they are; across the two, and from VARINT, DECIMAL and
  ENUM, the value is read when it fits (`Int128.CreateChecked`, `UInt128.CreateChecked` in `NumericConverter`).
  **They are also the default types of the two columns** (2.0): `GetValue`, `GetFieldType`, `ExecuteScalar`, the
  schema table and the `object` path give `Int128` for HUGEINT and `UInt128` for UHUGEINT, where they gave
  `BigInteger`. VARINT, which has no bound, stays `BigInteger`; `GetFieldValue<BigInteger>` still reads all three, and
  `GetProviderSpecificValue` gives the DuckDB structs, as before. Neither type has a typed `Read...` method (decision
  5), so such a read goes through `GetValidValue<T>`, with its lookup; it was not measured. Pinned by the cases of
  the two types in `NumericReaderConversionTests` and `NumericReadPathAgreementTests`.
- A refused read throws `InvalidCastException`. Where this code refuses it (an integer that does not fit, a DOUBLE
  out of range, an ENUM), the message names both types and the column: `Cannot cast from Int32 to Byte in column x`.
  HUGEINT, UHUGEINT and VARINT as `double` say `Cannot cast from HugeInt to Double in column x`, and DOUBLE as
  `BigInteger` likewise. A FLOAT, DOUBLE or DECIMAL with a fraction read as an integer type (or a DECIMAL as
  `BigInteger`) says `Cannot cast a value with a non-zero fractional part to Int32 in column x`; the fraction is
  checked before the range, so 2147483647.5 as `int` gives this message.
- An ENUM column also reads as `string` (the name) and as a C# enum type of any size. The enum reader converts a
  C# enum through the size of that enum: `Unsafe.As` reads as many bytes as the target type has, so giving it a
  smaller value reads past it. It once did, for every type but `string`.
- DOUBLE as `float` is the C# cast with no check: digits are lost, and a value too large reads as infinity. Npgsql
  does the same.
- FLOAT or DOUBLE as `decimal` is the C# cast: a `double` keeps 15 significant digits and a `float` 7. NaN, infinity
  and a value out of range are refused. Npgsql refuses this read altogether; here it is allowed on purpose.
- **One set of rules** (2.0 item 4). A column, a list item, a map key or value and a struct field read into a class
  convert alike: `GetValue(offset, Type)`, which the list, map and struct readers call, maps the type to the typed
  read. So the table above holds for all of them. Pinned by `NumericReadPathAgreementTests`. Before 2.0 the
  `object` path used `Convert.ChangeType`: an integer read as `BigInteger`, and a HUGEINT, UHUGEINT or VARINT read
  as an integer type, threw there, and a DECIMAL read as another type failed with `ArgumentException`.
- **ENUM follows the same rule.** `EnumVectorDataReader.GetValueCore(offset, Type)` gives the name for `string`, uses
  `Enum.ToObject` for a C# enum (the type is known only at run time; it keeps the bytes that fit, as the typed
  path's `ToEnum` does), maps the integer types and `BigInteger` to `GetValidValue<X>`, and refuses the rest with
  the typed path's message. It used to call `Enum.ToObject` for every type, so an ENUM read as an integer type in a
  list, a map or a struct threw `ArgumentException`. Pinned by `EveryPathReadsAnEnumLikeTheColumn`.
- **Not the same on purpose:** a list of `object` and a dictionary with `object` keys or values are refused with
  their own message, where `GetFieldValue<object>` on a column gives the value.
- **A target that cannot hold a LIST or a MAP throws `InvalidCastException`** (2.0), as Npgsql's do: an interface or
  an abstract class (`IEnumerable<int>`, `IList<int>`, `IDictionary`, `IReadOnlyDictionary<K, V>`), a type that is
  not an `IList` (`HashSet<int>`) or not an `IDictionary` (`string`, `List<KeyValuePair<K, V>>`). `CreatePlan`
  refuses it once per target type, before anything is created. Before 2.0 the reader called
  `Activator.CreateInstance` first, so an interface, an abstract class or `string` threw `MissingMethodException`, a
  type that is not an `IList` `ArgumentException`, and one that is not an `IDictionary` `InvalidOperationException`.
  Pinned by `ReadListIntoATypeThatCannotHoldItIsRefused` and `ReadMapIntoATypeThatCannotHoldItIsRefused`.
- **`object` means the column's own .NET type, for every reader** (2.0). `ReadValidValue<object>` and
  `GetValue(offset, typeof(object))` both read the value as `ClrType`, which is what `GetFieldValue<object>` and
  `GetValue(ordinal)` on a column give. The rule is written once, in `VectorDataReaderBase`: a line in
  `ReadValidValue<T>`, and `GetValue(offset, Type)`, which is no longer virtual and maps `object` to `ClrType` before
  it calls the reader's `GetValueCore`. `GetValue(offset)` and `GetProviderSpecificValue` call `GetValueCore` directly,
  so the column paths pay nothing for it. It covers a struct field read into an `object` property (the typed property
  readers and the boxed setters used without dynamic code) and `IDuckDBDataReader.GetValue<object>` in a scalar
  function. A list of `object` and a dictionary with `object` keys or values stay refused (above).
  Before 2.0 a number, HUGEINT or ENUM threw "Cannot cast from Int32 to Object"; a DATE, TIMESTAMP (any unit),
  TIME, TIMETZ or INTERVAL gave the DuckDB struct (`DuckDBDateOnly`, `DuckDBTimestamp`, `DuckDBTimeOnly`,
  `DuckDBTimeTz`, `DuckDBInterval`) instead of `DateOnly`, `DateTime`, `TimeOnly`, `DateTimeOffset`, `TimeSpan`; a
  STRUCT gave an empty `object`; a LIST or an ARRAY threw `InvalidCastException`, and a MAP
  `InvalidOperationException`. Pinned by `ObjectTargetReadTests`.
- **A STRUCT reads as `List<KeyValuePair<string, object>>`,** or a class derived from it: every field in order, with
  its name. It is the read that keeps all the fields of an unnamed struct, `row(1, 2)`: DuckDB reports the empty name
  for each of them, so the `Dictionary<string, object>` that `GetValue` returns holds only the last. A struct field
  directly inside it is read as a list of pairs too, at any depth and whether or not its fields have names, so the
  type of the result depends on the type asked for and not on the data. A struct inside a list or map field is read as
  its default type, the dictionary. Pinned by the `ReadStructAsKeyValueList...` tests in `DuckDBDataReaderStructTests`.
- **A fraction read as an integer type is refused** (2.0 item 5), for FLOAT, DOUBLE and DECIMAL alike, on every
  path: 1.5, 2.5, -0.5, 0.1 and 41.99999999999999 as `int` throw `InvalidCastException`; 42.0 and -0.0 read as 42
  and 0. There is no tolerance for a value that is nearly whole: read it as `double` or `decimal` and round it.
  Before 2.0 FLOAT and DOUBLE rounded half to even (`Convert.ChangeType`'s rule, which nobody chose) and a DECIMAL
  was refused as `sbyte` to `ulong` whatever its value. Npgsql refuses `real` and `double precision` as an integer
  altogether and drops the fraction of a `numeric`; this rule is neither, on purpose (`issues/npgsql-parity.md`,
  section 7). Pinned by `FloatingPointColumnReadAsInteger`, `DoubleReadAsIntegerIsCheckedAgainstTheRangeOfTheRequestedType`,
  `DecimalReadAsIntegerNeedsAWholeValue` and `DecimalReadAsIntegerIsCheckedAgainstTheRangeOfTheRequestedType`.

Dates, times and timestamps (decision 8):

- A DATE reads as `DateOnly` (what `GetValue` returns), `DateTime` at midnight, or `DuckDBDateOnly`. A timestamp of
  any unit reads as `DateTime` (what `GetValue` returns), `DateTimeOffset` with offset zero, or `DuckDBTimestamp`.
- A `DateTime` has `Kind` `Unspecified`, also for a TIMESTAMPTZ, which DuckDB stores in UTC.
- A TIMESTAMP_NS loses what is below 100 ns, toward minus infinity. Read as `DuckDBTimestamp` it loses what is below
  a microsecond.
- Infinity reads only as the DuckDB types; as a .NET type it throws `InvalidOperationException`.
- A finite value outside the .NET type throws `ArgumentOutOfRangeException`. The two paths agree on all of this.
- A TIME reads as `TimeOnly` (what `GetValue` returns), as `TimeSpan` (the time since midnight), as `DateTime` on
  0001-01-01, or as `DuckDBTimeOnly`. `24:00:00`, which DuckDB allows, is refused as `TimeOnly`
  (`ArgumentOutOfRangeException` from its constructor), is one day as `TimeSpan`, and is 0001-01-02 as `DateTime`.
  Npgsql reads a `time` as `TimeOnly` and `TimeSpan` in the same way. A TIMETZ does not read as `TimeSpan`, there
  as here. `TimeSpan` has no typed `Read...` method (decision 5); nothing has measured that read.
- A TIME_NS reads as `TimeOnly` (what `GetValue` returns), `TimeSpan`, `DateTime` or `DuckDBTimeOnly`, and
  `24:00:00` reads as for a TIME. The .NET types drop nanoseconds below 100 ns; `DuckDBTimeOnly` drops those below a
  microsecond, as `DuckDBTimestamp` does for a TIMESTAMP_NS.
- A TIMETZ reads as `DateTimeOffset` (what `GetValue` returns) with the time on 0001-01-02, or as `DuckDBTimeTz`.
  A `DateTimeOffset` needs a date. On 0001-01-01 a time earlier in the day than its own positive offset, such as
  `00:30:00+01`, would be an instant before year 1, which `DateTimeOffset` refuses; Npgsql uses the second day for
  the same reason. `24:00:00` is the start of 0001-01-03. An offset beyond 14 hours or with seconds, which DuckDB
  allows, has no `DateTimeOffset` and reads only as `DuckDBTimeTz`. Pinned in `Parameters/TimeTests.cs`.

## Rules for changing this code

1. Do not add a virtual method with its own type parameter to the read path, and do not call one through an
   interface in a loop.
2. Keep every reader class sealed.
3. A typed `Read...` override calls `GetValidValue<T>` of its own class and nothing else.
4. A line in `ReadValidValue<T>` is `if (typeof(T) == typeof(X)) return ...;` with nothing else in the condition.
5. Build exceptions in a helper, not inline.
6. A new reader class is registered in `VectorDataReaderFactory`, overrides `Reset` if it has child readers, and
   overrides the `Read...` methods for the types it produces.
7. Measure before and after, against the previous build in the same run, with a read that must not change as the
   control, on one column type and on several, and on both target frameworks. A design that wins on one column type
   can lose on several.
8. Read the compiled code (`DOTNET_JitDisasm`) for a change on the read path. Several of the facts above were visible
   only there.
