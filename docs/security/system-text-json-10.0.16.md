# System.Text.Json 10.0.16 security fix

## Problem

The library targets `net8.0` and received `System.Text.Json` **10.0.5** transitively from
`ClickHouse.Driver 1.4.0` and `Microsoft.Extensions.AI.Abstractions 10.3.0`; in
`VectorData.ConformanceTests` it resolved as far back as **10.0.3**. NuGet Audit reported `NU1903`
on src, test and demo projects.

Versions **10.0.0 – 10.0.15** are affected by two High-severity advisories fixed in **10.0.16**:

| Advisory | CVE | CWE | Description |
|---|---|---|---|
| `GHSA-mr7c-36pq-2g89` | CVE-2026-136570 | CWE-770 | Unbounded caching of unmatched JSON property names in `JsonTypeInfo`, enum-name sets and `JsonDocument` duplicate sets; long unknown property names from untrusted JSON can exhaust memory. 10.0.16 stops caching names longer than 256 characters. |
| `GHSA-jhxf-6qff-p2jg` | CVE-2026-128145 | CWE-407 | Crafted JSON/CBOR can consume disproportionate CPU during validation. 10.0.16 adds `CborReader` default `MaxDepth` 64 and removes disproportionate map-key revalidation; JSON keeps the default `MaxDepth` 64 guard. |

## Resolution

The repo already uses Central Package Management with transitive pinning enabled
(`Directory.Packages.props` → `<CentralPackageTransitivePinningEnabled>true</CentralPackageTransitivePinningEnabled>`).
Added the centralized version:

```xml
<PackageVersion Include="System.Text.Json" Version="10.0.16" />
```

Transitive pinning applies it to every project (library, tests, conformance tests and the
`MovieSearch` demo). Restore also regenerated `test/VectorData.ConformanceTests/packages.lock.json`,
aligning versions that were already stale on `main`. All `project.assets.json` files resolve
`System.Text.Json` to **10.0.16**.

## Tests

### Unit tests

- `test/ClickHouse.Tests/Security/SystemTextJsonSecurityTests.cs` — verifies that short unknown
  property names are still cached while a 1000-character unknown name is not cached
  (`JsonTypeInfo._utf8PropertyCache` size unchanged), and that JSON deeper than 64 levels is rejected
  quickly.
- `test/ClickHouse.Tests/Serialization/JsonSerializationCompatibilityTests.cs` — golden compatibility
  tests for record serialization (vector record, rich record with `decimal`, UTC `DateTime`, escaping,
  `[JsonIgnore]`, unknown properties ignored).
- Models in `Security/Models/` and `Serialization/Models/`.

### End-to-end tests

`test/ClickHouse.ConformanceTests/` runs against a real ClickHouse container:

- `Security/SystemTextJsonE2ESecurityTests.cs` — round-trips JSON payloads through ClickHouse and
  System.Text.Json: a 1000-character unknown property name read back from the server is not cached,
  and an over-deep payload is rejected quickly.
- `Serialization/JsonSerializationE2ECompatibilityTests.cs` — serializes the golden record JSON,
  round-trips it through ClickHouse, and verifies the stored JSON and deserialized values are
  unchanged byte-for-byte.
- Models in `Security/Models/` and `Serialization/Models/`.

Results (net8.0): new end-to-end tests **3/3 passed**. Existing results: `ClickHouse.Tests` 12/12
passed; `ClickHouse.ConformanceTests` 167/167 passed after the separate ClickHouse 26.11 vector-index
compatibility fix (`fix/clickhouse-26.11-vector-index`). A remaining `SSH.NET` advisory transitive
from `Testcontainers 4.11.0` is outside the scope of this fix.

## References

- GitHub Security Advisory [GHSA-mr7c-36pq-2g89](https://github.com/advisories/GHSA-mr7c-36pq-2g89) / [CVE-2026-136570](https://nvd.nist.gov/vuln/detail/CVE-2026-136570)
- GitHub Security Advisory [GHSA-jhxf-6qff-p2jg](https://github.com/advisories/GHSA-jhxf-6qff-p2jg) / [CVE-2026-128145](https://nvd.nist.gov/vuln/detail/CVE-2026-128145)

## Branch

- `fix/system-text-json-10.0.16`
