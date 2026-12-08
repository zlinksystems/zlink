# Spec -- ZLink HTTP Client For .NET

> See the [user guide](../../../../../dotnet/guide/http-client/README.en.md)
> for a usage-focused document.
> **The language-neutral common contract is owned by the
> [common spec](../../README.en.md)**, and this document only
> describes the .NET-specific deviation and implementation mapping for
> the common contract.
> The public contract's standard is the common spec and this
> per-language spec. The public types under `src/Zlink.HttpClient/**`
> and the `Zlink.HttpClient.UnitTests` regression test verify whether
> the implementation keeps that contract.

## 1. Purpose

`Zlink.HttpClient` is a separate client-side deliverable for sending an
HTTP request in .NET. It's not a JSON-only client — it's a
general-purpose HTTP client that absorbs `System.Net.Http`'s low-level
configuration in zlink fluent builder style. The typed path
(`Body(dto)`/`Async<T>()`/`Fetch<T>()`) is a convenience layer laid on
top of it.

This client references the error/codec contracts in `Zlink.Framework.Contracts` and
does not reference the `Zlink.Framework` server runtime assembly. This is the .NET
package split; [01 Scope And Architecture §1.3](../../01-scope-and-architecture.en.md#13-relationship-with-framework--one-way-dependency) owns the common dependency direction.

The HTTP codec registry only handles serializer registration. A
registered `contentType` is a parameter-free ASCII `type/subtype`. The
registry removes leading and trailing SP and TAB, converts ASCII
uppercase letters to lowercase, and uses that canonical media type as
the key.

An HTTP response `Content-Type` enters through a different boundary
from registration. The client first separates RFC parameters such as
`charset`, then lowercases the parameter-free media type and looks up
the canonical key. A normal response such as
`application/json; charset=utf-8` therefore uses the
`application/json` serializer.

Even if the same extension also implements
`IZlinkStreamCodecRegistration`, it ignores the STREAM descriptor. The
HTTP client package doesn't depend on the Stream Connector runtime or
the compression package.

## 2. Deliverable Boundary

| Role | Location | Public? |
|------|------|-----------|
| Public contract | `src/Zlink.HttpClient/*.cs`, `Contracts/*` | public |
| Shared error/codec contract | `src/Zlink.Framework.Contracts/Codecs`, `Errors` | public dependency |
| Runtime implementation | `src/Zlink.HttpClient/Runtime/*` | internal |
| Regression test | `tests/Zlink.HttpClient.UnitTests/*` | private |
| Project | `Zlink.HttpClient` | public package |

The public surface doesn't expose `System.Net.Http` types such as
`SocketsHttpHandler`, `HttpClientHandler`, `HttpRequestMessage`,
`HttpResponseMessage`.

## 3. Public Types

- `ZLinkHttpClient` — a standalone client built from a static factory.
  Provides `Get/Post/Put/Delete/Patch/Head/Options`, `IDisposable`.
- `ZLinkHttpServerClient` — the client the framework server provides
  through DI. Each verb returns a `ZLinkHttpServerRequestBuilder`.
- `ZLinkHttpClientBuilder` — `BaseUrl`, `Codecs`, `Timeout`,
  `DefaultHeader`, `BasicAuth`, `BearerToken`, `MaxResponseBodySize`,
  `TrustCertificateFile`, `ClientCertificateFile`, `FollowRedirects`,
  `Retry`, `Cookies`, `Proxy`, `ProxyBasicAuth`, `Compression`,
  `Build`, `BuildServer`, and a one-shot verb shortcut.
  (`Codecs` is framework codec extension registration — a .NET-specific
  extension point, a language deviation of
  [common spec Chapter 2.3](../../02-client-builder.en.md))
- `ZLinkHttpRequestBuilder` — the standalone surface. Provides
  `Header`, `Query`, `Timeout`, `Body<T>`, `Body(content, contentType)`,
  `BodyStream`, `Form`, `Multipart`, `MultipartFile`, `AsyncRaw`,
  `DownloadAsync`, `Async<T>`, `Fetch<T>` (directly returns the decoded
  body), and a callback overload.
- `ZLinkHttpServerRequestBuilder` — adds to the standalone surface
  `ValueTask<HttpResponse<T>> Yield<T>(CancellationToken cancellationToken = default)`.
  Its behavior follows [Language interfaces §1.4](../../language-interfaces.en.md#14-terminators)
  and the server execution contract.
- `IZLinkHttpExecutionScheduler` / `IZLinkHttpExecutionTurn` — a public
  injection point where the DI integration captures the current Spot
  turn and places callback completion on the original execution
  queue's new turn.
- `RawHttpResponse` { `Status`, `Headers`, `Body` }.
- `HttpResponse<T>` { `Status`, `Headers`, `Body`, `RawBody` }.
- `ZLinkHttpMethod` enum.

The delegate the callback overload receives is also included in the
public contract. On completion, exactly one of `error` and `response`
is non-null.

```csharp
public delegate void ZLinkHttpCallback<T>(
    Exception? error,
    HttpResponse<T>? response);
```

## 4. Execution Model

- `Async<T>` returns `ValueTask<HttpResponse<T>>` and keeps the Spot
  turn.
- `Fetch<T>` returns `ValueTask<T>`. An application sample that doesn't
  need status and header uses this terminal instead of pulling `.Body`
  after receiving the response.

```csharp
public ValueTask<T> Fetch<T>(
    CancellationToken cancellationToken = default);
```
- A callback overload doesn't return an awaitable. The completion
  callback is placed as a new turn on the execution queue of the Spot
  turn that made the request. In a standalone client, it's called
  directly in an async completion context.
- A blocking terminator that pulls the completion value synchronously
  isn't provided.

## 5. Transport Semantics

Default value/redirect/retry/cookie/compression/auth-scrubbing/body-
source-exclusion semantics follow the
[common spec Chapters 2-8](../../README.en.md). .NET implementation
mapping:

- Native automatic feature disabled: `AllowAutoRedirect=false`,
  `AutomaticDecompression=None`, `UseCookies=false` on
  `SocketsHttpHandler` — semantics implemented by the wrapper.
- Per-attempt timeout is enforced with a linked
  `CancellationTokenSource.CancelAfter` instead of `HttpClient.Timeout`
  (distinguishing caller cancellation from timeout).
- TLS: `SslClientAuthenticationOptions` (trust addition + mTLS). proxy:
  `WebProxy`.
- Decompression: performed by the wrapper with
  `System.IO.Compression`.

## 6. Error Mapping

Follows [common spec Chapter 9](../../09-error-model.en.md). .NET uses
`ZLinkFrameworkErrorKind`, and the public exception doesn't provide a
retry indicator.

- Timeout is reported as `DeadlineExceeded` with an inner
  `TimeoutException`. Caller cancellation propagates as
  `OperationCanceledException` as is.

## 7. Regression Test Axis

`Zlink.HttpClient.UnitTests`'s `HttpClientContractTests` verifies the
transport contract scenario. Chunked upload is verified with a
raw-socket server (`RawCaptureServer`), since the managed Linux
`HttpListener` can't receive a chunked request body.

## 8. Execution Turns And Additional Call Surfaces

`IZLinkHttpExecutionScheduler` captures the current framework execution turn and returns `null` outside a turn. Only `Yield<T>` on a server request calls `YieldAsync` to release the turn while awaiting the HTTP response, then resumes on the same execution line. `AsyncRaw`, `DownloadAsync`, `Async<T>`, and `Fetch<T>` do not release the turn. Callback-form `Async<T>(ZLinkHttpCallback<T>)` passes an operation failure as the callback's `error` argument. With a captured turn, `Post` queues the callback as a new turn, and `ReportError` handles exceptions from the callback or `Post`. Without a turn, the callback runs directly, and a callback exception faults the returned task.

```csharp
public interface IZLinkHttpExecutionScheduler
{
    IZLinkHttpExecutionTurn? Capture();
}

public interface IZLinkHttpExecutionTurn
{
    ValueTask<TResult> YieldAsync<TResult>(
        Func<CancellationToken, ValueTask<TResult>> operation,
        CancellationToken cancellationToken = default);
    void Post(Action callback);
    void ReportError(Exception exception);
}
```

The builder’s fluent configuration methods return `ZLinkHttpClientBuilder`. `Build` and `BuildServer` create the client and server client, respectively. Defaults and common semantics are defined by the [client builder contract](../../02-client-builder.en.md).

```csharp
BaseUrl(string value)
Codecs(Action<IZLinkCodecRegistryBuilder> configure)
Timeout(TimeSpan value)
DefaultHeader(string name, string value)
BasicAuth(string user, string password)
BearerToken(string token)
MaxResponseBodySize(long bytes)
TrustCertificateFile(string path)
ClientCertificateFile(string certificatePath, string keyPath)
FollowRedirects(int maxRedirects = 5)
Retry(int attempts)
Cookies()
Proxy(string url)
ProxyBasicAuth(string user, string password)
Compression()
Build()
BuildServer(IZLinkHttpExecutionScheduler scheduler)
Get(string path) / Post(string path) / Put(string path) / Delete(string path)
Patch(string path) / Head(string path) / Options(string path)
```

`AsyncRaw` returns the raw response. `DownloadAsync` sends body chunks to a sink and returns a response with status and headers and an empty body. `Fetch<T>` returns only the decoded body. Download chunks are delivered as received, without content-encoding decompression.

```csharp
using var client = new ZLinkHttpClientBuilder()
    .BaseUrl("https://api.example.com")
    .Build();

RawHttpResponse raw = await client.Get("/health").AsyncRaw();
RawHttpResponse downloaded = await client.Get("/archive")
    .DownloadAsync(_ => { });
string reply = await client.Get("/item").Fetch<string>();
```

These calls use the implemented asynchronous signatures of `ZLinkHttpRequestBuilder`.
