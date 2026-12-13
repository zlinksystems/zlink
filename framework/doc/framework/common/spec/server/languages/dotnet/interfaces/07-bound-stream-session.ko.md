# .NET bound STREAM session 공개 인터페이스

[.NET 언어별 interface 목차](README.ko.md)

## 1. Bound STREAM session

[Actor interface §1](06-actors.ko.md#1-actor)에서 정의한 `ZLinkSessionBindingIdentity`는 §4의 binding
identity를 읽기 전용 값으로 제공한다. Actor의 `OnDuplicateBindAsync`는 current와 incoming 값을 이
형식으로 받는다.

Actor에서 client로 보내는 표면은 one-way send와 disconnect만 제공한다.

```csharp
public interface IZLinkBoundSession
{
    IZLinkBoundSessionSendCall Send<TMessage>(TMessage message);
    ValueTask DisconnectAsync(
        CancellationToken cancellationToken = default);
}

public interface IZLinkBoundSessionSendCall
    : IZLinkMetadataCall<IZLinkBoundSessionSendCall>
{
    IZLinkBoundSessionSendCall Unreliable(byte channel);
    ValueTask Async();
    void Submit();
}
```

Client request에 대한 reply는 Actor request handler의 반환값으로 처리한다. Bound session은 client를 향한
새 request operation을 제공하지 않는다.
