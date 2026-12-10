#nullable enable
using System;
using System.Threading;
using System.Threading.Tasks;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync.FpsDemo
{
    internal sealed class DemoClient : IAsyncDisposable
    {
        private readonly IZlinkStreamConnector connector;
        private NetworkSyncClient<Point, Point, RoomSyncObject>? match;
        private DemoPredictor? predictor;

        public string Status { get; private set; } = "Connecting";
        public string PlayerId { get; }

        public DemoClient(Uri endpoint, string playerId)
        {
            PlayerId = playerId;
            connector = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
            {
                Endpoint = endpoint,
                DispatchMode = ZlinkStreamDispatchMode.Manual,
            });
            connector.On<MatchFound>((message, _) =>
            {
                predictor = new DemoPredictor(PlayerId);
                match = new NetworkSyncClient<Point, Point, RoomSyncObject>();
                match.WithPrediction(predictor);
                match.Attach(connector, message.Payload.RoomId);
                Status = "Synchronizing";
                return default;
            });
            connector.OnDisconnected((_, _) =>
            {
                match?.Dispose();
                match = null;
                predictor = null;
                Status = "Disconnected";
                return default;
            });
            connector.OnErrorReceived((error, _) =>
            {
                Status = error.Message;
                return default;
            });
        }

        public async Task JoinAsync(CancellationToken ct)
        {
            await connector.Connect.Async(ct);
            await connector.Send(new QueueRequest(PlayerId, "duel")).Async(ct);
            Status = "Waiting for an opponent";
        }

        /// <summary>The frame to draw, updated by <see cref="UpdateAsync"/>.</summary>
        public NetworkSyncFrame Frame { get; private set; }
        public NetworkSyncObjects<RoomSyncObject>? Objects => match?.Objects;

        public async Task UpdateAsync(Point move, Point? shot, TimeSpan deltaTime, CancellationToken ct)
        {
            await connector.Dispatch.Async(ct);       // receive pongs and snapshots
            if (match is null)
            {
                Frame = default;
                return;
            }

            if (shot is { } aim)
                match.Fire(aim);                      // kept and resent until it is sent
            Frame = await match.Advance(deltaTime, move, ct);   // ping, input, interpolation
        }

        public Point? PredictedPosition => predictor?.Position;

        public async ValueTask DisposeAsync()
        {
            match?.Dispose();
            await connector.DisposeAsync();
        }
    }

    internal sealed class QueueRequest
    {
        public QueueRequest(string playerId, string mode) => (PlayerId, Mode) = (playerId, mode);
        public string PlayerId { get; }
        public string Mode { get; }
    }

    internal sealed class MatchFound
    {
        public MatchFound(string roomId) => RoomId = roomId;
        public string RoomId { get; }
    }

}
