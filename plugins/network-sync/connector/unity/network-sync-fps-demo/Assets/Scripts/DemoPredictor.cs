#nullable enable
using System;
using System.Linq;
using System.Text.Json.Serialization;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync.FpsDemo
{
    internal readonly struct Point
    {
        [JsonConstructor]
        public Point(double x, double y, double z) => (X, Y, Z) = (x, y, z);
        public double X { get; }
        public double Y { get; }
        public double Z { get; }
    }

    internal enum MatchPhase { Waiting, Playing, Finished }

    internal sealed class RoomView
    {
        public RoomView(PlayerView[] players, MatchPhase phase, string? winner) =>
            (Players, Phase, Winner) = (players, phase, winner);

        public PlayerView[] Players { get; }
        public MatchPhase Phase { get; }
        public string? Winner { get; }
    }

    internal sealed class PlayerView
    {
        public PlayerView(string playerId, Point position, int hp) =>
            (PlayerId, Position, Hp) = (playerId, position, hp);

        public string PlayerId { get; }
        public Point Position { get; }
        public int Hp { get; }
    }

    internal sealed class DemoPredictor : INetworkSyncPredictor<Point, Point, RoomView>
    {
        internal const double UnitsPerTick = 0.25;
        internal const double MatchTolerance = 0.01;
        public Point Position { get; private set; }

        public byte[] Save()
        {
            var bytes = new byte[sizeof(double) * 3];
            BitConverter.GetBytes(Position.X).CopyTo(bytes, 0);
            BitConverter.GetBytes(Position.Y).CopyTo(bytes, sizeof(double));
            BitConverter.GetBytes(Position.Z).CopyTo(bytes, sizeof(double) * 2);
            return bytes;
        }

        public void Restore(NetworkSyncObjectId id, RoomView? server)
        {
            if (server is null) return;
            var player = server.Players.FirstOrDefault(candidate => candidate.PlayerId == PlayerId);
            if (player is not null) Position = player.Position;
        }

        internal string PlayerId { get; }

        internal DemoPredictor(string playerId) => PlayerId = playerId;

        public void RunTick(in NetworkSyncPredictionTick<Point, Point> tick)
        {
            // Mirrors only the normalized 0.25 step in framework/languages/dotnet/templates/fps-entry-lobby/my-game/server/MyGame.Match/Infrastructure/ZLink/NetworkSyncRoom.cs Step; walls and bounds remain authoritative.
            var input = tick.Input;
            if (input.Y != 0) return;
            var length = Math.Sqrt(input.X * input.X + input.Z * input.Z);
            if (length == 0) return;
            Position = new Point(Position.X + input.X / length * UnitsPerTick,
                Position.Y, Position.Z + input.Z / length * UnitsPerTick);
        }

        public bool Matches(NetworkSyncObjectId id, RoomView? server, byte[] predicted)
        {
            if (server is null) return false;
            var player = server.Players.FirstOrDefault(candidate => candidate.PlayerId == PlayerId);
            if (player is null || predicted.Length != sizeof(double) * 3) return false;
            var x = BitConverter.ToDouble(predicted, 0);
            var y = BitConverter.ToDouble(predicted, sizeof(double));
            var z = BitConverter.ToDouble(predicted, sizeof(double) * 2);
            return Math.Abs(player.Position.X - x) <= MatchTolerance
                && Math.Abs(player.Position.Y - y) <= MatchTolerance
                && Math.Abs(player.Position.Z - z) <= MatchTolerance;
        }
    }
}
