// SPDX-License-Identifier: Apache-2.0
#nullable enable

namespace Zlink.NetworkSync
{
    internal struct PayloadRejectionWarnings
    {
        // One warning per five seconds caps a sustained failure at 12 warnings per minute per peer.
        private const ulong IntervalSeconds = 5;

        private long? _lastWarning;
        private long _rejections;

        public bool TryReport(long timestamp, long frequency, out long rejected)
        {
            _rejections++;
            // Monotonic elapsed ticks retain their unsigned distance across the signed boundary.
            if (_lastWarning is { } previous &&
                unchecked((ulong)(timestamp - previous)) / (ulong)frequency < IntervalSeconds)
            {
                rejected = 0;
                return false;
            }

            _lastWarning = timestamp;
            rejected = _rejections;
            _rejections = 0;
            return true;
        }
    }
}
