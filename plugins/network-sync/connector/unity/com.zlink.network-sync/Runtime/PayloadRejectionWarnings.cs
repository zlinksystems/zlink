// SPDX-License-Identifier: Apache-2.0
#nullable enable

namespace Zlink.NetworkSync
{
    internal struct PayloadRejectionWarnings
    {
        // One warning per five seconds caps a sustained failure at 12 warnings per minute per peer.
        private const double IntervalSeconds = 5;

        private double? _lastWarning;
        private long _rejections;

        public bool TryReport(double nowSeconds, out long rejected)
        {
            _rejections++;
            if (_lastWarning is { } previous && nowSeconds - previous < IntervalSeconds)
            {
                rejected = 0;
                return false;
            }

            _lastWarning = nowSeconds;
            rejected = _rejections;
            _rejections = 0;
            return true;
        }
    }
}
