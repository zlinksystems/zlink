// SPDX-License-Identifier: Apache-2.0
// Zlink.NetworkSync.asmdef allows engine references so this file can write warnings to the Unity Console.
#nullable enable
using System;

namespace Zlink.NetworkSync
{
    internal static class SnapshotPayloadWarning
    {
        internal static void Report(long rejected, Exception error)
        {
            var message = $"Network Sync snapshot payload decode failed ({rejected} rejected): {error.Message}";
#if UNITY_5_3_OR_NEWER
            UnityEngine.Debug.LogWarning(message);
#else
            System.Diagnostics.Trace.TraceWarning(message);
#endif
        }
    }
}
